"""Bulk-indexing logic shared by index_raw.py and index_aggregated.py.

Every document sent to Elasticsearch must end up in exactly one of four states:

  ok        written (created, or updated / a no-op update in the update pass)
  conflict  `create` found the _id already in the index; the update pass then
            appends this occurrence's source and dataset label to it
  retry     a transient failure (HTTP 408/429/5xx, circuit breaker, queue full,
            unavailable shard, transport error); retried in rounds with backoff
  failed    anything else (e.g. a mapping error); reported, never retried

A run is successful only if nothing is left in `retry` or `failed`. The callers
exit non-zero otherwise, so index_worker.sh marks the chunk failed instead of
done and a re-run picks it up. Re-runs are safe: `create` never overwrites, and
the update script is idempotent and reports unchanged documents as no-ops.
"""
import logging
import time
from typing import Callable, Dict, Iterable, Optional, Set

from elasticsearch import helpers

logger = logging.getLogger(__name__)

# Scripted update that merges one occurrence of a text into an existing
# document. Idempotent: a source with the same (dataset, id) is not added twice,
# and when nothing changes the update is a no-op (no re-index of the document),
# which keeps re-runs cheap.
UPDATE_SCRIPT = (
    "boolean changed=false;"
    "if(ctx._source.sources==null){ctx._source.sources=new ArrayList();}"
    "if(ctx._source.source_count==null){ctx._source.source_count=ctx._source.sources.size();}"
    "for(def ns:params.new_sources){"
    "  boolean dup=false;"
    "  for(def es:ctx._source.sources){"
    "    if(es.dataset==ns.dataset&&es.id==ns.id){dup=true;break;}"
    "  }"
    "  if(!dup){ctx._source.sources.add(ns);ctx._source.source_count+=1;changed=true;}"
    "}"
    "if(ctx._source.language==null){ctx._source.language=new ArrayList();}"
    "for(def l:params.new_langs){if(!ctx._source.language.contains(l)){ctx._source.language.add(l);changed=true;}}"
    "if(ctx._source.date==null){ctx._source.date=new ArrayList();}"
    "for(def d:params.new_dates){if(!ctx._source.date.contains(d)){ctx._source.date.add(d);changed=true;}}"
    "if(ctx._source.datasets==null){ctx._source.datasets=new ArrayList();}"
    "for(def ds:params.new_datasets){if(!ctx._source.datasets.contains(ds)){ctx._source.datasets.add(ds);changed=true;}}"
    "if(!changed){ctx.op='noop';}"
)


def update_action(sha256: str, index_name: str, new_sources: list, new_langs: list,
                  new_dates: list, new_datasets: list) -> dict:
    return {
        "_op_type": "update",
        "_index": index_name,
        "_id": sha256,
        "retry_on_conflict": 5,
        "script": {
            "source": UPDATE_SCRIPT,
            "lang": "painless",
            "params": {
                "new_sources": new_sources,
                "new_langs": [l for l in new_langs if l],
                "new_dates": [d for d in new_dates if d],
                "new_datasets": new_datasets,
            },
        },
    }


# Error types worth retrying regardless of the HTTP status they come with.
RETRIABLE_TYPES = {
    "es_rejected_execution_exception",   # write queue full (429)
    "circuit_breaking_exception",        # memory pressure (429)
    "unavailable_shards_exception",
    "no_shard_available_action_exception",
    "node_not_connected_exception",
    "node_disconnected_exception",
    "node_closed_exception",
    "receive_timeout_transport_exception",
    "process_cluster_event_timeout_exception",
    "timeout_exception",
    "cluster_block_exception",           # e.g. flood-stage read-only block until disk is freed
}


def classify(ok: bool, info: dict):
    """Classify one parallel_bulk result. Returns (kind, doc_id, summary)."""
    op, item = next(iter(info.items()))
    doc_id = item.get("_id")
    if ok:
        return "ok", doc_id, None
    err = item.get("error")
    status = item.get("status")
    etype = err.get("type") if isinstance(err, dict) else None
    reason = (err.get("reason") if isinstance(err, dict) else str(err)) or ""
    summary = f"{op} {doc_id} status={status} type={etype} reason={reason[:300]}"
    if etype == "version_conflict_engine_exception":
        # create: the text is already indexed (normal; handled by the update pass).
        # update: concurrent modification that outlived retry_on_conflict: retry.
        return ("conflict" if op == "create" else "retry"), doc_id, summary
    if doc_id is None:
        return "failed", None, summary
    if etype in RETRIABLE_TYPES:
        return "retry", doc_id, summary
    # Transport-level errors (raise_on_exception=False) carry the exception's
    # status code, which is a string such as 'N/A' for connection errors.
    if not isinstance(status, int) or status in (408, 429) or status >= 500:
        return "retry", doc_id, summary
    return "failed", doc_id, summary


class BulkResult:
    def __init__(self):
        self.ok = 0
        self.processed = 0
        self.conflicts: Set[str] = set()
        self.retry: Set[str] = set()
        self.failed: Dict[Optional[str], str] = {}

    def add(self, kind: str, doc_id: Optional[str], summary: Optional[str]):
        self.processed += 1
        if kind == "ok":
            self.ok += 1
        elif kind == "conflict":
            self.conflicts.add(doc_id)
        elif kind == "retry":
            self.retry.add(doc_id)
        else:
            if len(self.failed) < 100_000:
                self.failed[doc_id] = summary
            logger.warning(f"Failed document: {summary}")


def run_bulk(es, actions: Iterable[dict], opts: dict,
             progress: Optional[Callable[[BulkResult], None]] = None,
             result: Optional[BulkResult] = None) -> BulkResult:
    """Send `actions`; return every document's outcome. Never raises for
    per-document or transport errors: those come back as `retry`/`failed`.
    Errors from the actions iterator itself (e.g. an unreadable file) propagate."""
    res = result if result is not None else BulkResult()
    for ok, info in helpers.parallel_bulk(
        es, actions,
        thread_count=opts["thread_count"],
        queue_size=opts["queue_size"],
        chunk_size=opts["chunk_size"],
        max_chunk_bytes=opts["max_chunk_bytes"],
        raise_on_error=False,
        raise_on_exception=False,
    ):
        res.add(*classify(ok, info))
        if progress is not None:
            progress(res)
    return res


def retry_rounds(pending: Set[str], make_actions: Callable[[Set[str]], Iterable[dict]],
                 es, opts: dict, label: str, max_rounds: int = 10,
                 first_wait: float = 5.0, wait_cap: float = 120.0) -> BulkResult:
    """Re-send the documents in `pending` until none are left to retry or
    `max_rounds` is reached. Returns the merged outcome; `.retry` holds the ids
    that still failed transiently after the last round."""
    total = BulkResult()
    pending = set(pending)
    for attempt in range(max_rounds):
        if not pending:
            break
        wait = min(first_wait * (2 ** attempt), wait_cap)
        logger.info(f"{label}: round {attempt + 1}/{max_rounds}, {len(pending):,} documents, "
                    f"waiting {wait:.0f}s")
        time.sleep(wait)
        r = run_bulk(es, make_actions(pending), opts)
        total.ok += r.ok
        total.processed += r.processed
        total.conflicts |= r.conflicts
        total.failed.update(r.failed)
        pending = r.retry
        logger.info(f"{label}: round {attempt + 1} ok={r.ok:,} conflicts={len(r.conflicts):,} "
                    f"retry={len(r.retry):,} failed={len(r.failed):,}")
    total.retry = pending
    return total
