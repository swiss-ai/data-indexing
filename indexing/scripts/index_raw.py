#!/usr/bin/env python3
"""
Index datasets that do not have a pre-computed SHA256 into the global ES index.

For datasets already Spark-aggregated (FW1+FW-edu+DCLM merged, FW2), use
index_aggregated.py instead (sha256 is already in the parquet).

This script handles:
  - EuroParl, ParaDocs   — translation pairs, language from dir name
  - FLAN                  — English-only
  - EuroBlocks            — multilingual (no language field in parquet)
  - institutional-books   — rich metadata (author, title, date, language)
  - gutenberg             — JSONL files
  - canaries              — gzipped JSONL files

SHA256(text) is computed at index time and used as ES _id.

Passes:
  1. create every document (op_type="create" never overwrites);
  2. retry transient failures (HTTP 429/5xx, circuit breakers, timeouts,
     transport errors) in rounds with backoff;
  3. for every text that was already in the index, merge this occurrence's
     source, language, date and dataset label into the existing document
     (idempotent scripted update; unchanged documents are no-ops).

The script exits 0 only if every document of the chunk is in the index with its
label. A file that cannot be read completely, a permanent or still-transient
error, or a mismatch between documents parsed and acknowledged makes it exit 1,
so index_worker.sh marks the chunk failed. Re-running a chunk is always safe,
so the script can be run in any order and against an index that already
contains other datasets.

All output lands in the same global index as FW1+FW-edu+DCLM and FW2.

Usage
-----
python3 index_raw.py \\
    --dataset europarl \\
    --data-dir /capstor/.../europarl_bidirectional_preprocessed/data \\
    --index-name global-pretraining \\
    --es-host nid006184 --es-port 9200
"""

import argparse
import gzip
import hashlib
import json
import logging
import multiprocessing
import queue
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Set

import pyarrow.parquet as pq
from elasticsearch import Elasticsearch


# ============================================================
# Bulk logic (classification, retries, update script) lives in es_bulk.py,
# shared with index_aggregated.py.
# ============================================================

sys.path.insert(0, str(Path(__file__).resolve().parent))
import es_bulk  # noqa: E402
from es_bulk import BulkResult, retry_rounds, run_bulk, update_action  # noqa: E402

# ============================================================
# Helpers
# ============================================================

def _sha256(text: str) -> Optional[str]:
    if not text:
        return None
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _row_get(rows: dict, col: str, i: int, default=None):
    """Safely get rows[col][i], returning default if col is missing or too short."""
    col_data = rows.get(col)
    if not col_data or i >= len(col_data):
        return default
    return col_data[i]


def _to_float(v) -> Optional[float]:
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _iso_date_from_year(year_str) -> Optional[str]:
    """'1903' → '1903-01-01'"""
    if not year_str:
        return None
    try:
        y = str(year_str).strip()
        if y.isdigit() and 1000 <= int(y) <= 9999:
            return f"{y}-01-01"
    except Exception:
        pass
    return None


def _language_pair_from_path(file_path: str, data_dir: str) -> Optional[str]:
    """
    Derive language pair from the path component directly under data_dir.
    E.g. .../lt-sk/is_reverse_True/output/file.parquet → "lt-sk"
    """
    try:
        rel = Path(file_path).relative_to(data_dir)
        for part in rel.parts:
            if "-" in part and not part.startswith("is_") and not part.endswith(".parquet"):
                segs = part.split("-")
                if len(segs) == 2 and all(2 <= len(s) <= 3 for s in segs):
                    return part
    except Exception:
        pass
    return None


# ============================================================
# Per-dataset metadata extraction (parquet)
# ============================================================

def extract_metadata_parquet(dataset: str, i: int, rows: dict,
                             file_path: str, data_dir: str) -> dict:
    folder_path = str(Path(file_path).parent)
    meta = _row_get(rows, "metadata", i) or {}
    if not isinstance(meta, dict):
        meta = {}

    if dataset == "europarl" or dataset == "paradocs":
        pair  = _language_pair_from_path(file_path, data_dir)
        langs = pair.split("-") if pair else []
        return dict(id=_row_get(rows, "id", i), language=langs, date=None,
                    url=None, language_score=None, folder_path=folder_path,
                    language_pair=pair, author=None, title=None)

    elif dataset == "euroblocks":
        return dict(id=_row_get(rows, "id", i), language=[], date=None,
                    url=None, language_score=None, folder_path=folder_path,
                    language_pair=None, author=None, title=None)

    elif dataset == "institutional-books":
        lang = meta.get("language_gen")
        return dict(
            id=_row_get(rows, "id", i),
            language=[lang] if lang else [],
            date=_iso_date_from_year(meta.get("date1_src")),
            url=None,
            language_score=None,
            folder_path=folder_path,
            language_pair=None,
            author=meta.get("author_src"),
            title=meta.get("title_src"),
        )

    elif dataset == "finemath":
        # metadata is a JSON string
        m_raw = _row_get(rows, "metadata", i)
        m = json.loads(m_raw) if isinstance(m_raw, str) else (m_raw or {})
        ft = m.get("fetch_time")
        date = None
        if ft:
            try:
                date = datetime.fromtimestamp(ft / 1e9, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            except Exception:
                pass
        lang = m.get("language")
        return dict(
            id=_row_get(rows, "id", i),
            language=[lang] if lang else [],
            date=date,
            url=m.get("url"),
            language_score=_to_float(m.get("language_score")),
            folder_path=folder_path,
            language_pair=None,
            author=None,
            title=None,
            score=_to_float(m.get("score")),
        )

    elif dataset == "infiwebmath":
        # metadata is a JSON string; url and score are inside metadata
        m_raw = _row_get(rows, "metadata", i)
        m = json.loads(m_raw) if isinstance(m_raw, str) else (m_raw or {})
        lang_label = m.get("ft_lang_label", "")
        lang = lang_label.replace("__label__", "") if lang_label else None
        return dict(
            id=_row_get(rows, "id", i),
            language=[lang] if lang else [],
            date=None,
            url=m.get("url"),
            language_score=_to_float(m.get("ft_lang_prob")),
            folder_path=folder_path,
            language_pair=None,
            author=None,
            title=None,
            score=_to_float(m.get("score")),
        )

    elif dataset == "megamath-web":
        # metadata is already a Python dict (pyarrow deserialises struct columns)
        m = _row_get(rows, "metadata", i) or {}
        lang = m.get("lang")
        return dict(
            id=_row_get(rows, "id", i),
            language=[lang] if lang else [],
            date=m.get("timestamp"),
            url=m.get("url"),
            language_score=_to_float(m.get("lang_score")),
            folder_path=folder_path,
            language_pair=None,
            author=None,
            title=None,
            score=_to_float(m.get("math_score")),
        )

    elif dataset == "starcoder":
        # No natural language. score = quality (sum of clarity+practice+educational).
        # repo_name for provenance.
        return dict(
            id=_row_get(rows, "id", i),
            language=[],
            date=None,
            url=None,
            language_score=None,
            folder_path=folder_path,
            language_pair=None,
            author=None,
            title=None,
            score=_to_float(_row_get(rows, "quality", i)),
            repo_name=_row_get(rows, "max_stars_repo_name", i),
        )

    elif dataset == "starcoder-extras":
        # Multiple subdirs with varying schemas; repo_name from whichever col is present.
        repo = (
            _row_get(rows, "max_stars_repo_name", i)
            or _row_get(rows, "repo_name", i)
        )
        return dict(
            id=_row_get(rows, "id", i),
            language=[],
            date=None,
            url=None,
            language_score=None,
            folder_path=folder_path,
            language_pair=None,
            author=None,
            title=None,
            score=None,
            repo_name=repo,
        )

    elif dataset == "wikipedia":
        # Language column is "iso639-3" (e.g. "en", "de", "szl"), NOT "language".
        # No id column — use url as document id.
        lang = _row_get(rows, "iso639-3", i)
        url = _row_get(rows, "url", i)
        return dict(
            id=url,
            language=[lang] if lang else [],
            date=None,
            url=url,
            language_score=None,
            folder_path=folder_path,
            language_pair=None,
            author=None,
            title=_row_get(rows, "title", i),
        )

    elif dataset == "flan":
        # 4 sub-collections: Commercial-Flan-Collection-Chain-Of-Thought, Dialog,
        # Flan-2021, SNI. The collection is encoded in folder_path (stored in
        # sources[]) — sufficient for filtering/retrieval without extra fields.
        return dict(
            id=_row_get(rows, "id", i),
            language=["eng"],
            date=None,
            url=None,
            language_score=None,
            folder_path=folder_path,
            language_pair=None,
            author=None,
            title=None,
        )

    elif dataset in ("alignment", "sft-mixture"):
        # Preprocessed parquet from preprocess_alignment.py / preprocess_sft.py.
        # Columns: text, id only. No language, date, or dataset_source stored.
        return dict(
            id=_row_get(rows, "id", i),
            language=[],
            date=None,
            url=None,
            language_score=None,
            folder_path=folder_path,
            language_pair=None,
            author=None,
            title=None,
        )

    else:
        # Generic parquet fallback
        lang = _row_get(rows, "language", i) or meta.get("language")
        return dict(
            id=_row_get(rows, "id", i),
            language=[lang] if lang else [],
            date=_row_get(rows, "date", i) or meta.get("date"),
            url=_row_get(rows, "url", i) or meta.get("url"),
            language_score=_to_float(_row_get(rows, "language_score", i) or meta.get("language_score")),
            folder_path=folder_path,
            language_pair=None,
            author=None,
            title=None,
        )


# ============================================================
# Per-dataset metadata extraction (JSONL)
# ============================================================

def extract_metadata_jsonl(dataset: str, record: dict, file_path: str,
                           line_num: int = 0) -> dict:
    folder_path = str(Path(file_path).parent)
    if dataset == "gutenberg":
        lang = record.get("language")
        # Gutenberg JSONL has no id field — synthesize one from filename + line number
        synth_id = f"{Path(file_path).name}:{line_num}"
        return dict(id=synth_id, language=[lang] if lang else [],
                    date=None, url=None, language_score=None,
                    folder_path=folder_path, language_pair=None,
                    author=record.get("author"), title=record.get("title"))
    elif dataset == "canaries":
        return dict(id=record.get("canary_idx"), language=[], date=None,
                    url=None, language_score=None, folder_path=folder_path,
                    language_pair=None, author=None, title=None)
    elif dataset == "stackv2-edu":
        meta = record.get("metadata") or {}
        created = record.get("created")
        return dict(
            id=record.get("id"),
            language=[],
            date=created,      # ISO datetime assumed UTC; no natural language
            url=meta.get("url"),
            language_score=None,
            folder_path=folder_path,
            language_pair=None,
            author=None,
            title=None,
            score=_to_float(record.get("score")),
            repo_name=meta.get("repo_name"),
        )
    else:
        lang = record.get("language")
        return dict(id=record.get("id"), language=[lang] if lang else [],
                    date=record.get("date"), url=record.get("url"),
                    language_score=_to_float(record.get("language_score")),
                    folder_path=folder_path, language_pair=None,
                    author=record.get("author"), title=record.get("title"))


# ============================================================
# Document builder
# ============================================================

def _build_doc(sha256: str, text: str, meta: dict,
               dataset: str, index_name: str) -> dict:
    langs = meta.get("language") or []
    date  = meta.get("date")
    dates = [date] if date else []

    source_entry = {k: v for k, v in {
        "dataset":          dataset,
        "id":               meta.get("id"),
        "language":         langs[0] if len(langs) == 1 else (langs or None),
        "date":             date,
        "url":              meta.get("url"),
        "language_score":   meta.get("language_score"),
        "folder_path":      meta.get("folder_path"),
        "language_pair":    meta.get("language_pair"),
        "author":           meta.get("author"),
        "title":            meta.get("title"),
        "score":            meta.get("score"),
        "repo_name":        meta.get("repo_name"),
        "dataset_source":   meta.get("dataset_source"),
    }.items() if v is not None}

    return {
        "_id":      sha256,
        "_index":   index_name,
        "_op_type": "create",
        "_source": {
            "text":         text,
            "language":     langs,
            "date":         dates,
            "source_count": 1,
            "datasets":     [dataset],
            "sources":      [source_entry],
        },
    }


# ============================================================
# File discovery
# ============================================================

# Datasets where the text lives in "content" instead of "text"
CONTENT_FIELD_DATASETS = {"starcoder", "starcoder-extras"}

# Datasets that use JSONL (or JSONL-in-.json.gz) instead of parquet
JSONL_DATASETS = {"gutenberg", "canaries", "stackv2-edu"}


def find_files(data_dir: Path, dataset: str) -> List[Path]:
    if dataset in JSONL_DATASETS:
        files = sorted(
            p for p in data_dir.rglob("*")
            if p.is_file() and (
                p.suffix == ".jsonl"
                or p.name.endswith(".jsonl.gz")
                or p.name.endswith(".json.gz")   # stackv2-edu uses .json.gz
            )
            # gutenberg dir also has *_token.jsonl (tokenized) — skip them
            and not (dataset == "gutenberg" and "token" in p.name)
            # canaries dir has templates.jsonl (bare string templates, not docs) — skip it
            and not (dataset == "canaries" and p.name == "templates.jsonl")
        )
    else:
        files = sorted(data_dir.rglob("*.parquet"))
    if not files:
        logging.getLogger(__name__).error(
            f"No files found under {data_dir} for dataset '{dataset}'"
        )
    return files


# ============================================================
# Reading documents
# ============================================================

def _open_text(p: Path):
    if p.name.endswith(".gz"):
        return gzip.open(p, "rt", encoding="utf-8", errors="replace")
    return open(p, "r", encoding="utf-8", errors="replace")


def iter_file_docs(fp: Path, dataset: str, data_dir: str, index_name: str,
                   chunk_size: int) -> Iterator[dict]:
    """Yield the create action of every document in one file, in file order.

    Read errors propagate. (They used to be caught per file and logged, which
    silently dropped the rest of the file while the run still succeeded.)
    Blank, undecodable and non-object JSONL lines are skipped as before.
    """
    if dataset in JSONL_DATASETS:
        text_key = "document" if dataset == "canaries" else "text"
        with _open_text(fp) as fh:
            for line_num, line in enumerate(fh):
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(record, dict):
                    continue
                text = record.get(text_key, "")
                if not text:
                    continue
                meta = extract_metadata_jsonl(dataset, record, str(fp), line_num)
                yield _build_doc(_sha256(text), text, meta, dataset, index_name)
    else:
        text_col = "content" if dataset in CONTENT_FIELD_DATASETS else "text"
        pf = pq.ParquetFile(str(fp))
        for batch in pf.iter_batches(batch_size=chunk_size):
            rows = batch.to_pydict()
            for i, text in enumerate(rows.get(text_col) or []):
                if not text:
                    continue
                meta = extract_metadata_parquet(dataset, i, rows, str(fp), data_dir)
                yield _build_doc(_sha256(text), text, meta, dataset, index_name)


def iter_selected(files: List[Path], dataset: str, data_dir: str, index_name: str,
                  chunk_size: int, ids: Set[str], op: str) -> Iterator[dict]:
    """Re-read the files and yield, for every occurrence of a text whose id is
    in `ids`, either its create action (op="create") or the scripted update
    that merges the occurrence into the existing document (op="update")."""
    for fp in files:
        for doc in iter_file_docs(fp, dataset, data_dir, index_name, chunk_size):
            if doc["_id"] not in ids:
                continue
            if op == "create":
                yield doc
            else:
                src = doc["_source"]
                yield update_action(doc["_id"], index_name, src["sources"],
                                    src["language"], src["date"], src["datasets"])


def parse_worker(file_list: List[Path], dataset: str, data_dir: str,
                 index_name: str, doc_queue: multiprocessing.Queue,
                 chunk_size: int, result_queue: multiprocessing.Queue,
                 max_docs: Optional[int] = None) -> None:
    """Pass 1 producer: push batches of create actions onto doc_queue and report
    {"parsed": n, "errors": [...]} on result_queue. A file that fails to read
    is reported (and fails the run); the remaining files are still processed."""
    total, errors = 0, []
    for fp in file_list:
        if max_docs is not None and total >= max_docs:
            break
        batch: List[dict] = []
        try:
            for doc in iter_file_docs(fp, dataset, data_dir, index_name, chunk_size):
                batch.append(doc)
                if len(batch) >= chunk_size or (max_docs is not None and total + len(batch) >= max_docs):
                    doc_queue.put(batch)
                    total += len(batch)
                    batch = []
                    if max_docs is not None and total >= max_docs:
                        break
        except Exception as e:
            errors.append(f"{fp}: {e!r}")
            logging.getLogger(__name__).error(f"Error reading {fp}: {e!r}")
        if batch:
            doc_queue.put(batch)
            total += len(batch)
    result_queue.put({"parsed": total, "errors": errors})


# ============================================================
# ES consumer (Pass 1)
# ============================================================

_LOG_EVERY_P1 = 500_000


def es_consumer(doc_queue: multiprocessing.Queue, es: Elasticsearch, opts: dict,
                result: BulkResult, stats: dict, stop_event: threading.Event,
                start_time: float) -> None:
    logger = logging.getLogger(__name__)
    next_log = [_LOG_EVERY_P1]

    def _gen():
        while True:
            try:
                batch = doc_queue.get(timeout=1.0)
            except queue.Empty:
                if stop_event.is_set():  # all parse workers have exited
                    return
                continue
            yield from batch

    def _progress(r: BulkResult):
        if r.processed >= next_log[0]:
            elapsed = max(time.time() - start_time, 1e-9)
            logger.info(
                f"[progress P1] {r.processed:,} docs  created={r.ok:,}  "
                f"conflicts={len(r.conflicts):,}  retry={len(r.retry):,}  "
                f"failed={len(r.failed):,}  rate={r.processed / elapsed:,.0f} docs/sec")
            next_log[0] += _LOG_EVERY_P1

    try:
        run_bulk(es, _gen(), opts, progress=_progress, result=result)
    except BaseException as e:  # noqa: BLE001 — reported and turned into a failed run
        stats["consumer_error"] = repr(e)
        logger.exception("ES consumer died")

# ============================================================
# Main
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=__doc__,
    )
    parser.add_argument(
        "--dataset", required=True,
        choices=[
            # Existing raw datasets
            "europarl", "paradocs", "flan", "euroblocks",
            "institutional-books", "gutenberg", "canaries",
            "wikipedia",        # Wikipedia (language from iso639-3 column)
            "generic",          # Generic parquet fallback
            # New code/math datasets
            "finemath",         # FineMath-3plus (math web crawl)
            "infiwebmath",      # InfiMM-WebMath-3plus (math web crawl)
            "megamath-web",     # LLM360 MegaMath Web (math web crawl)
            "starcoder",        # StarCoder annotated (code)
            "starcoder-extras", # StarCoder extras: issues, jupyter, rst (code)
            "stackv2-edu",      # CommonPile Stack-v2-Edu (code, JSONL .json.gz)
            # Posttraining datasets
            "alignment",        # Preprocessed alignment data (8B+70B union parquet)
            "sft-mixture",      # SFT mixture (parquet, once downloaded)
        ],
        help="Dataset type (selects metadata extraction logic)",
    )
    parser.add_argument("--data-dir",   required=True)
    parser.add_argument("--index-name", required=True,
                        help="Global ES index name (must already exist)")
    parser.add_argument("--es-host", default="localhost")
    parser.add_argument("--es-port", type=int, default=9200)

    # Subset of files — for splitting large datasets across jobs
    parser.add_argument("--file-range-start", type=int, default=None)
    parser.add_argument("--file-range-end",   type=int, default=None)

    # Performance
    parser.add_argument("--num-workers",     type=int, default=8)
    parser.add_argument("--chunk-size",      type=int, default=5000)
    parser.add_argument("--batch-size",      type=int, default=12500)
    parser.add_argument("--max-chunk-bytes", type=int, default=50, help="MB")
    parser.add_argument("--thread-count",    type=int, default=4)
    parser.add_argument("--queue-size",      type=int, default=8)
    parser.add_argument("--max-docs", type=int, default=None,
                        help="Stop after indexing this many documents total (for sampling/testing)")
    parser.add_argument("--update-duplicates", dest="update_duplicates",
                        action="store_true", default=True,
                        help="On SHA256 conflict, append new source entry to existing doc (default: on)")
    parser.add_argument("--no-update-duplicates", dest="update_duplicates",
                        action="store_false",
                        help="On SHA256 conflict, skip silently instead of updating sources[]")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()

    args.index_name = args.index_name.lower()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s - %(levelname)s - %(message)s",
    )
    logger = logging.getLogger(__name__)

    data_dir = Path(args.data_dir)
    if not data_dir.is_dir():
        logger.error(f"data-dir not found: {data_dir}")
        sys.exit(1)

    all_files = find_files(data_dir, args.dataset)
    if not all_files:
        sys.exit(1)

    start_idx = args.file_range_start if args.file_range_start is not None else 0
    end_idx   = args.file_range_end   if args.file_range_end   is not None else len(all_files) - 1
    files     = all_files[start_idx : end_idx + 1]
    if not files:
        logger.error(f"No files in range [{start_idx}, {end_idx}] (total: {len(all_files)})")
        sys.exit(1)

    total_bytes = sum(f.stat().st_size for f in files)
    total_gb    = total_bytes / (1024 ** 3)
    range_str   = f" [{start_idx}–{end_idx}]" if args.file_range_start is not None else ""

    logger.info("=" * 70)
    logger.info(f"Dataset:    {args.dataset}")
    logger.info(f"Data dir:   {data_dir}")
    logger.info(f"Files:      {len(files)}{range_str} of {len(all_files)} total  ({total_gb:.2f} GB)")
    logger.info(f"Index:      {args.index_name}  (op_type=create, SHA256 _id)")
    logger.info(f"Workers:    {args.num_workers}")
    logger.info("=" * 70)

    es = Elasticsearch(
        [{"host": args.es_host, "port": args.es_port}],
        timeout=300, retry_on_timeout=True, max_retries=3,
    )
    try:
        es.info()
        logger.info(f"Connected to ES at {args.es_host}:{args.es_port}")
    except Exception as e:
        logger.error(f"Cannot connect to ES: {e}")
        sys.exit(1)

    if not es.indices.exists(index=args.index_name):
        logger.error(
            f"Index '{args.index_name}' does not exist. "
            "Run index_aggregated.py first (it creates the index)."
        )
        sys.exit(1)

    ctx          = multiprocessing.get_context("spawn")
    doc_queue    = ctx.Queue(maxsize=args.queue_size * 8)
    result_queue = ctx.Queue()

    worker_files: List[List[Path]] = [[] for _ in range(args.num_workers)]
    for idx, f in enumerate(files):
        worker_files[idx % args.num_workers].append(f)

    workers = []
    for wfiles in worker_files:
        if not wfiles:
            continue
        p = ctx.Process(
            target=parse_worker,
            args=(wfiles, args.dataset, str(data_dir), args.index_name,
                  doc_queue, args.chunk_size, result_queue, args.max_docs),
            daemon=True,
        )
        p.start()
        workers.append(p)

    opts = {
        "thread_count": args.thread_count,
        "queue_size": args.queue_size,
        "chunk_size": args.batch_size,
        "max_chunk_bytes": args.max_chunk_bytes * 1024 * 1024,
    }
    stats: dict = {}
    p1 = BulkResult()
    stop_event = threading.Event()
    start_time = time.time()

    consumer_thread = threading.Thread(
        target=es_consumer,
        args=(doc_queue, es, opts, p1, stats, stop_event, start_time),
        daemon=True,
    )
    consumer_thread.start()

    # Collect worker reports while they run (a result_queue that is never read
    # can block a worker's exit), and stop them if the consumer dies, since
    # they would otherwise block forever on a full doc_queue.
    reports = []
    while any(p.is_alive() for p in workers):
        try:
            reports.append(result_queue.get(timeout=5))
        except queue.Empty:
            pass
        if not consumer_thread.is_alive():
            logger.error("ES consumer stopped while parse workers were still running")
            for p in workers:
                p.terminate()
            break
    for p in workers:
        p.join()
    stop_event.set()
    consumer_thread.join()
    while True:
        try:
            reports.append(result_queue.get(timeout=1))
        except queue.Empty:
            break

    problems: List[str] = []
    parsed_total = sum(r["parsed"] for r in reports)
    read_errors = [e for r in reports for e in r["errors"]]
    if read_errors:
        problems.append(f"{len(read_errors)} file(s) could not be read completely: "
                        + "; ".join(read_errors[:5]))
    if len(reports) != len(workers) or any(p.exitcode != 0 for p in workers):
        problems.append(f"parse workers: {len(reports)} of {len(workers)} reported, "
                        f"exit codes {[p.exitcode for p in workers]}")
    if "consumer_error" in stats:
        problems.append(f"ES consumer died: {stats['consumer_error']}")
    if p1.processed != parsed_total:
        problems.append(f"{parsed_total:,} documents parsed but {p1.processed:,} acknowledged by Elasticsearch")

    duration = time.time() - start_time
    logger.info("=" * 70)
    logger.info(f"Pass 1 complete in {duration:.1f}s")
    logger.info(f"Parsed:    {parsed_total:,}")
    logger.info(f"Created:   {p1.ok:,}  (new documents)")
    logger.info(f"Conflicts: {len(p1.conflicts):,}  (SHA256 already in index)")
    logger.info(f"Retry:     {len(p1.retry):,}  (transient errors, retried below)")
    logger.info(f"Failed:    {len(p1.failed):,}  (permanent errors)")
    if duration > 0:
        logger.info(f"Rate:      {p1.ok / duration:,.0f} docs/sec")

    def selected(op):
        return lambda ids: iter_selected(files, args.dataset, str(data_dir), args.index_name,
                                         args.chunk_size, ids, op)

    conflicts = set(p1.conflicts)
    failed = dict(p1.failed)

    # ---- Pass 2: retry transient failures (before the update pass, so that a
    # retried create that now finds the document gets its label merged too) ----
    if p1.retry:
        logger.info("=" * 70)
        r = retry_rounds(p1.retry, selected("create"), es, opts, "Pass 2 (retry creates)")
        conflicts |= r.conflicts
        failed.update(r.failed)
        if r.retry:
            problems.append(f"{len(r.retry):,} documents still failing transiently after retries")

    # ---- Pass 3: merge every occurrence whose text was already indexed ----
    # Always runs: the update script is idempotent and reports unchanged
    # documents as no-ops, so a re-run costs reads, not re-indexing. (Skipping
    # it when a run created nothing lost labels after a crash before this pass.)
    if conflicts and args.update_duplicates:
        logger.info("=" * 70)
        logger.info(f"Pass 3: merging sources into {len(conflicts):,} existing documents ...")
        u = run_bulk(es, selected("update")(conflicts), opts)
        failed.update(u.failed)
        if u.retry:
            ur = retry_rounds(u.retry, selected("update"), es, opts, "Pass 3 (retry updates)")
            failed.update(ur.failed)
            if ur.retry:
                problems.append(f"{len(ur.retry):,} source merges still failing transiently after retries")
        logger.info(f"Pass 3 complete: {u.ok:,} updates sent ok (no-ops included)")
    elif conflicts:
        logger.info(f"Skipped:   {len(conflicts):,} conflicts (--no-update-duplicates)")

    if failed:
        problems.append(f"{len(failed):,} documents failed permanently, e.g. "
                        + "; ".join(list(failed.values())[:5]))

    logger.info("=" * 70)
    if problems:
        for msg in problems:
            logger.error(msg)
        logger.error("Indexing INCOMPLETE — exiting 1 so the chunk is not marked done. "
                     "Re-running is safe.")
        sys.exit(1)
    logger.info("Indexing complete: every document is in the index.")


if __name__ == "__main__":
    main()
