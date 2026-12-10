/* Apertus Data Search — frontend */

/* ─── Language data ───────────────────────────────────────────────
   lang_names.json: display names (ISO 639-1 + 639-2/T + 639-2/B).
   lang_iso.json: ISO 639-3 aliases and macrolanguage members, shared with the server
   (built by ../build_lang_iso.py). */
let LANG_NAMES = {};
let LANG_ISO = { alias_of: {}, aliases: {}, members: {}, macro_names: {} };

function normLang(code) {
  // Strip script suffix: fra_Latn → fra, zh_Hans → zh
  return code.split("_")[0];
}

function _resolveSingle(code) {
  const n = normLang(code);
  return LANG_NAMES[code] || LANG_NAMES[n] || code;
}

function langLabel(code) {
  // Some ES values are stored as comma-separated lists e.g. "kpv,koi"
  if (code.includes(",")) {
    const names = [...new Set(code.split(",").map(c => _resolveSingle(c.trim())))];
    return names.join(" / ");
  }
  return _resolveSingle(code);
}

function langShort(code) {
  if (code.includes(",")) {
    const names = [...new Set(code.split(",").map(c => _resolveSingle(c.trim())))];
    return names.join("/");
  }
  return _resolveSingle(code);
}

/* ─── Dataset metadata ─────────────────────────────────────────── */
const DS = {
  "fineweb-1":           { group: "web",           label: "FineWeb-1" },
  "fineweb-edu":         { group: "web",           label: "FineWeb-edu" },
  "dclm":                { group: "web",           label: "DCLM" },
  "fineweb-2":           { group: "multi",         label: "FineWeb-2" },
  "finemath":            { group: "math",          label: "FineMath" },
  "infiwebmath":         { group: "math",          label: "InfiWebMath" },
  "megamath-web":        { group: "math",          label: "MegaMath-Web" },
  "starcoder":           { group: "code",          label: "StarCoder" },
  "starcoder-extras":    { group: "code",          label: "StarCoder-extras" },
  "stackv2-edu":         { group: "code",          label: "StackV2-edu" },
  "wikipedia":           { group: "curated-multi", label: "Wikipedia" },
  "europarl":            { group: "curated-multi", label: "EuroParl" },
  "paradocs":            { group: "curated-multi", label: "ParaDocs" },
  "flan":                { group: "curated-en",    label: "FLAN" },
  "euroblocks":          { group: "curated-en",    label: "EuroBlocks" },
  "institutional-books": { group: "curated-en",    label: "Institutional Books" },
  "gutenberg":           { group: "curated-en",    label: "Gutenberg" },
  "canaries":            { group: "curated-en",    label: "Canaries" },
  "sft-mixture":         { group: "post",          label: "SFT-Mixture" },
  "alignment":           { group: "post",          label: "Alignment" },
};

const GROUPS = [
  { id: "web",           label: "English Web",          color: "#2563eb", datasets: ["fineweb-1","fineweb-edu","dclm"] },
  { id: "multi",         label: "Multilingual Web",     color: "#0891b2", datasets: ["fineweb-2"] },
  { id: "math",          label: "Math",                 color: "#7c3aed", datasets: ["finemath","infiwebmath","megamath-web"] },
  { id: "code",          label: "Code",                 color: "#ea580c", datasets: ["starcoder","starcoder-extras","stackv2-edu"] },
  { id: "curated-multi", label: "Multilingual Curated", color: "#059669", datasets: ["wikipedia","europarl","paradocs"] },
  { id: "curated-en",    label: "English Curated",      color: "#b45309", datasets: ["flan","euroblocks","institutional-books","gutenberg","canaries"] },
  { id: "post",          label: "Posttraining",         color: "#be185d", datasets: ["sft-mixture","alignment"] },
];

/* ─── State ─────────────────────────────────────────────────────── */
const S = {
  query:       "",
  mode:        "all",    // "all" | "any" | "phrase" (server: /api/search?mode=)
  slop:        0,
  must:        [],       // phrases, one per textarea line
  should:      [],
  mustNot:     [],
  exactTotal:  false,
  page:        0,
  selDS:       new Set(),
  selLangs:    new Set(),
  dateFrom:    "",
  dateTo:      "",
  inclNoLang:  false,
  inclNoDate:  false,
  results:     null,
  aggs:        null,
  expanded:    new Set(),
  activeTab:   {},
  langQ:       "",
  showAllL:    false,
  loading:     false,
  collapsedDS: new Set(["web","multi","math","code","curated-multi","curated-en","post"]),
  langView:    null,   // null (closed) | "umbrella" | "specific"
  openPanel:   null,   // "about" | "people" | null
  panelLoaded: {},     // panel id → true once content injected
};

/* ─── DOM refs ──────────────────────────────────────────────────── */
const $ = id => document.getElementById(id);
const si = $("search-input");
const sb = $("search-btn");
const cb = $("clear-btn");

/* ─── Bootstrap ─────────────────────────────────────────────────── */
async function init() {
  bindGlobal();
  await Promise.all([loadHealth(), loadAggs(), loadLangNames()]);
  renderSidebar();
}

async function loadLangNames() {
  try {
    const [n, i] = await Promise.all([fetch("lang_names.json"), fetch("lang_iso.json")]);
    LANG_NAMES = await n.json();
    LANG_ISO = await i.json();
  } catch (e) {
    console.warn("Language tables unavailable, showing codes:", e);
  }
}

async function loadHealth() {
  try {
    const r = await fetch("/api/health");
    const d = await r.json();
    if (d.status === "ok") {
      setStatus("ok", `Connected · ${fmt(d.doc_count)} documents indexed`);
    } else {
      setStatus("warn", `Elasticsearch status: ${d.es_status}`);
    }
  } catch {
    setStatus("error", "Cannot reach Elasticsearch — check ES_HOST / port");
  }
}

async function loadAggs() {
  try {
    const r  = await fetch("/api/aggregations");
    S.aggs   = await r.json();
    if (S.aggs.partial) {
      const cur = $("status-text").textContent;
      $("status-text").textContent = cur + " · indexing in progress, sidebar counts are partial";
    }
  } catch (e) {
    console.warn("Aggregations unavailable:", e);
    $("status-text").textContent += " · filter counts unavailable";
  }
}

function setStatus(cls, msg) {
  $("status-bar").className = "status-bar " + cls;
  $("status-text").textContent = msg;
}

/* ─── Global events ─────────────────────────────────────────────── */
function bindGlobal() {
  si.addEventListener("keydown", e => { if (e.key === "Enter") doSearch(true); });
  si.addEventListener("input",   () => { cb.style.display = si.value ? "inline" : "none"; });
  sb.addEventListener("click",   () => doSearch(true));
  cb.addEventListener("click",   () => { si.value = ""; cb.style.display = "none"; S.query = ""; doSearch(true); });
  $("lang-search").addEventListener("input", e => { S.langQ = e.target.value.toLowerCase(); renderLangs(); });
  $("date-from").addEventListener("change", e => { S.dateFrom = clampDate(e.target); doSearch(true); });
  $("date-to"  ).addEventListener("change", e => { S.dateTo   = clampDate(e.target); doSearch(true); });
  $("reset-btn").addEventListener("click",  resetFilters);
  $("incl-no-lang").addEventListener("change", e => { S.inclNoLang = e.target.checked; doSearch(true); });
  $("incl-no-date").addEventListener("change", e => { S.inclNoDate = e.target.checked; doSearch(true); });

  // Search mode and phrase conditions
  document.querySelectorAll('input[name="match-mode"]').forEach(r => {
    r.addEventListener("change", e => { S.mode = e.target.value; renderMode(); if (hasQuery()) doSearch(true); });
  });
  $("slop-input").addEventListener("change", e => {
    S.slop = Math.max(0, Math.min(50, parseInt(e.target.value, 10) || 0));
    e.target.value = S.slop;
    if (hasQuery()) doSearch(true);
  });
  $("adv-apply").addEventListener("click", () => { readPhrases(); doSearch(true); });
  ["must-input", "should-input", "mustnot-input"].forEach(id => {
    $(id).addEventListener("keydown", e => {
      if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { readPhrases(); doSearch(true); }
    });
  });
  $("exact-total").addEventListener("change", e => { S.exactTotal = e.target.checked; if (hasQuery()) doSearch(true); });

  // Panel nav buttons
  document.querySelectorAll(".nav-btn").forEach(btn => {
    btn.addEventListener("click", () => togglePanel(btn.dataset.panel));
  });

  // Home button — close any open panel
  $("home-btn").addEventListener("click", () => {
    if (S.openPanel) togglePanel(S.openPanel);
  });

  // Result card delegation
  $("results-list").addEventListener("click", handleCardClick);
}

function handleCardClick(e) {
  const expandBtn = e.target.closest(".expand-btn");
  if (expandBtn) { toggleExpand(expandBtn.dataset.id); return; }
  const tabBtn = e.target.closest(".tab-btn");
  if (tabBtn) { switchTab(tabBtn.dataset.doc, tabBtn.dataset.tab); return; }
  const simBtn = e.target.closest(".load-similar-btn");
  if (simBtn) { loadSimilar(simBtn.dataset.id); return; }
  const expBtn = e.target.closest(".export-btn");
  if (expBtn) {
    const hit = S.results?.hits.find(h => h.id === expBtn.dataset.id);
    if (hit) exportDoc(hit);
  }
}

/* ─── Panel toggle ───────────────────────────────────────────────── */
function togglePanel(name) {
  const wasOpen = S.openPanel === name;

  // Close any open panel
  if (S.openPanel) {
    const prev = $(`panel-${S.openPanel}`);
    prev?.classList.remove("open");
    prev?.setAttribute("aria-hidden", "true");
    document.querySelector(`.nav-btn[data-panel="${S.openPanel}"]`)?.classList.remove("active");
    $("main-layout").style.display = "";
  }

  if (wasOpen) {
    S.openPanel = null;
    $("main-layout").style.display = "";
    return;
  }

  S.openPanel = name;
  const panel = $(`panel-${name}`);
  if (!S.panelLoaded[name]) {
    $(`${name}-content`).innerHTML = name === "about" ? buildAbout() : buildPeople();
    S.panelLoaded[name] = true;
  }
  panel.classList.add("open");
  panel.setAttribute("aria-hidden", "false");
  document.querySelector(`.nav-btn[data-panel="${name}"]`)?.classList.add("active");
  panel.scrollTop = 0;
  $("main-layout").style.display = "none";
}

/* ─── About content ─────────────────────────────────────────────── */
function buildAbout() {
  return `<article class="panel-article">
<h1>About Apertus Data Search</h1>
<p class="article-lead">
  Apertus Data Search is a provenance explorer for the Swiss-AI pretraining and posttraining corpus.
  It provides full-text search over every training document and traces the exact origin of any content,
  supporting transparency and accountability in large language model development.
</p>

<h2>How Search Works</h2>
<p>
  Queries run as BM25 full-text searches against an Elasticsearch 7.17 index.
  The <code>text</code> field uses a custom <code>web_content_analyzer</code> pipeline:
  HTML tag stripping, standard tokenization, lowercasing, and ASCII-folding.
  This means accented characters match their ASCII equivalents
  (searching <code>resume</code> also matches <code>résumé</code>).
</p>
<p>
  Multi-word queries use AND semantics by default: all terms must appear in the document.
  Results are ranked by TF-IDF relevance. The index stores term positions,
  so phrase-level proximity influences ranking.
</p>
<p>
  <strong>Find Similar</strong> runs Elasticsearch's <code>more_like_this</code> query.
  It extracts statistically distinctive terms from a selected document and queries for
  documents that share them. This is lexical term-frequency similarity, not semantic or
  embedding-based similarity. There is no vector index.
</p>

<h2>Deduplication</h2>
<p>
  The index contains one document per unique text content.
  Deduplication uses the SHA-256 hash of the raw text as the document ID.
  If the same text appears in multiple datasets or crawls, it is stored once
  with a <code>sources[]</code> array recording every occurrence.
  The <code>source_count</code> field records the total number of occurrences before deduplication.
</p>
<p>
  English web datasets (FineWeb-1, FineWeb-edu, DCLM) were deduplicated jointly using
  Apache Spark before indexing, because they overlap significantly.
  All other datasets were indexed with <code>_id = SHA-256(text)</code>, so any
  cross-dataset duplicate is silently dropped on write (first write wins).
</p>

<h2>Index Schema</h2>
<table>
  <tr><th>Field</th><th>Type</th><th>Description</th></tr>
  <tr><td><code>text</code></td><td>full-text</td><td>Document content, indexed with <code>web_content_analyzer</code></td></tr>
  <tr><td><code>datasets</code></td><td>keyword[]</td><td>Source dataset names, filterable</td></tr>
  <tr><td><code>language</code></td><td>keyword[]</td><td>ISO 639 language codes, filterable. Empty for code and most posttraining data.</td></tr>
  <tr><td><code>date</code></td><td>date[]</td><td>Web crawl or publication dates. Empty for most curated datasets.</td></tr>
  <tr><td><code>source_count</code></td><td>integer</td><td>Number of times this exact text appeared across all sources before dedup</td></tr>
  <tr><td><code>sources[]</code></td><td>object</td><td>Full provenance array: URL, date, language score, folder path, repo name, etc. Stored but not indexed.</td></tr>
</table>
<div class="article-note">
  Language codes: English web datasets (FineWeb-1, FineWeb-edu, DCLM) use ISO 639-1 two-letter codes
  (e.g. <code>en</code>), while FineWeb-2 and Wikipedia use ISO 639-3 three-letter codes
  (e.g. <code>eng</code>). Both appear in the language filter.
</div>

<h2>Datasets</h2>
<table>
  <tr><th>Dataset</th><th>Group</th><th>Description</th><th>Language</th><th>Date</th></tr>
  <tr><td>FineWeb-1</td><td>English Web</td><td>Large-scale English web text from Common Crawl, quality-filtered</td><td>ISO 639-1</td><td>Crawl date</td></tr>
  <tr><td>FineWeb-edu</td><td>English Web</td><td>Educational-quality subset of Common Crawl web text (score &ge; 2)</td><td>ISO 639-1</td><td>Crawl date</td></tr>
  <tr><td>DCLM</td><td>English Web</td><td>DataComp for Language Models, English web text with quality filtering</td><td>ISO 639-1</td><td>Crawl date</td></tr>
  <tr><td>FineWeb-2</td><td>Multilingual Web</td><td>Multilingual Common Crawl web text, quality-filtered per language</td><td>ISO 639-3</td><td>Crawl date</td></tr>
  <tr><td>FineMath</td><td>Math</td><td>Mathematical content from the web</td><td>ISO 639-3</td><td>Crawl date</td></tr>
  <tr><td>InfiWebMath</td><td>Math</td><td>Web-crawled mathematical content</td><td>ISO 639-3</td><td>Crawl date</td></tr>
  <tr><td>MegaMath-Web</td><td>Math</td><td>Large-scale mathematical web data</td><td>ISO 639-3</td><td>Crawl date</td></tr>
  <tr><td>StarCoder</td><td>Code</td><td>Permissively licensed source code from GitHub</td><td>None</td><td>None</td></tr>
  <tr><td>StarCoder-extras</td><td>Code</td><td>Additional code data from GitHub</td><td>None</td><td>None</td></tr>
  <tr><td>StackV2-edu</td><td>Code</td><td>Educational-quality code from GitHub</td><td>None</td><td>None</td></tr>
  <tr><td>Wikipedia</td><td>Multilingual Curated</td><td>Wikipedia dumps across many languages</td><td>ISO 639-3</td><td>Dump date</td></tr>
  <tr><td>EuroParl</td><td>Multilingual Curated</td><td>European Parliament proceedings as parallel translation pairs</td><td>Language pair</td><td>None</td></tr>
  <tr><td>ParaDocs</td><td>Multilingual Curated</td><td>Parallel documents as translation pairs</td><td>Language pair</td><td>None</td></tr>
  <tr><td>FLAN</td><td>English Curated</td><td>Flan collection of instruction-following templates</td><td>None (English)</td><td>None</td></tr>
  <tr><td>EuroBlocks</td><td>English Curated</td><td>Synthetic SFT data in European languages</td><td>None</td><td>None</td></tr>
  <tr><td>Institutional Books</td><td>English Curated</td><td>Scanned books from institutions, OCR-quality filtered</td><td>ISO 639-3</td><td>Publication date</td></tr>
  <tr><td>Gutenberg</td><td>English Curated</td><td>Project Gutenberg public domain books</td><td>ISO 639-3</td><td>None</td></tr>
  <tr><td>Canaries</td><td>English Curated</td><td>Privacy and security canary documents</td><td>None</td><td>None</td></tr>
  <tr><td>SFT-Mixture</td><td>Posttraining</td><td>Supervised fine-tuning conversation mix</td><td>None</td><td>None</td></tr>
  <tr><td>Alignment</td><td>Posttraining</td><td>RLHF and DPO alignment data</td><td>None</td><td>None</td></tr>
</table>

<h2>Caveats and Limitations</h2>
<ul>
  <li>Search is capped at the first 10,000 results due to Elasticsearch pagination constraints. For exhaustive enumeration, query the ES API directly using <code>curl</code> or a client.</li>
  <li>The index may be partially populated while data is still being ingested.</li>
  <li>Language and date metadata are absent for many datasets. Use the "include documents without" toggles in the filter panel to control whether untagged documents appear when filtering.</li>
  <li>EuroParl and ParaDocs documents contain text from both sides of a translation pair (e.g. <code>lt: ... \n sk: ...</code>). Their language is stored as a pair in the sources provenance but is not in the top-level language filter.</li>
  <li>Web-crawled documents may retain HTML entities in the stored text. The search index strips these for matching, but they may appear in the displayed text.</li>
</ul>
</article>`;
}

/* ─── People content ─────────────────────────────────────────────── */
function buildPeople() {
  const people = [
    { name: "Alexander Sternfeld",     role: "Lead Engineer",    img: "alexander.jfif" },
    { name: "Anastasiia Kucherenko",   role: "Senior Engineer",  img: "anastasiia.jfif" },
    { name: "Inés Altemir Mariñas",    role: "Engineer",         img: "ines.jfif" },
    { name: "Arthur Wuhrmann",         role: "Engineer",         img: null },
    { name: "Andrei Kucharavy",        role: "Project Lead",     img: "andrei.jfif" },
  ];

  const cards = people.map(p => {
    const initials = p.name.split(" ").map(n => n[0]).join("").slice(0, 2);
    const avatar = p.img
      ? `<img src="/images/${p.img}" alt="${esc(p.name)}">`
      : `<div class="avatar-initials">${initials}</div>`;
    return `<div class="person-card">
      <div class="person-avatar">${avatar}</div>
      <div class="person-name">${esc(p.name)}</div>
      <div class="person-role">${esc(p.role)}</div>
    </div>`;
  }).join("");

  return `<div>
<h1 style="font-size:26px;font-weight:700;letter-spacing:-.02em;margin-bottom:14px;color:var(--text)">People</h1>
<p class="people-intro">
  Apertus Data Search is part of the <strong>Apertus Safety team</strong>'s effort to provide
  transparency about the data used to train Apertus. Knowing what text a model was trained on
  is a prerequisite for understanding its capabilities, biases, and potential failure modes.
  This platform makes the full training corpus searchable and traceable for researchers inside
  and outside the project.
</p>
<div class="people-grid">${cards}</div>
</div>`;
}

/* ─── Search mode ─────────────────────────────────────────────────── */
const MODE_HELP = {
  all:    "Every word must occur, in any order.",
  any:    "At least one of the words must occur.",
  phrase: "The words must occur together, in this order. Case, accents and punctuation are ignored.",
};

function renderMode() {
  $("mode-help").textContent = MODE_HELP[S.mode];
  $("slop-row").hidden = S.mode !== "phrase";
  const n = S.must.length + S.should.length + S.mustNot.length;
  const mb = $("badge-mode");
  const label = [S.mode !== "all" ? S.mode : "", n ? `${n} phrase${n > 1 ? "s" : ""}` : ""].filter(Boolean).join(" · ");
  mb.hidden = !label; mb.textContent = label;
}

function linesOf(id) {
  return $(id).value.split("\n").map(s => s.trim()).filter(Boolean);
}

function readPhrases() {
  S.must = linesOf("must-input"); S.should = linesOf("should-input"); S.mustNot = linesOf("mustnot-input");
  if (S.must.length || S.should.length || S.mustNot.length) $("adv-box").open = true;
  renderMode();
}

function hasQuery() {
  return Boolean(si.value.trim() || S.must.length || S.should.length || S.mustNot.length);
}

/* ─── Search ──────────────────────────────────────────────────────── */
function doSearch(resetPage = false) {
  if (resetPage) S.page = 0;
  S.query = si.value;
  readPhrases();
  runSearch();
}

async function runSearch() {
  S.loading = true;
  showLoading();

  const p = new URLSearchParams();
  if (S.query)       p.set("q", S.query);
  if (S.mode !== "all") p.set("mode", S.mode);
  if (S.slop)        p.set("slop", S.slop);
  S.must.forEach   (x => p.append("must",     x));
  S.should.forEach (x => p.append("should",   x));
  S.mustNot.forEach(x => p.append("must_not", x));
  if (S.exactTotal)  p.set("exact_total", "true");
  S.selDS.forEach   (d => p.append("datasets",  d));
  S.selLangs.forEach(l => p.append("languages", l));
  // The sidebar already resolves languages to exact codes (Umbrella vs Specific), so the
  // server must not widen them again.
  if (S.selLangs.size) p.set("exact_languages", "true");
  if (S.dateFrom)    p.set("date_from", S.dateFrom);
  if (S.dateTo)      p.set("date_to",   S.dateTo);
  if (S.inclNoLang)  p.set("include_no_lang", "true");
  if (S.inclNoDate)  p.set("include_no_date", "true");
  p.set("page", S.page);
  p.set("size", 10);

  try {
    const r  = await fetch(`/api/search?${p}`);
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    S.results = await r.json();
  } catch (err) {
    S.results = { total: 0, hits: [], _error: err.message };
  }

  S.loading = false;
  renderResults();
  renderHeader();
  renderPagination();
  updateBadges();
}

function showLoading() {
  $("results-list").innerHTML =
    `<div class="loading-state"><div class="spinner"></div><p>Searching…</p></div>`;
  $("results-header").innerHTML = "";
  $("pagination").innerHTML     = "";
}

/* ─── Render results ─────────────────────────────────────────────── */
function renderHeader() {
  if (!S.results) return;
  const { total, total_relation, hits, _error } = S.results;
  if (_error) { $("results-header").textContent = `Error: ${_error}`; return; }
  if (total === 0) { $("results-header").textContent = "No results found."; return; }
  const from = S.page * 10 + 1, to = S.page * 10 + hits.length;
  // "gte": Elasticsearch stopped counting at 10,000. "Count all matches exactly" gives the real number.
  const totalTxt = total_relation === "gte" ? `${fmt(total)}+` : fmt(total);
  $("results-header").innerHTML =
    `Showing <strong>${fmt(from)}–${fmt(to)}</strong> of <strong>${totalTxt}</strong> results`;
}

function renderResults() {
  if (!S.results) return;
  const { hits, _error } = S.results;
  const el = $("results-list");

  if (_error) {
    el.innerHTML = `<div class="empty-state"><div class="empty-icon">⚠</div><p>${esc(_error)}</p></div>`;
    return;
  }
  if (!hits.length) {
    el.innerHTML = `<div class="empty-state"><div class="empty-icon">🔍</div>
      <p>No results found</p><p class="empty-sub">Try different terms or fewer filters</p></div>`;
    return;
  }

  el.innerHTML = hits.map(cardHtml).join("");
}

// Dates after 2025 in the index are not real crawl dates (StackV2-edu timestamps up to
// 2036, Institutional Books' 9999-01-01 placeholder), so selection stops at 2025-12-31.
// The inputs' max attribute limits the picker; a later date typed by hand is set back.
function clampDate(input) {
  if (input.value && input.max && input.value > input.max) input.value = input.max;
  return input.value;
}

// A deduplicated document carries the crawl date of every copy, and the date filter
// matches it if any one of them is in the window. Show the dates inside the window first,
// so the date next to the calendar icon is one that matched. Order is otherwise kept.
function datesForDisplay(dates) {
  if (!S.dateFrom && !S.dateTo) return dates;
  const inWindow = d => {
    const day = String(d).slice(0, 10);  // ISO timestamps: compare the YYYY-MM-DD part
    return (!S.dateFrom || day >= S.dateFrom) && (!S.dateTo || day <= S.dateTo);
  };
  return [...dates.filter(inWindow), ...dates.filter(d => !inWindow(d))];
}

function cardHtml(hit) {
  const exp = S.expanded.has(hit.id);
  const tab = S.activeTab[hit.id] || "text";

  const badges = [
    ...hit.datasets.map(dsBadge),
    ...hit.language.slice(0, 4).map(l => `<span class="badge b-lang" title="${esc(l)}">${esc(langShort(l))}</span>`),
  ].join("");

  const meta = [];
  const firstUrl = hit.sources?.find(s => s.url)?.url;
  if (firstUrl) meta.push(`<a href="${esc(firstUrl)}" target="_blank" rel="noopener" title="${esc(firstUrl)}">🔗 ${esc(trimUrl(firstUrl))}</a>`);
  if (hit.date?.length)     meta.push(`<span>📅 ${esc(datesForDisplay(hit.date).slice(0,2).join(", "))}</span>`);
  if (hit.source_count > 1) meta.push(`<span>🔁 ${hit.source_count} sources</span>`);

  const srcCount = hit.sources?.length || 0;

  return `
<div class="result-card" id="card-${hit.id}">
  <div class="card-top">
    <div class="card-badges">${badges}</div>
    <div class="card-actions">
      <button class="icon-btn expand-btn${exp ? " active" : ""}" data-id="${hit.id}" title="Expand / collapse">
        ${exp ? "▲" : "▼"}
      </button>
      <button class="icon-btn export-btn" data-id="${hit.id}" title="Export as JSON">⬇</button>
    </div>
  </div>
  <div class="card-snippet">${hit.snippet}</div>
  ${meta.length ? `<div class="card-meta">${meta.join("")}</div>` : ""}
  <div class="doc-id">${esc(hit.id)}</div>
  <div class="card-expanded${exp ? " open" : ""}" id="exp-${hit.id}">
    <div class="tab-bar">
      <button class="tab-btn${tab==="text"    ?" active":""}" data-doc="${hit.id}" data-tab="text">Full Text</button>
      <button class="tab-btn${tab==="sources" ?" active":""}" data-doc="${hit.id}" data-tab="sources">Sources (${srcCount})</button>
      <button class="tab-btn${tab==="similar" ?" active":""}" data-doc="${hit.id}" data-tab="similar">Similar</button>
    </div>
    <div class="tab-panel${tab==="text"    ?" active":""}" id="tp-text-${hit.id}">${renderText(hit)}</div>
    <div class="tab-panel${tab==="sources" ?" active":""}" id="tp-sources-${hit.id}">${renderSources(hit)}</div>
    <div class="tab-panel${tab==="similar" ?" active":""}" id="tp-similar-${hit.id}">
      <button class="load-similar-btn" data-id="${hit.id}">≈ Find similar documents</button>
    </div>
  </div>
</div>`;
}

function renderText(hit) {
  const isPost = hit.datasets.some(d => d === "sft-mixture" || d === "alignment");
  if (isPost && hit.text) return parseChatText(hit.text);
  return `<div class="full-text">${esc(hit.text || "(no text)")}</div>`;
}

function parseChatText(text) {
  const turns = text.split(/\n\n(?=(?:System|User|Assistant):\s)/);
  if (turns.length < 2) return `<div class="full-text">${esc(text)}</div>`;
  return turns.map(t => {
    const m = t.match(/^(System|User|Assistant):\s([\s\S]*)/);
    if (!m) return `<div class="full-text">${esc(t)}</div>`;
    return `<div class="chat-turn ${m[1].toLowerCase()}">
      <div class="chat-role">${m[1]}</div>
      <div class="chat-content">${esc(m[2])}</div>
    </div>`;
  }).join("");
}

function renderSources(hit) {
  const sources = hit.sources || [];
  if (!sources.length) return `<p style="color:var(--text-muted);font-size:13.5px">No source metadata.</p>`;
  const SKIP = new Set(["text"]);
  return `<div class="sources-list">${sources.map((s, i) => {
    const fields = Object.entries(s).filter(([k, v]) => !SKIP.has(k) && v != null && v !== "");
    const nonDs  = fields.filter(([k]) => k !== "dataset");
    return `<div class="source-card">
      <div class="source-header">${dsBadge(s.dataset)}<span>Source ${i+1}</span></div>
      <div class="source-fields">${nonDs.map(([k, v]) => {
        const display = k === "url"
          ? `<a href="${esc(v)}" target="_blank" rel="noopener">${esc(trimUrl(v))}</a>`
          : esc(String(v));
        return `<div class="src-field"><span class="src-key">${k}</span><span class="src-val">${display}</span></div>`;
      }).join("")}</div>
    </div>`;
  }).join("")}</div>`;
}

/* ─── Expand / collapse ─────────────────────────────────────────── */
function toggleExpand(id) {
  const panel = document.getElementById(`exp-${id}`);
  const btn   = document.querySelector(`.expand-btn[data-id="${id}"]`);
  if (S.expanded.has(id)) {
    S.expanded.delete(id);
    panel?.classList.remove("open");
    if (btn) { btn.textContent = "▼"; btn.classList.remove("active"); }
  } else {
    S.expanded.add(id);
    panel?.classList.add("open");
    if (btn) { btn.textContent = "▲"; btn.classList.add("active"); }
  }
}

/* ─── Tab switching ─────────────────────────────────────────────── */
function switchTab(docId, tab) {
  S.activeTab[docId] = tab;
  const panel = document.getElementById(`exp-${docId}`);
  if (!panel) return;
  panel.querySelectorAll(".tab-btn").forEach(b => b.classList.toggle("active", b.dataset.tab === tab));
  panel.querySelectorAll(".tab-panel").forEach(p => {
    const panelTab = p.id.replace(`tp-`, "").replace(`-${docId}`, "");
    p.classList.toggle("active", panelTab === tab);
  });
}

/* ─── Similar documents ─────────────────────────────────────────── */
async function loadSimilar(docId) {
  const container = document.getElementById(`tp-similar-${docId}`);
  if (!container) return;
  container.innerHTML = `<div class="loading-state" style="padding:30px"><div class="spinner"></div></div>`;
  S.expanded.add(docId);
  document.getElementById(`exp-${docId}`)?.classList.add("open");
  const btn = document.querySelector(`.expand-btn[data-id="${docId}"]`);
  if (btn) { btn.textContent = "▲"; btn.classList.add("active"); }
  switchTab(docId, "similar");

  try {
    const r    = await fetch(`/api/similar/${docId}`);
    const data = await r.json();
    if (!data.hits?.length) {
      container.innerHTML = `<p style="color:var(--text-muted);font-size:13.5px">No similar documents found.</p>`;
      return;
    }
    container.innerHTML = `<div class="similar-grid">${data.hits.map(h => `
      <div class="mini-card">
        <div class="mini-card-badges">
          ${h.datasets.map(dsBadge).join("")}
          ${h.language.slice(0,2).map(l=>`<span class="badge b-lang" title="${esc(l)}">${esc(langShort(l))}</span>`).join("")}
        </div>
        <div class="mini-card-snippet">${h.snippet || esc((h.text||"").slice(0,260))}</div>
        <div class="doc-id" style="padding:6px 0 0">${esc(h.id)}</div>
      </div>`).join("")}</div>`;
  } catch (err) {
    container.innerHTML = `<p style="color:#ef4444;font-size:13.5px">Error: ${esc(err.message)}</p>`;
  }
}

/* ─── Export ─────────────────────────────────────────────────────── */
function exportDoc(hit) {
  const blob = new Blob([JSON.stringify(hit, null, 2)], { type: "application/json" });
  const url  = URL.createObjectURL(blob);
  const a    = Object.assign(document.createElement("a"), {
    href: url, download: `doc-${hit.id.slice(0, 12)}.json`
  });
  a.click();
  URL.revokeObjectURL(url);
}

/* ─── Sidebar rendering ─────────────────────────────────────────── */
function renderSidebar() { renderDatasets(); renderLangs(); }

function renderDatasets() {
  const counts = {};
  (S.aggs?.datasets || []).forEach(d => { counts[d.key] = d.count; });

  $("dataset-filters").innerHTML = GROUPS.map(g => {
    const collapsed = S.collapsedDS.has(g.id);
    const selCount  = g.datasets.filter(d => S.selDS.has(d)).length;
    const items = g.datasets.map(d => {
      const meta = DS[d] || { label: d };
      const cnt  = counts[d];
      return `<div class="filter-item" onclick="toggleDS('${d}')">
        <input type="checkbox" id="ck-${d}" ${S.selDS.has(d)?"checked":""} onclick="event.stopPropagation();toggleDS('${d}')">
        <label for="ck-${d}">${meta.label}</label>
        ${cnt != null ? `<span class="filter-count">${fmt(cnt)}</span>` : ""}
      </div>`;
    }).join("");
    return `<div class="dataset-group">
      <div class="group-header" style="color:${g.color}" onclick="toggleDSGroup('${g.id}')">
        <span class="toggle-arrow">${collapsed ? "▸" : "▾"}</span>
        <span class="group-label-text">${g.label}</span>
        ${selCount ? `<span class="group-sel-count">${selCount}</span>` : ""}
      </div>
      ${collapsed ? "" : `<div class="group-items">${items}</div>`}
    </div>`;
  }).join("");
}

const LANG_VIEW_HELP = {
  umbrella: "One entry per language. A macrolanguage includes all its varieties: Chinese = Mandarin + Cantonese + Wu + …",
  specific: "Individual languages as labelled in the index. Codes of the same language are merged (en + eng).",
};

function renderLangs() {
  const langSearchEl = $("lang-search");
  $("lang-tabs").innerHTML =
    `<div class="lang-tabs" role="tablist">${["umbrella", "specific"].map(v =>
      `<button class="lang-tab${S.langView === v ? " active" : ""}" role="tab" aria-selected="${S.langView === v}"
        onclick="setLangView('${v}')">${v === "umbrella" ? "Umbrella" : "Specific"}</button>`).join("")}</div>` +
    (S.langView ? `<div class="null-note">${LANG_VIEW_HELP[S.langView]}</div>` : "");
  if (!S.langView) {
    langSearchEl.style.display = "none";
    $("language-filters").innerHTML = "";
    return;
  }
  langSearchEl.style.display = "";

  const all = langGroups(S.langView);
  const q   = S.langQ;
  const filtered = q
    ? all.filter(g => g.label.toLowerCase().includes(q) || g.codes.some(c => c.toLowerCase().includes(q)))
    : all;
  const shown = S.showAllL ? filtered : filtered.slice(0, 25);

  $("language-filters").innerHTML =
    shown.map(g => {
      const i = all.indexOf(g);
      const on = g.codes.every(c => S.selLangs.has(c));
      const note = [g.codes.length > 1 ? g.codes.join(", ") : "", g.umbrellaLabelled ? "umbrella label" : ""]
        .filter(Boolean).join(" · ");
      return `
      <div class="filter-item" onclick="toggleLangGroup(${i})" title="${esc(g.codes.join(", "))}">
        <input type="checkbox" id="lk-${i}" ${on ? "checked" : ""} onclick="event.stopPropagation();toggleLangGroup(${i})">
        <label for="lk-${i}">${esc(g.label)}${note ? ` <span class="lang-codes">${esc(note)}</span>` : ""}</label>
        <span class="filter-count">${fmt(g.count)}</span>
      </div>`;
    }).join("") +
    (filtered.length > 25 && !S.showAllL
      ? `<button class="show-more-btn" onclick="S.showAllL=true;renderLangs()">Show all ${filtered.length} languages</button>`
      : "");
}

function setLangView(view) {
  S.langView = S.langView === view ? null : view;
  S.showAllL = false;
  renderLangs();
}

// The index labels languages inconsistently: ISO 639-1 in the English web data (`en`),
// ISO 639-3 elsewhere (`eng`), and individual languages rather than their macrolanguage
// (`cmn`, `yue`, never `zh`). lang_iso.json (the SIL ISO 639-3 tables, shared with the
// server) resolves that:
//   specific: one entry per ISO 639-3 language, merging its codes (en + eng);
//   umbrella: one entry per macrolanguage with all its member languages (Chinese =
//             cmn + yue + wuu + …), and every other language on its own.
// Documents labelled only with a macrolanguage code (Estonian `et`, beside Standard
// Estonian `ekk`) are their own entry under Specific, marked "umbrella label".
function iso3Of(code) {
  const base = normLang(code);
  return LANG_ISO.alias_of[base] || base;
}

function memberOf() {
  if (!S._memberOf) {
    S._memberOf = {};
    Object.entries(LANG_ISO.members).forEach(([m, list]) => list.forEach(c => { S._memberOf[c] = m; }));
  }
  return S._memberOf;
}

function langGroups(view) {
  if (S._langGroupsFor !== S.aggs) { S._langGroups = {}; S._langGroupsFor = S.aggs; }
  if (S._langGroups[view]) return S._langGroups[view];
  const byKey = new Map();
  (S.aggs?.languages || []).forEach(l => {
    const iso3 = iso3Of(l.key);
    const isMacro = iso3 in LANG_ISO.members;
    const key = view === "umbrella" ? (memberOf()[iso3] || iso3) : iso3;
    let g = byKey.get(key);
    if (!g) {
      const label = key in LANG_ISO.members
        ? (LANG_NAMES[key] || LANG_ISO.macro_names[key] || key)
        : langLabel(l.key);
      g = { label, codes: [], count: 0, umbrellaLabelled: view === "specific" && isMacro };
      byKey.set(key, g);
    }
    g.codes.push(l.key); g.count += l.count;
  });
  S._langGroups[view] = [...byKey.values()].sort((a, b) => b.count - a.count);
  return S._langGroups[view];
}

function toggleLangGroup(i) {
  const g = langGroups(S.langView || "specific")[i];
  if (!g) return;
  const on = g.codes.every(c => S.selLangs.has(c));
  g.codes.forEach(c => on ? S.selLangs.delete(c) : S.selLangs.add(c));
  renderLangs();
  doSearch(true);
}

function updateBadges() {
  const db = $("badge-datasets"); db.hidden = !S.selDS.size;    db.textContent = S.selDS.size;
  // Count languages, not codes: English is two codes, Chinese several, but each one choice.
  const nLangs = langGroups("umbrella").filter(g => g.codes.some(c => S.selLangs.has(c))).length;
  const lb = $("badge-langs");    lb.hidden = !nLangs;          lb.textContent = nLangs;
}

function toggleDS(name) {
  S.selDS.has(name) ? S.selDS.delete(name) : S.selDS.add(name);
  renderDatasets();
  doSearch(true);
}

function toggleDSGroup(gid) {
  S.collapsedDS.has(gid) ? S.collapsedDS.delete(gid) : S.collapsedDS.add(gid);
  renderDatasets();
}

function resetFilters() {
  S.selDS.clear(); S.selLangs.clear();
  S.dateFrom = ""; S.dateTo = "";
  S.inclNoLang = false; S.inclNoDate = false;
  $("date-from").value = ""; $("date-to").value = "";
  $("incl-no-lang").checked = false; $("incl-no-date").checked = false;
  S.langQ = ""; S.showAllL = false; $("lang-search").value = "";
  S.mode = "all"; S.slop = 0; S.exactTotal = false;
  document.querySelector('input[name="match-mode"][value="all"]').checked = true;
  $("slop-input").value = 0; $("exact-total").checked = false;
  ["must-input", "should-input", "mustnot-input"].forEach(id => { $(id).value = ""; });
  $("adv-box").open = false;
  renderSidebar(); updateBadges(); doSearch(true);
}

/* ─── Pagination ─────────────────────────────────────────────────── */
function renderPagination() {
  if (!S.results || S.results.total === 0) { $("pagination").innerHTML = ""; return; }
  const total = Math.min(Math.ceil(S.results.total / 10), 1000);
  if (total <= 1) { $("pagination").innerHTML = ""; return; }
  const p = S.page;
  const pages = pageNums(p, total);
  $("pagination").innerHTML = [
    `<button class="page-btn" ${p===0?"disabled":""} onclick="gotoPage(${p-1})">← Prev</button>`,
    ...pages.map(n => n === "…"
      ? `<span class="page-ellipsis">…</span>`
      : `<button class="page-btn${n===p?" active":""}" onclick="gotoPage(${n})">${n+1}</button>`),
    `<button class="page-btn" ${p>=total-1?"disabled":""} onclick="gotoPage(${p+1})">Next →</button>`,
  ].join("");
}

function pageNums(cur, total) {
  if (total <= 7) return Array.from({length:total},(_,i)=>i);
  if (cur < 4)       return [0,1,2,3,4,"…",total-1];
  if (cur > total-5) return [0,"…",total-5,total-4,total-3,total-2,total-1];
  return [0,"…",cur-1,cur,cur+1,"…",total-1];
}

function gotoPage(p) {
  S.page = p;
  runSearch();
  window.scrollTo({ top: 0, behavior: "smooth" });
}

/* ─── Helpers ────────────────────────────────────────────────────── */
function dsBadge(name) {
  const meta = DS[name];
  const cls  = meta ? `b-${meta.group}` : "b-lang";
  const lbl  = meta?.label || name;
  return `<span class="badge ${cls}">${esc(lbl)}</span>`;
}

function fmt(n) {
  if (n == null) return "?";
  if (n >= 1e9) return (n/1e9).toFixed(1)+"B";
  if (n >= 1e6) return (n/1e6).toFixed(1)+"M";
  if (n >= 1e3) return (n/1e3).toFixed(1)+"K";
  return n.toLocaleString();
}

function esc(s) {
  if (!s) return "";
  return String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;").replace(/"/g,"&quot;");
}

function trimUrl(u) {
  try {
    const p = new URL(u);
    const s = p.hostname + p.pathname;
    return s.length > 65 ? s.slice(0,65)+"…" : s;
  } catch { return u.length > 65 ? u.slice(0,65)+"…" : u; }
}

/* Expose for inline onclick (sidebar, pagination) */
window.toggleDS   = toggleDS;
window.toggleLangGroup  = toggleLangGroup;
window.gotoPage         = gotoPage;
window.S                = S;
window.renderLangs      = renderLangs;
window.toggleDSGroup    = toggleDSGroup;
window.setLangView       = setLangView;

init();
