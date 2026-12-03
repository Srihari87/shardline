// Shardline dashboard. No dependencies; every value from the server is
// inserted as text (never as HTML).
"use strict";

const $ = (sel) => document.querySelector(sel);
const NODE_COLORS = ["--n0", "--n1", "--n2", "--n3", "--n4"];
let live = false;
let nodeIndex = {};

// ── helpers ─────────────────────────────────────────────────────────────────

function el(tag, attrs = {}, ...children) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") e.className = v;
    else if (k === "style") for (const [p, val] of Object.entries(v)) e.style.setProperty(p, val); // CSSOM: allowed by the CSP
    else e.setAttribute(k, v);
  }
  for (const c of children) e.append(c instanceof Node ? c : document.createTextNode(String(c)));
  return e;
}
const svgEl = (tag, attrs = {}) => {
  const e = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  return e;
};
const fmt = (n, d = 0) => (n == null || Number.isNaN(n) ? "–" : Number(n).toLocaleString(undefined, { maximumFractionDigits: d }));
const fmtUS = (us) => (us >= 1000 ? fmt(us / 1000, 1) + " ms" : fmt(us, us < 1 ? 2 : us < 10 ? 1 : 0) + " µs");
const fmtBytes = (b) => (b >= 1e6 ? fmt(b / 1e6, 1) + " MB" : b >= 1e3 ? fmt(b / 1e3, 1) + " KB" : fmt(b) + " B");
const color = (addr) => `var(${NODE_COLORS[(nodeIndex[addr] ?? 0) % NODE_COLORS.length]})`;
const keyLabel = (k, empty) => (k === "" ? empty : JSON.stringify(k).slice(1, -1));

async function api(path, body) {
  const opts = body ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : {};
  const r = await fetch(path, opts);
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(data.error || `HTTP ${r.status}`);
  return data;
}

function fillTable(id, rows) {
  const tbody = $(`#${id} tbody`);
  tbody.replaceChildren(...rows.map((cells) => el("tr", {}, ...cells.map((c) =>
    c instanceof Node ? el("td", {}, c) : el("td", {}, c)))));
}

// ── tabs ────────────────────────────────────────────────────────────────────

function showTab(name) {
  for (const b of document.querySelectorAll(".tabs button")) b.setAttribute("aria-selected", String(b.dataset.tab === name));
  for (const s of document.querySelectorAll(".tab")) s.hidden = s.id !== `tab-${name}`;
}
const TABS = ["overview", "engine", "query", "bench"];
for (const b of document.querySelectorAll(".tabs button")) {
  b.addEventListener("click", () => {
    showTab(b.dataset.tab);
    history.replaceState(null, "", `#${b.dataset.tab}`);
  });
}
const initialTab = location.hash.slice(1);
if (TABS.includes(initialTab)) showTab(initialTab);

// ── charts ──────────────────────────────────────────────────────────────────

function lineChart(svg, points, series) {
  const W = 600, H = 160, L = 44, R = 8, T = 8, B = 20;
  svg.replaceChildren();
  const max = Math.max(1, ...series.flatMap((s) => points.map((p) => p[s.key])));
  const nice = Math.pow(10, Math.floor(Math.log10(max)));
  const top = Math.ceil(max / nice) * nice;
  const x = (i) => L + (points.length <= 1 ? 0 : (i / (points.length - 1)) * (W - L - R));
  const y = (v) => T + (1 - v / top) * (H - T - B);
  for (const f of [0, 0.5, 1]) {
    const yy = y(top * f);
    svg.append(svgEl("line", { x1: L, x2: W - R, y1: yy, y2: yy, class: "grid" }));
    const t = svgEl("text", { x: L - 6, y: yy + 4, "text-anchor": "end", class: "axis" });
    t.textContent = series[0].axis(top * f);
    svg.append(t);
  }
  const xl = svgEl("text", { x: L, y: H - 4, class: "axis" });
  xl.textContent = points.length ? `${points.length}s ago` : "no data yet";
  const xr = svgEl("text", { x: W - R, y: H - 4, "text-anchor": "end", class: "axis" });
  xr.textContent = "now";
  svg.append(xl, xr);
  if (points.length < 2) return;
  series.forEach((s, si) => {
    const d = points.map((p, i) => `${i ? "L" : "M"}${x(i).toFixed(1)},${y(p[s.key]).toFixed(1)}`).join("");
    if (si === 0 && s.area) svg.append(svgEl("path", { d: `${d}L${x(points.length - 1)},${y(0)}L${x(0)},${y(0)}Z`, class: "area" }));
    svg.append(svgEl("path", { d, class: s.cls }));
  });
}

function bars(container, items, { unit = (v) => fmt(v), log = false, cls = () => "" } = {}) {
  const max = Math.max(...items.map((i) => i.value), 1);
  const scale = (v) => (log ? Math.log10(v + 1) / Math.log10(max + 1) : v / max);
  container.replaceChildren(el("div", { class: "bars" }, ...items.map((it) =>
    el("div", { class: "bar" },
      el("span", { class: "lab", title: it.label }, it.label),
      el("div", { class: "track" }, el("div", { class: `fill ${cls(it)}`, style: { width: `${Math.max(1, scale(it.value) * 100).toFixed(1)}%` } })),
      el("span", { class: "num" }, unit(it.value))))));
}

// ── live view ───────────────────────────────────────────────────────────────

function kpi(label, value) {
  return el("div", { class: "kpi" }, el("div", { class: "v" }, value), el("div", { class: "l" }, label));
}

function renderOverview(o, series) {
  nodeIndex = {};
  o.nodes.forEach((n, i) => (nodeIndex[n.addr] = i));
  const up = o.nodes.filter((n) => n.up).length;
  const shards = o.nodes.flatMap((n) => n.shards || []);
  const sum = (k) => shards.reduce((a, s) => a + (s[k] || 0), 0);
  const last = series[series.length - 1] || { ops: 0, p99_us: 0 };
  $("#kpis").replaceChildren(
    kpi("nodes up", `${up} / ${o.nodes.length}`),
    kpi("shards", o.shards.length),
    kpi("requests/s now", fmt(last.ops)),
    kpi("p99 latency now", last.ops ? fmtUS(last.p99_us) : "–"),
    kpi("writes since node start", fmt(sum("writes"))),
    kpi("SSTables", fmt(sum("sstables"))),
  );
  $("#mapver").textContent = `shard map v${o.map_version}`;

  lineChart($("#chart-ops"), series, [{ key: "ops", cls: "l1", area: true, axis: (v) => fmt(v) }]);
  lineChart($("#chart-lat"), series, [
    { key: "p50_us", cls: "l1", axis: (v) => fmt(v) },
    { key: "p99_us", cls: "l2", axis: (v) => fmt(v) },
  ]);

  const nodeUp = Object.fromEntries(o.nodes.map((n) => [n.addr, n.up]));
  $("#keyspace").replaceChildren(...o.shards.map((s) => el("div", {
    class: `seg ${nodeUp[s.node] ? "" : "down"}`,
    style: { "background-color": color(s.node) },
    title: `shard ${s.id}: [${keyLabel(s.start, "first key")}, ${keyLabel(s.end, "last key")}) on ${s.node}`,
  }, el("b", {}, `shard ${s.id}`), el("span", {}, `${keyLabel(s.start, "…")} → ${keyLabel(s.end, "…")}`))));

  $("#nodes").replaceChildren(...o.nodes.map((n) => el("div", { class: "node", style: { "border-left-color": color(n.addr) } },
    el("div", {}, el("b", {}, n.addr)),
    el("div", { class: `st ${n.up ? "up" : "down"}` }, n.up ? "● up" : "● down"),
    el("div", { class: "muted st" }, n.up
      ? `shards ${(n.shards || []).map((s) => s.shard).join(", ") || "none"} · map v${n.map_version}`
      : n.error || "unreachable"))));

  fillTable("methods", o.methods.map((m) => [m.method, fmt(m.calls), fmt(m.errors), fmt(m.mean_us), fmt(m.p50_us), fmt(m.p99_us)]));

  const owner = Object.fromEntries(o.shards.map((s) => [s.id, s.node]));
  fillTable("shards", o.nodes.flatMap((n) => (n.shards || []).map((s) => {
    const reads = (s.cache_hits || 0) + (s.cache_misses || 0);
    const amp = s.user_bytes ? ((s.flush_bytes || 0) + (s.compaction_bytes || 0)) / s.user_bytes : null;
    return [`${s.shard}`, owner[s.shard] || n.addr, fmt(s.sstables), fmt(s.memtable_entries), fmt(s.writes),
      s.wal_syncs ? fmt((s.writes || 0) / s.wal_syncs, 1) : "no fsync",
      fmt(s.flushes), fmt(s.compactions), fmt(s.write_stalls),
      reads ? fmt((100 * (s.cache_hits || 0)) / reads, 1) + "%" : "–", fmt(s.bloom_skips), amp == null ? "–" : fmt(amp, 2) + "×"];
  })));

  fillTable("queries", [...o.queries].reverse().map((q) => [
    new Date(q.t * 1000).toLocaleTimeString(),
    `${q.op}${q.prefix ? ` prefix "${q.prefix}"` : ""}${q.start || q.end ? ` [${q.start || "…"}, ${q.end || "…"})` : ""}`,
    q.pushdown ? "yes" : "no",
    q.error ? `error: ${q.error}` : q.has_value ? fmt(q.value) : "none",
    fmtBytes(q.bytes_moved), fmt(q.ms, 1), fmt(q.retries),
  ]));
}

async function poll() {
  try {
    const [o, series] = await Promise.all([api("api/overview"), api("api/series")]);
    if (!live) {
      live = true;
      $("#mode").textContent = "live";
      $("#mode").className = "pill live";
      $("#demo-banner").hidden = true;
    }
    renderOverview(o, series);
  } catch (e) {
    if (!live) return enterDemo();
    $("#mode").textContent = "connection lost";
    $("#mode").className = "pill demo";
  }
  setTimeout(poll, 2000);
}

function enterDemo() {
  $("#mode").textContent = "static demo";
  $("#mode").className = "pill demo";
  $("#demo-banner").hidden = false;
  for (const id of ["overview", "engine", "query"]) {
    $(`#tab-${id}`).replaceChildren(el("div", { class: "card muted" },
      "This view needs a running cluster: docker compose up --build -d, then open http://localhost:8080."));
  }
  showTab("bench");
}

// ── query and load forms ────────────────────────────────────────────────────

$("#qform").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const f = new FormData(ev.target);
  const q = { op: f.get("op"), start: f.get("start"), end: f.get("end"), prefix: f.get("prefix") };
  const btn = ev.target.querySelector("button");
  btn.disabled = true;
  $("#qerr").textContent = "";
  try {
    const push = await api("api/query", { ...q, pushdown: true });
    const ship = await api("api/query", { ...q, pushdown: false });
    const box = (title, r) => el("div", { class: "box" },
      el("div", { class: "muted" }, title),
      el("div", { class: "big" }, r.has_value ? fmt(r.value) : "no value"),
      el("div", { class: "muted" }, `${fmt(r.count)} keys · ${r.shards} shards · ${fmt(r.ms, 1)} ms`));
    const chart = el("div");
    bars(chart, [
      { label: "pushdown", value: push.bytes_moved },
      { label: "ship every row", value: ship.bytes_moved, b2: true },
    ], { unit: fmtBytes, log: true, cls: (it) => (it.b2 ? "b2" : "") });
    const ratio = push.bytes_moved ? ship.bytes_moved / push.bytes_moved : null;
    $("#qresult").replaceChildren(
      el("div", { class: "cmp" }, box("pushdown", push), box("every row to the coordinator", ship)),
      el("div", { class: "muted" }, "Bytes sent to the coordinator (log scale)"), chart,
      el("p", {}, ratio ? `Pushdown moved ${fmt(ratio, 0)}× fewer bytes for the same answer.` : ""));
  } catch (e) {
    $("#qerr").textContent = e.message;
  } finally {
    btn.disabled = false;
  }
});

$("#lform").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const n = Number(new FormData(ev.target).get("n"));
  const btn = ev.target.querySelector("button");
  btn.disabled = true;
  $("#lresult").textContent = "loading…";
  try {
    const r = await api("api/load", { n });
    $("#lresult").textContent = `${fmt(r.keys)} keys in ${fmt(r.seconds, 1)} s (${fmt(r.keys_per_sec)} keys/s)`;
  } catch (e) {
    $("#lresult").textContent = e.message;
  } finally {
    btn.disabled = false;
  }
});

// ── recorded benchmarks ─────────────────────────────────────────────────────

async function loadBenchmarks() {
  let b;
  try {
    b = await api("benchmarks.json");
  } catch {
    return;
  }
  $("#bench-env").textContent = `${b.environment} Source: ${b.source}`;
  const gc = el("div");
  bars(gc, b.group_commit.flatMap((g) => [
    { label: `${g.backend} · 1`, value: g.one },
    { label: `${g.backend} · 8`, value: g.eight, b2: true },
  ]), { unit: (v) => fmt(v) + "/s", cls: (it) => (it.b2 ? "b2" : "") });
  $("#b-gc").replaceChildren(gc, el("p", { class: "muted" }, "1 vs 8 concurrent writers; 8 writers share each fsync."));
  bars($("#b-push"), [
    { label: "pushdown", value: b.pushdown.with_bytes },
    { label: "every row", value: b.pushdown.without_bytes, b2: true },
  ], { unit: fmtBytes, log: true, cls: (it) => (it.b2 ? "b2" : "") });
  $("#b-push").append(el("p", { class: "muted" },
    `SUM over ${fmt(b.pushdown.keys)} keys on 3 nodes: ${fmt(b.pushdown.without_bytes / b.pushdown.with_bytes)}× fewer bytes (log scale).`));
  const reads = el("div");
  bars(reads, b.sstable_reads.flatMap((r) => [
    { label: `${r.backend} get`, value: r.get_us },
    { label: `${r.backend} multiget·16`, value: r.multiget_us, b2: true },
  ]), { unit: (v) => fmt(v, 1) + " µs", cls: (it) => (it.b2 ? "b2" : "") });
  $("#b-reads").replaceChildren(reads);
  bars($("#b-ex"), b.exchange.map((e) => ({ label: e.mode, value: e.p50_us })),
    { unit: (v) => fmtUS(v), log: true });
  $("#b-ex").append(el("p", { class: "muted" }, "p50 per order (log scale): durability is the fsync."));
  $("#b-findings").replaceChildren(...b.findings.map((f) => el("li", {}, f)));
}

loadBenchmarks();
poll();
