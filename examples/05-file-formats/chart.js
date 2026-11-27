// 05 · Row and columnar formats

const F = PIPE.experiments.formats;
d3.select("#rows").text(fmtInt(F.rows));

// ---- Layout toy: 6 taps x 4 columns ----
const COLS = [{ k: "tap_id", c: "#2a78d6" }, { k: "card", c: "#1baf7a" }, { k: "stop", c: "#6250d6" }, { k: "fare", c: "#eda100" }];
const TOY = d3.range(6).map((i) => ({ tap_id: "T" + (i + 1), card: "C" + (41 + i * 7), stop: "S0" + ((i * 3) % 9 + 1), fare: [330, 220, 440, 330, 220, 550][i] }));
let layout = "row";
d3.select("#legend").html(COLS.map((c) => `<span><span class="swatch" style="background:${c.c}"></span>${c.k}</span>`).join(""));

function drawLayout() {
  const q = document.getElementById("q").value;
  const cells = layout === "row"
    ? TOY.flatMap((r, i) => COLS.map((c) => ({ col: c, row: i, v: r[c.k] })))
    : COLS.flatMap((c) => TOY.map((r, i) => ({ col: c, row: i, v: r[c.k] })));
  const needed = (d) => q === "none" || (q === "avg" ? d.col.k === "fare" : d.row === 3);
  // Storage is read in blocks and chunks, not single cells:
  //   row layout   -> a column query reads every record; one record is one contiguous run
  //   column layout -> a column query reads one chunk; one record needs a piece of every chunk
  const read = (d) => q === "none" || (layout === "row" ? (q === "avg" || d.row === 3) : (q === "one" || d.col.k === "fare"));
  d3.select("#strip").selectAll("div.cell").data(cells).join("div").attr("class", (d) => "cell" + (read(d) ? "" : " skip"))
    .style("background", (d) => d.col.c).attr("title", (d) => `${d.col.k} of row ${d.row + 1}`).text((d) => d.v);
  const n = cells.filter(read).length;
  const msg = {
    "row-avg": "Row layout: the fares are scattered through every record, so the whole file is read to get one column.",
    "col-avg": "Columnar layout: the fares sit together in one run. Read 6 cells, skip the other 18.",
    "row-one": "Row layout: one record is one contiguous run. Fetching a whole record is cheap, which is why Avro suits messages.",
    "col-one": "Columnar layout: one record is scattered across every column, so fetching it touches every chunk. Bad for lookups, fine for analytics."
  }[`${layout}-${q}`] || "Pick a query to see what has to be read.";
  d3.select("#layout-note").html(`${msg} <b>Read ${n} of ${cells.length} cells, of which ${cells.filter(needed).length} were wanted.</b>`);
}
d3.selectAll("[data-layout]").on("click", function () {
  layout = this.dataset.layout;
  d3.selectAll("[data-layout]").classed("active", function () { return this.dataset.layout === layout; });
  drawLayout();
});
document.getElementById("q").addEventListener("change", drawLayout);
drawLayout();

// ---- Sizes ----
barChart("#size-chart", [
  { label: "CSV", value: F.csv_bytes / 1e6, colour: "#9b9a93", text: kb(F.csv_bytes) },
  { label: "Columnar", value: F.columnar_bytes / 1e6, colour: "#2a78d6", text: `${kb(F.columnar_bytes)} (${(F.csv_bytes / F.columnar_bytes).toFixed(1)}× smaller)` }
], { width: 420, height: 200, title: "Whole table on disk (MB)", horizontal: true, margin: { left: 80, right: 150 }, tickFormat: (d) => d + "" });

const colItems = Object.entries(F.column_bytes).sort((a, b) => b[1] - a[1])
  .map(([k, v]) => ({ label: k, value: v / 1e3, colour: "#2a78d6", text: kb(v) }));
barChart("#col-chart", colItems, { width: 420, height: 300, title: "Columnar size per column (KB)", horizontal: true, margin: { left: 96, right: 60 } });

// ---- Queries ----
function showQuery(key) {
  const q = F[key];
  d3.select("#sql").text(q.sql);
  const saving = 1 - q.bytes_read / F.csv_bytes;
  d3.select("#q-stats").html(`
    <div class="stat"><div class="label">Answer</div><div class="value">${key === "q1" ? q.answer + "¢" : fmtInt(q.answer)}</div></div>
    <div class="stat"><div class="label">CSV must read</div><div class="value">${kb(F.csv_bytes)}</div></div>
    <div class="stat"><div class="label">Columnar reads</div><div class="value">${kb(q.bytes_read)}</div></div>
    <div class="stat"><div class="label">Saved</div><div class="value">${fmtPct(saving)}</div></div>`);
  d3.select("#rgs").selectAll("div.rg").data(d3.range(F.row_groups)).join("div").attr("class", "rg")
    .html((i) => `<div class="box ${isRead(key, i, q) ? "read" : "skipped"}">${isRead(key, i, q) ? "read" : "skip"}</div>${i + 1}`);
  d3.select("#q-note").html(key === "q1"
    ? `<b>Column pruning.</b> Only route_id and fare_cents are read, from all ${F.row_groups} row groups (every group has every route, so none can be skipped). The other eight columns are never touched.`
    : `<b>Predicate pushdown.</b> The footer says each row group's min and max event_date. Groups whose range can't contain 2026-03-06 are skipped without being opened: ${q.skipped} of ${F.row_groups} here. Data sorted or partitioned by the filter column makes this work best.`);
}
// Which row groups the reader actually opened, as recorded by colstore.read_table
const isRead = (key, i, q) => q.groups_read.includes(i);
d3.selectAll("[data-q]").on("click", function () {
  d3.selectAll("[data-q]").classed("active", false); d3.select(this).classed("active", true); showQuery(this.dataset.q);
});
showQuery("q1");
