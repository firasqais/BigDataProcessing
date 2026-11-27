// 04 · Ingestion and Kafka

flowDiagram("#flow", {
  width: 860, height: 220, detailTarget: "#flow-detail", label: "Kafka between producers and consumers",
  blocks: [
    { id: "p1", x: 10, y: 20, w: 120, h: 46, title: "Card readers", sub: "producers",
      detail: "Each bus's reader sends taps to the topic, keyed by card_id. Producers don't know or care who reads them." },
    { id: "p2", x: 10, y: 90, w: 120, h: 46, title: "Bus GPS", sub: "producers", detail: "Another producer, another topic, same cluster." },
    { id: "p3", x: 10, y: 160, w: 120, h: 46, title: "Database CDC", sub: "producers", detail: "Change data capture streams every row change from the operational database." },
    { id: "k", x: 220, y: 40, w: 200, h: 140, title: "Kafka topic: taps", sub: "6 partitions, kept 7 days", kind: "store",
      detail: "An append-only, replicated log. Each partition is ordered; records stay for the retention period after they're read, so any consumer can re-read them." },
    { id: "c1", x: 520, y: 20, w: 160, h: 46, title: "Silver job", sub: "consumer group A",
      detail: "One consumer group: its members share the partitions, each partition read by exactly one member." },
    { id: "c2", x: 520, y: 90, w: 160, h: 46, title: "Fraud rules", sub: "consumer group B",
      detail: "A second, independent group reads the same events at its own pace, with its own offsets." },
    { id: "c3", x: 520, y: 160, w: 160, h: 46, title: "Archive to lake", sub: "consumer group C", detail: "A third group lands everything in the data lake (bronze)." },
    { id: "lake", x: 740, y: 90, w: 110, h: 46, title: "Data lake", sub: "bronze", kind: "store", detail: "Raw, untouched copies: see example 06." }
  ],
  links: [{ from: "p1", to: "k" }, { from: "p2", to: "k" }, { from: "p3", to: "k" },
          { from: "k", to: "c1" }, { from: "k", to: "c2" }, { from: "k", to: "c3" }, { from: "c3", to: "lake" }]
});

// ---- Interactive topic ----
const P = 6;
let log, committed, rr, produced;
const CARDS = d3.range(20).map((i) => "C" + String(441 + i * 977).padStart(5, "0"));
d3.select("#track").selectAll("option").data(CARDS).join("option").attr("value", (d) => d).text((d) => d);

function reset() { log = d3.range(P).map(() => []); committed = new Array(P).fill(0); rr = 0; produced = 0; }
function partitionFor(tap, key) {
  if (key === "none") return rr++ % P;
  return hash32(key === "card" ? tap.card : tap.type) % P;
}
function produce() {
  const key = document.getElementById("key").value;
  for (let i = 0; i < 24; i++) {
    const tap = { card: CARDS[Math.floor(Math.random() * CARDS.length)], type: Math.random() < 0.5 ? "on" : "off", n: ++produced };
    const p = partitionFor(tap, key);
    log[p].push({ ...tap, offset: log[p].length });
  }
  render();
}

function assignment(n) {
  const a = d3.range(n).map(() => []);
  for (let p = 0; p < P; p++) a[p % n].push(p);
  return a;
}

function render(msg = "") {
  const n = +document.getElementById("members").value, tracked = document.getElementById("track").value;
  d3.select("#members-out").text(n);
  const a = assignment(n), owner = {};
  a.forEach((ps, m) => ps.forEach((p) => { owner[p] = m; }));
  const COL = ["#2a78d6", "#1baf7a", "#eda100", "#e87ba4", "#6250d6", "#52514e", "#008300", "#eb6834"];
  d3.select("#parts").selectAll("div.part-row").data(d3.range(P)).join("div").attr("class", "part-row")
    .html((p) => `<div class="lbl">Partition ${p} <span style="color:${COL[owner[p]]};font-weight:650">→ consumer ${owner[p] + 1}</span></div>
      <div class="log">${log[p].slice(-28).map((r) => `<div class="rec${r.card === tracked ? " tracked" : ""}${r.offset < committed[p] ? " read" : ""}"
        title="offset ${r.offset}: ${r.card}, tap ${r.type}">${r.offset}</div>`).join("")}</div>`);
  const idle = a.filter((ps) => !ps.length).length;
  const lag = d3.sum(d3.range(P), (p) => log[p].length - committed[p]);
  const trackedParts = new Set(log.flatMap((l, p) => l.filter((r) => r.card === tracked).map(() => p)));
  d3.select("#stats").html(`
    <div class="stat"><div class="label">Records</div><div class="value">${produced}</div></div>
    <div class="stat"><div class="label">Consumer lag</div><div class="value">${lag}</div></div>
    <div class="stat"><div class="label">Idle consumers</div><div class="value" style="color:${idle ? "#b52f2f" : "inherit"}">${idle}</div></div>
    <div class="stat"><div class="label">Partitions holding ${tracked}</div><div class="value">${trackedParts.size}</div></div>`);
  const key = document.getElementById("key").value;
  d3.select("#note").html(msg || (key === "card"
    ? `Keyed by card_id: every tap of ${tracked} (orange) lands in one partition, in order. Order is only guaranteed <i>within</i> a partition.`
    : key === "type" ? "Keyed by tap_type: only two keys, so at most two partitions are used and the rest sit empty. A hot key."
    : `No key: round-robin spreads the load perfectly, but ${tracked}'s taps are scattered over several partitions, so their order is lost.`)
    + (idle ? ` With ${n} consumers and ${P} partitions, ${idle} consumer${idle > 1 ? "s are" : " is"} idle: a group can't use more members than partitions.` : ""));
}

d3.select("#produce").on("click", produce);
d3.select("#consume").on("click", () => { committed = log.map((l) => l.length); render("Every member read its partitions and committed its offsets: lag is 0. The records are still in the log."); });
d3.select("#replay").on("click", () => { committed = new Array(P).fill(0); render("Offsets reset to 0: the group will re-read all of history. That's how you reprocess after fixing a bug (the Kappa idea, example 08)."); });
d3.select("#reset").on("click", () => { reset(); render(); });
document.getElementById("members").addEventListener("input", () => render());
document.getElementById("track").addEventListener("change", () => render());
document.getElementById("key").addEventListener("change", () => { reset(); produce(); });
reset(); produce(); produce();

// ---- Real distribution ----
const ING = PIPE.experiments.ingestion;
d3.select("#n-taps").text(fmtInt(d3.sum(ING.by_card)));
(function keyChart() {
  const W = 760, H = 190, M = { left: 120, right: 16, top: 14, bottom: 26 };
  const svg = d3.select("#key-chart").append("svg").attr("viewBox", [0, 0, W, H]);
  const rows = [{ label: "key = card_id", v: ING.by_card, c: "#2a78d6" }, { label: "key = tap_type", v: ING.by_tap_type, c: "#d03b3b" }];
  const x = d3.scaleBand().domain(d3.range(6)).range([M.left, W - M.right]).padding(0.15);
  const y = d3.scaleLinear().domain([0, d3.max(rows, (r) => d3.max(r.v))]).range([0, 52]);
  rows.forEach((r, i) => {
    const base = 70 + i * 80;
    svg.append("text").attr("x", 6).attr("y", base - 10).attr("font-size", 12).attr("font-weight", 650).text(r.label);
    svg.selectAll(null).data(r.v).join("rect").attr("x", (d, j) => x(j)).attr("width", x.bandwidth()).attr("y", (d) => base - y(d))
      .attr("height", (d) => Math.max(1, y(d))).attr("fill", r.c).attr("rx", 2);
    svg.selectAll(null).data(r.v).join("text").attr("x", (d, j) => x(j) + x.bandwidth() / 2).attr("y", base + 12).attr("text-anchor", "middle")
      .attr("font-size", 10).attr("fill", "#52514e").text((d, j) => `P${j}: ${d ? fmtInt(d) : "empty"}`);
  });
})();
