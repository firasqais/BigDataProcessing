// 06 · Reliable pipelines

const S = PIPE.silver, ING = PIPE.ingest;

flowDiagram("#flow", {
  width: 880, height: 250, detailTarget: "#flow-detail", label: "Medallion lake: raw to bronze to silver to gold",
  blocks: [
    { id: "raw", x: 6, y: 90, w: 104, h: 50, title: "Bus uploads", sub: "JSON lines", detail: `${fmtInt(ING.records)} lines in ${ING.bronze_partitions.length} daily arrival folders.` },
    { id: "bronze", x: 160, y: 90, w: 120, h: 50, title: "Bronze", sub: "raw, by arrival date", kind: "store",
      detail: "Exactly what arrived, never edited, partitioned by the date it arrived. Everything downstream can be rebuilt from here." },
    { id: "job", x: 340, y: 90, w: 130, h: 50, title: "Silver job", sub: "parse · validate · dedupe",
      detail: "Parses each line, maps known schema changes, checks six rules, removes duplicate tap_ids, and partitions by event date." },
    { id: "dlq", x: 330, y: 8, w: 150, h: 46, title: "Dead-letter queue", sub: `${S.dlq} unparseable lines`, kind: "alert",
      detail: "Lines that aren't valid JSON are kept here, untouched, so someone can see why and replay them." },
    { id: "quar", x: 330, y: 186, w: 150, h: 46, title: "Quarantine", sub: `${fmtInt(S.quarantined)} invalid rows`, kind: "alert",
      detail: "Parsed but breaks a rule. Stored with the reason, so the data owner can fix the source." },
    { id: "silver", x: 530, y: 90, w: 130, h: 50, title: "Silver", sub: "clean, by event date", kind: "store",
      detail: `${fmtInt(S.written)} clean, unique taps in one consistent schema. ${fmtInt(S.duplicates_removed)} duplicates were removed on the way.` },
    { id: "gold", x: 710, y: 40, w: 160, h: 50, title: "Gold", sub: "revenue, boardings", kind: "store",
      detail: "Small, aggregated tables that answer business questions. Rebuilt from silver whenever silver changes." },
    { id: "dash", x: 710, y: 150, w: 160, h: 50, title: "Dashboards, ML", sub: "consumers", detail: "Read gold (and sometimes silver). Never read bronze directly." }
  ],
  links: [{ from: "raw", to: "bronze" }, { from: "bronze", to: "job" }, { from: "job", to: "dlq", drop: true, dots: 1 },
          { from: "job", to: "quar", drop: true, dots: 1 }, { from: "job", to: "silver" }, { from: "silver", to: "gold" }, { from: "gold", to: "dash" }]
});

d3.select("#funnel").html([
  ["Lines arrived", ING.records], ["Unparseable → DLQ", S.dlq], ["Invalid → quarantine", S.quarantined],
  ["Duplicates removed", S.duplicates_removed], ["Clean taps in silver", S.written]
].map(([l, v]) => `<div class="stat"><div class="label">${l}</div><div class="value">${fmtInt(v)}</div></div>`).join(""));

// ---- Follow a record ----
const E = PIPE.examples;
const RECS = [
  { k: "Normal", json: E.normal, fate: `<span class="pill pass">silver</span> Parses, passes every rule, written to <code>silver/taps/event_date=2026-03-02</code>.` },
  { k: "Duplicate", json: E.duplicate.join("\n"), fate: `<span class="pill warn">deduplicated</span> The reader didn't get an acknowledgement and resent the tap 38 seconds later: same tap_id, different arrival_time. Silver keeps one copy. Without this step the tap would be charged twice.` },
  { k: "Schema drift", json: E.drift, fate: `<span class="pill warn">mapped</span> New firmware: <code>fare</code> in dollars as text and an extra <code>payment_type</code>. The job converts "4.40" to 440 fare_cents and keeps payment_type as a new nullable column.` },
  { k: "Malformed", json: E.malformed, fate: `<span class="pill fail">DLQ</span> ${esc(E.malformed_error)}: the upload was cut off. Kept as-is in the dead-letter queue.` },
  ...Object.entries(E.quarantine).map(([reason, rec]) => ({
    k: reason[0].toUpperCase() + reason.slice(1), json: JSON.stringify(rec),
    fate: `<span class="pill fail">quarantine</span> Reason recorded: <b>${reason}</b>. ${{
      "missing card_id": "No card means no one to charge and no trip to pair.",
      "unknown stop_id": "S99-99 isn't in the stops reference table (a test reader left in service, perhaps).",
      "event_time after arrival_time": "BUS-051's clock says 2036. A tap can't happen after it arrived.",
      "negative fare": "A fare can't be negative; refunds belong in a different feed."
    }[reason] || ""}`
  }))
];
d3.select("#rec-buttons").selectAll("button").data(RECS).join("button").text((d) => d.k).on("click", (e, d) => showRec(d));
function showRec(d) {
  d3.selectAll("#rec-buttons button").classed("active", (x) => x === d);
  d3.select("#rec-json").html(d.json.split("\n").map((l) => jsonLine(l, ["tap_id", "fare", "payment_type", "card_id", "stop_id", "event_time", "fare_cents"].filter((f) => d.k !== "Normal" && l.includes(`"${f}"`) && highlightFor(d.k).includes(f)))).join("\n"));
  d3.select("#rec-fate").html(d.fate);
}
function highlightFor(k) {
  return { Duplicate: ["tap_id"], "Schema drift": ["fare", "payment_type"], "Missing card_id": ["card_id"], "Unknown stop_id": ["stop_id"],
           "Event_time after arrival_time": ["event_time"], "Negative fare": ["fare_cents"] }[k] || [];
}
showRec(RECS[0]);

// ---- Crash drill ----
const DAYS = Object.keys(PIPE.drills.overwrite);
const CORRECT = PIPE.drills.overwrite;
let step = 0;
function drillValues(mode) {
  if (step === 0) return DAYS.map(() => 0);
  if (step === 1) return DAYS.map((d, i) => (i < 3 ? CORRECT[d] : 0));
  return DAYS.map((d) => PIPE.drills[mode][d]);
}
const W = 860, H = 260, M = { left: 64, right: 16, top: 16, bottom: 30 };
const dsvg = d3.select("#drill-chart").append("svg").attr("viewBox", [0, 0, W, H]);
const dx = d3.scaleBand().domain(DAYS).range([M.left, W - M.right]).padding(0.3);
const dy = d3.scaleLinear().domain([0, d3.max(Object.values(PIPE.drills.append))]).nice().range([H - M.bottom, M.top]);
dsvg.append("g").attr("class", "axis gridline").attr("transform", `translate(${M.left},0)`)
  .call(d3.axisLeft(dy).ticks(5).tickSize(-(W - M.left - M.right)).tickFormat((v) => dollars(v)));
dsvg.append("g").attr("class", "axis").attr("transform", `translate(0,${H - M.bottom})`)
  .call(d3.axisBottom(dx).tickFormat((d) => d3.timeFormat("%a %d")(new Date(d + "T00:00"))));
const bars = dsvg.append("g"), ticks = dsvg.append("g"), labels = dsvg.append("g");
ticks.selectAll("line").data(DAYS).join("line").attr("x1", (d) => dx(d) - 4).attr("x2", (d) => dx(d) + dx.bandwidth() + 4)
  .attr("y1", (d) => dy(CORRECT[d])).attr("y2", (d) => dy(CORRECT[d])).attr("stroke", "#1f1f1e").attr("stroke-width", 2).attr("stroke-dasharray", "4 3");
dsvg.append("text").attr("x", W - M.right).attr("y", M.top + 4).attr("text-anchor", "end").attr("font-size", 11).attr("fill", "#52514e")
  .text("dashed line = correct daily revenue");

function drawDrill() {
  const mode = document.getElementById("mode").value, vals = drillValues(mode);
  const wrong = (d, i) => vals[i] !== CORRECT[d] && step === 2;
  bars.selectAll("rect").data(DAYS).join("rect").attr("x", (d) => dx(d)).attr("width", dx.bandwidth()).attr("rx", 3)
    .transition().duration(500).attr("y", (d, i) => dy(vals[i])).attr("height", (d, i) => dy(0) - dy(vals[i]))
    .attr("fill", (d, i) => (wrong(d, i) ? "#d03b3b" : "#2a78d6"));
  labels.selectAll("text").data(DAYS).join("text").attr("x", (d) => dx(d) + dx.bandwidth() / 2).attr("text-anchor", "middle")
    .attr("font-size", 11).attr("fill", "#1f1f1e").transition().duration(500).attr("y", (d, i) => dy(vals[i]) - 5)
    .text((d, i) => (vals[i] ? dollars(vals[i]) : ""));
  d3.selectAll("[data-step]").classed("active", function () { return +this.dataset.step === step; });
  const doubled = DAYS.filter((d, i) => wrong(d, i)).length;
  d3.select("#drill-msg").html(step === 0 ? `<p class="note">Press <b>Run</b>.</p>`
    : step === 1 ? `<div class="warn">Crashed after writing Mon, Tue and Wed. The rest of the week is missing. Press <b>Retry</b>.</div>`
    : mode === "append" ? `<div class="warn">Append: the retry wrote Mon–Wed a second time. ${doubled} days now show double revenue
        (${dollars(d3.sum(DAYS, (d) => PIPE.drills.append[d] - CORRECT[d]))} that never happened), and nothing failed to warn anyone.</div>`
    : `<div class="ok">Overwrite: each partition is replaced as a whole, so the retry simply rewrote Mon–Wed and finished the week. Every day is
        correct. Running it a third time changed nothing (checked: ${PIPE.drills.rerun_identical ? "identical" : "different"}). That's idempotency.</div>`);
}
d3.selectAll("[data-step]").on("click", function () { step = +this.dataset.step; drawDrill(); });
document.getElementById("mode").addEventListener("change", () => { step = 0; drawDrill(); });
drawDrill();

// ---- Late data ----
(function late() {
  const D = PIPE.daily_counts.filter((d) => d.day !== "2026-03-09").map((d) => ({ ...d, diff: d.arrival - d.event }));
  const W = 860, H = 220, M = { left: 56, right: 16, top: 30, bottom: 26 };
  const svg = d3.select("#late-chart").append("svg").attr("viewBox", [0, 0, W, H]);
  svg.append("text").attr("x", 4).attr("y", 16).attr("font-size", 13).attr("font-weight", 650)
    .text("Taps counted by arrival date minus taps counted by event date");
  const x = d3.scaleBand().domain(D.map((d) => d.day)).range([M.left, W - M.right]).padding(0.35);
  const lim = d3.max(D, (d) => Math.abs(d.diff));
  const y = d3.scaleLinear().domain([-lim, lim]).nice().range([H - M.bottom, M.top]);
  svg.append("g").attr("class", "axis gridline").attr("transform", `translate(${M.left},0)`).call(d3.axisLeft(y).ticks(5).tickSize(-(W - M.left - M.right)));
  svg.selectAll(null).data(D).join("rect").attr("x", (d) => x(d.day)).attr("width", x.bandwidth()).attr("rx", 3)
    .attr("y", (d) => y(Math.max(0, d.diff))).attr("height", (d) => Math.max(1, Math.abs(y(d.diff) - y(0))))
    .attr("fill", (d) => (d.diff < 0 ? "#d03b3b" : "#2a78d6")).append("title")
    .text((d) => `${d.day}: ${fmtInt(d.event)} taps happened, ${fmtInt(d.arrival)} arrived`);
  svg.selectAll(null).data(D).join("text").attr("x", (d) => x(d.day) + x.bandwidth() / 2).attr("text-anchor", "middle").attr("font-size", 11)
    .attr("y", (d) => (d.diff < 0 ? y(d.diff) + 13 : y(d.diff) - 5)).text((d) => (Math.abs(d.diff) > 20 ? d3.format("+,")(d.diff) : ""));
  svg.selectAll(null).data(D).join("text").attr("x", (d) => x(d.day) + x.bandwidth() / 2).attr("y", H - 6).attr("text-anchor", "middle")
    .attr("font-size", 11).attr("fill", "#52514e").text((d) => d3.timeFormat("%a %d")(new Date(d.day + "T00:00")));
  svg.append("line").attr("x1", M.left).attr("x2", W - M.right).attr("y1", y(0)).attr("y2", y(0)).attr("stroke", "#52514e");
  const wed = D.find((d) => d.day === "2026-03-04");
  d3.select("#late-gap").text(fmtInt(-wed.diff));
})();

// ---- Drift ----
d3.selectAll("[data-drift]").on("click", function () {
  d3.selectAll("[data-drift]").classed("active", false); d3.select(this).classed("active", true); showDrift(this.dataset.drift);
});
function showDrift(m) {
  d3.select("#drift-msg").html(m === "strict"
    ? `<div class="warn"><b>Job ${esc(PIPE.drills.strict_schema)}.</b> Nothing was written. Friday's numbers are late, but nobody sees a dashboard where a third of fares are missing or 100 times too small.</div>`
    : `<div class="ok">An engineer read the firmware notes and added one explicit mapping: <code>fare</code> (dollars, text) → <code>fare_cents</code> (integer) and a new nullable
      <code>payment_type</code> column. ${fmtInt(S.drift_records)} records were mapped and the job completed. Any <i>other</i> unknown field still stops it.</div>`);
}
showDrift("strict");
