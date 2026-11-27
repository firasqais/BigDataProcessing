// 09 · Governance and privacy

// ---- Role views (rules mirror governance.POLICY) ----
const POLICY = {
  data_engineer: { card_id: "tokenise", email: "hash", postcode: "raw", last_tap: "raw" },
  analyst: { card_id: "tokenise", email: "drop", postcode: "generalise", last_tap: "hour" },
  public_dashboard: { card_id: "drop", email: "drop", postcode: "generalise", last_tap: "hour" }
};
const NOTES = {
  owner: "The raw customer table, as the card system holds it. Only the system itself and a few named administrators should see this.",
  data_engineer: "Engineers build pipelines, so they need joinable keys and exact times, but not identities: card_id is tokenised, email hashed.",
  analyst: "Analysts study travel patterns. Tokens still let them follow one card through the week; email is gone; postcode and time are coarsened.",
  public_dashboard: "Only aggregates should reach a public dashboard. With the card dropped, rows can be counted, not followed."
};
const TIMES = ["2026-03-06 08:14:09", "2026-03-06 17:42:51", "2026-03-05 07:58:30", "2026-03-06 12:03:17", "2026-03-04 22:19:44", "2026-03-06 09:01:02"];
const ROWS = PIPE.customers_sample.map((r, i) => ({ ...r, last_tap: TIMES[i % TIMES.length] }));
const hex = (s, seed) => hash32(s, seed).toString(16).padStart(8, "0") + hash32(s, seed + 1).toString(16).padStart(8, "0");
const RULES = {
  raw: (v) => v, tokenise: (v) => "tok_" + hex(String(v), 11), hash: (v) => hex(String(v).toLowerCase(), 29).slice(0, 16),
  generalise: (v) => String(v).slice(0, 2) + "xx", hour: (v) => v.slice(0, 13) + ":00"
};
let role = "owner";
const ROLES = ["owner", "data_engineer", "analyst", "public_dashboard"];
d3.select("#roles").selectAll("button").data(ROLES).join("button").text((d) => d.replace("_", " "))
  .on("click", (e, d) => { role = d; drawView(); });
function drawView() {
  d3.selectAll("#roles button").classed("active", (d) => d === role);
  const policy = POLICY[role] || {};
  const cols = ["card_id", "email", "postcode", "concession", "last_tap"].filter((c) => policy[c] !== "drop");
  d3.select("#view").html(`<thead><tr>${cols.map((c) => `<th>${c}${policy[c] && policy[c] !== "raw" ? ` <span class="pill warn">${policy[c]}</span>` : ""}</th>`).join("")}</tr></thead><tbody>` +
    ROWS.map((r) => `<tr>${cols.map((c) => {
      const rule = policy[c] || "raw";
      return `<td class="mono ${rule !== "raw" ? "changed" : ""}">${esc(RULES[rule](r[c]))}</td>`;
    }).join("")}</tr>`).join("") + "</tbody>");
  d3.select("#role-note").html(NOTES[role]);
}
drawView();

// ---- Lineage ----
const L = PIPE.lineage;
const nodes = ["raw/taps", ...Object.keys(L)];
const down = (t) => Object.keys(L).filter((k) => L[k].inputs.includes(t));
function closure(t, f) { const out = new Set(); const go = (x) => f(x).forEach((y) => { if (!out.has(y)) { out.add(y); go(y); } }); go(t); return [...out]; }
const up = (t) => (L[t] ? L[t].inputs : []);
function detail(t) {
  const info = L[t];
  const d = closure(t, down), u = closure(t, up);
  return `${info ? `${fmtInt(info.rows)} rows in ${info.writes} partition write${info.writes > 1 ? "s" : ""} by the <code>${info.steps.join(", ")}</code> step.` : "The files the buses uploaded."}
    <br>Built from: ${u.length ? u.map((x) => `<code>${x}</code>`).join(" ← ") : "nothing upstream (a source)"}.
    <br>If this is wrong, rebuild: ${d.length ? d.map((x) => `<code>${x}</code>`).join(", ") : "nothing downstream"}.`;
}
const POS = {
  "raw/taps": [10, 95], "bronze/taps": [190, 95], "dlq/taps": [390, 10], "silver/taps": [390, 95], "quarantine/taps": [390, 180],
  "gold/daily_revenue": [620, 50], "gold/hourly_boardings": [620, 140]
};
flowDiagram("#lineage", {
  width: 860, height: 236, detailTarget: "#lineage-detail", label: "Lineage graph of the pipeline run",
  blocks: nodes.map((t) => ({ id: t, x: POS[t][0], y: POS[t][1], w: t.startsWith("gold") ? 220 : 150, h: 46, title: t,
    sub: L[t] ? `${fmtInt(L[t].rows)} rows` : "source", kind: t.startsWith("dlq") || t.startsWith("quar") ? "alert" : "store", detail: detail(t) })),
  links: Object.entries(L).flatMap(([t, v]) => v.inputs.map((i) => ({ from: i, to: t, drop: t.startsWith("dlq") || t.startsWith("quar"), dots: 1 })))
});

// ---- Retention ----
const RET = [
  ["bronze/taps", "Raw taps with card_id", 90, "Long enough to reprocess a quarter's bugs and late data"],
  ["dlq/taps, quarantine/taps", "Failed records", 30, "Long enough to investigate and replay"],
  ["silver/taps", "Clean taps, card_id tokenised", 730, "Two years of travel patterns for planning"],
  ["gold/*", "Aggregates, no personal information", 2555, "Seven years for financial reporting"],
  ["customers", "Name, email, postcode", null, "While the card account is open, then 12 months"]
];
function drawRet() {
  const age = +document.getElementById("age").value;
  d3.select("#age-out").text(age < 365 ? `${age} days` : `${(age / 365).toFixed(1)} years`);
  d3.select("#retention").html(`<thead><tr><th>Table</th><th>Holds</th><th class="num">Keep for</th><th>Why</th><th>A tap this old</th></tr></thead><tbody>` +
    RET.map(([t, h, d, w]) => {
      const expired = d !== null && age > d;
      return `<tr class="${expired ? "expired" : ""}"><td><code>${t}</code></td><td>${h}</td><td class="num">${d === null ? "account + 12 mo" : d >= 365 ? (d / 365).toFixed(0) + " years" : d + " days"}</td><td>${w}</td>
        <td>${d === null ? "n/a" : expired ? '<span class="pill fail">deleted</span>' : '<span class="pill pass">kept</span>'}</td></tr>`;
    }).join("") + "</tbody>");
}
document.getElementById("age").addEventListener("input", drawRet);
drawRet();
