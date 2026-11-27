// 07 · Data quality

const DIMS = [
  ["Completeness", "Is everything there?", "434 taps have no card_id."],
  ["Uniqueness", "Is anything there twice?", "Readers resend a tap when they miss the acknowledgement."],
  ["Validity", "Does each value follow the rules?", "Stop S99-99 doesn't exist; fares can't be negative."],
  ["Consistency", "Do related values agree?", "A tap-off should be on the same route as its tap-on."],
  ["Timeliness", "Did it arrive soon enough to use?", "BUS-024's Wednesday taps arrived the next morning."],
  ["Accuracy", "Does it match the real world?", "BUS-017 charges 50c more than the fare table on tap-off."]
];
d3.select("#dims").selectAll("div").data(DIMS).join("div").attr("class", "dim")
  .html(([d, q, e]) => `<h3>${d}</h3><p class="q">${q}</p><p>${e}</p>`);

// ---- Scorecard ----
const Q = PIPE.quality;
d3.select("#n").text(fmtInt(Q[0].total));
function score() {
  const thr = +document.getElementById("thr").value;
  d3.select("#thr-out").text(thr.toFixed(1) + "%");
  const max = d3.max(Q, (d) => d.failed_pct);
  d3.select("#score").html(`<thead><tr><th>Dimension</th><th>Check</th><th class="num">Failed rows</th><th class="num">%</th><th></th><th>Status</th><th>Example</th></tr></thead><tbody>` +
    Q.map((d) => `<tr><td>${d.dimension}</td><td>${esc(d.check)}</td><td class="num">${fmtInt(d.failed)}</td><td class="num">${d.failed_pct.toFixed(2)}</td>
      <td class="barcell"><span style="width:${(d.failed_pct / max) * 150}px"></span></td>
      <td>${d.failed_pct > thr ? '<span class="pill fail">✕ alert</span>' : '<span class="pill pass">✓ ok</span>'}</td><td><code>${esc(d.example)}</code></td></tr>`).join("") + "</tbody>");
}
document.getElementById("thr").addEventListener("input", score);
score();

// ---- Sensor lab (the dataset from the tutorial) ----
const RAW = [
  [1, "S1", 21.5, "09:00"], [2, "S2", 22.0, "09:05"], [3, "S1", null, "09:10"], [4, null, 23.1, "09:15"], [5, "S3", 150.0, "09:20"],
  [5, "S3", 150.0, "09:20"], [7, "S2", 21.8, "09:30"], [8, "S1", -80.0, "09:35"], [9, "S3", 22.4, "09:40"], [10, "S2", null, "09:45"]
].map(([reading_id, sensor_id, temperature_c, time], i) => ({ i, reading_id, sensor_id, temperature_c, time }));
const invalid = (t) => t !== null && (t < -40 || t > 60);

function lab() {
  const dup = document.getElementById("c-dup").checked, inv = document.getElementById("c-inv").checked;
  const nan = document.getElementById("c-nan").value, fill = document.getElementById("c-fill").checked;
  const seen = new Set();
  const rows = RAW.map((r) => {
    let gone = false, why = "";
    const isDup = seen.has(r.reading_id); seen.add(r.reading_id);
    if (dup && isDup) { gone = true; why = "duplicate"; }
    else if (inv && invalid(r.temperature_c)) { gone = true; why = "invalid"; }
    else if (inv && nan === "drop" && r.temperature_c === null) { gone = true; why = "missing temp"; }
    return { ...r, isDup, gone, why, sensor_shown: r.sensor_id ?? (fill ? "UNKNOWN" : null) };
  });
  d3.select("#sensor").html(`<thead><tr><th>reading_id</th><th>sensor_id</th><th class="num">temperature_c</th><th>time</th><th></th></tr></thead><tbody>` +
    rows.map((r) => `<tr class="${r.gone ? "gone" : ""}">
      <td class="${r.isDup ? "dup" : ""}">${r.reading_id}</td>
      <td class="${r.sensor_shown === null ? "bad" : ""}">${r.sensor_shown ?? "None"}</td>
      <td class="num ${r.temperature_c === null || invalid(r.temperature_c) ? "bad" : ""}">${r.temperature_c === null ? "NaN" : r.temperature_c.toFixed(1)}</td>
      <td>${r.time}</td><td style="font-size:11px;color:#8a1f1f">${r.why}</td></tr>`).join("") + "</tbody>");

  const kept = rows.filter((r) => !r.gone);
  const pct = (f) => Math.round(100 * kept.filter(f).length / kept.length);
  const seen2 = new Set(); let dups = 0;
  kept.forEach((r) => { if (seen2.has(r.reading_id)) dups++; seen2.add(r.reading_id); });
  d3.select("#lab-stats").html([
    ["Rows", kept.length], ["sensor_id complete", pct((r) => r.sensor_shown !== null) + "%"], ["temperature complete", pct((r) => r.temperature_c !== null) + "%"],
    ["Duplicates", dups], ["Invalid temps", kept.filter((r) => invalid(r.temperature_c)).length]
  ].map(([l, v]) => `<div class="stat"><div class="label">${l}</div><div class="value">${v}</div></div>`).join(""));

  const code = ['clean = df.copy()'];
  if (dup) code.push('clean = clean.drop_duplicates(subset="reading_id")');
  if (inv) code.push(nan === "keep"
    ? 'bad = (clean["temperature_c"] < -40) | (clean["temperature_c"] > 60)\nclean = clean[~bad]          # NaN < -40 is False, so NaN rows stay'
    : 'clean = clean[clean["temperature_c"].between(-40, 60)]   # NaN is not between, so it goes');
  if (fill) code.push('clean["sensor_id"] = clean["sensor_id"].fillna("UNKNOWN")');
  code.push(`len(clean)   # ${kept.length}`);
  d3.select("#lab-code").text(code.join("\n"));

  d3.select("#lab-note").html(!dup && !inv && !fill
    ? "Before cleaning: sensor_id is 90% complete, temperature_c 80%, there is 1 duplicate reading_id and 3 rows outside −40 to 60 °C (counting the duplicate twice). Notice reading 6 is missing altogether, which no per-row check can see."
    : inv && nan === "drop"
      ? "Using <code>between()</code> also drops the missing temperatures, because NaN isn't between anything. Two reasonable lines of code, two different answers (7 or 5 rows): write down which you meant."
      : fill ? "Filling sensor_id with \"UNKNOWN\" makes completeness 100%, but no information was added: the check now passes while the data is no better. Prefer a flag column and report the original rate."
      : "Each step changes the scorecard. Order matters too: drop duplicates first, or the duplicate's invalid temperature is counted twice.");
}
["c-dup", "c-inv", "c-nan", "c-fill"].forEach((id) => document.getElementById(id).addEventListener("change", lab));
lab();
