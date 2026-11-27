// 02 · MapReduce, step by step

flowDiagram("#flow", {
  width: 860, height: 230, detailTarget: "#flow-detail", label: "MapReduce data flow",
  blocks: [
    { id: "s1", x: 10, y: 20, w: 100, h: 46, title: "Split 1", sub: "HDFS block", kind: "store",
      detail: "The input file is cut into blocks (128 MB by default in HDFS). Each block is processed where it's stored: move the code, not the data." },
    { id: "s2", x: 10, y: 92, w: 100, h: 46, title: "Split 2", sub: "HDFS block", kind: "store", detail: "Another block, on another machine." },
    { id: "s3", x: 10, y: 164, w: 100, h: 46, title: "Split 3", sub: "HDFS block", kind: "store", detail: "Another block, on another machine." },
    { id: "m1", x: 170, y: 20, w: 110, h: 46, title: "Map", sub: "word → (word, 1)",
      detail: "A purely local step: every record becomes zero or more key–value pairs. Map tasks never talk to each other, so they scale out." },
    { id: "m2", x: 170, y: 92, w: 110, h: 46, title: "Map", sub: "word → (word, 1)", detail: "The same map function, on another split, in parallel." },
    { id: "m3", x: 170, y: 164, w: 110, h: 46, title: "Map", sub: "word → (word, 1)", detail: "The same map function, on another split, in parallel." },
    { id: "sh", x: 350, y: 60, w: 150, h: 110, title: "Shuffle and sort", sub: "hash(key) % R",
      detail: "Every pair is sent to reducer hash(key) % R, so all the values for a key meet in one place, sorted by key. This is network and disk traffic: the costly step." },
    { id: "r1", x: 570, y: 45, w: 120, h: 50, title: "Reduce 1", sub: "sum the 1s",
      detail: "Each reducer gets complete groups: (spark, [1, 1, 1]). It summarises each group independently." },
    { id: "r2", x: 570, y: 135, w: 120, h: 50, title: "Reduce 2", sub: "sum the 1s", detail: "Another reducer, with different keys." },
    { id: "out", x: 750, y: 90, w: 100, h: 50, title: "Output", sub: "part-00000…", kind: "alert",
      detail: "Each reducer writes its own output file to HDFS." }
  ],
  links: [
    { from: "s1", to: "m1" }, { from: "s2", to: "m2" }, { from: "s3", to: "m3" },
    { from: "m1", to: "sh" }, { from: "m2", to: "sh" }, { from: "m3", to: "sh" },
    { from: "sh", to: "r1" }, { from: "sh", to: "r2" }, { from: "r1", to: "out" }, { from: "r2", to: "out" }
  ]
});

// ---- Trace ----
const partition = (key, R) => hash32(key) % R;
const PAL = ["#2a78d6", "#eb6834", "#1baf7a"];

function trace() {
  const lines = document.getElementById("lines").value.split("\n").map((l) => l.trim()).filter(Boolean).slice(0, 5);
  const R = +document.getElementById("R").value, comb = document.getElementById("comb").checked;
  const mapped = lines.map((l) => l.toLowerCase().split(/\s+/).filter(Boolean).map((w) => [w, 1]));
  const sent = mapped.map((pairs) => {
    if (!comb) return pairs;
    const c = d3.rollups(pairs, (v) => d3.sum(v, (p) => p[1]), (p) => p[0]);
    return c.map(([k, v]) => [k, v]);
  });
  const reducers = d3.range(R).map((r) => {
    const mine = sent.flat().filter(([k]) => partition(k, R) === r);
    const groups = d3.groups(mine, (p) => p[0]).sort((a, b) => d3.ascending(a[0], b[0]))
      .map(([k, ps]) => [k, ps.map((p) => p[1])]);
    return { r, groups, records: mine.length };
  });

  const colX = [10, 200, 420, 640], W = 860;
  const rowH = 20, top = 30;
  const height = top + Math.max(lines.length * 3, d3.sum(reducers, (r) => r.groups.length + 2)) * rowH + 20;
  const el = d3.select("#trace"); el.selectAll("*").remove();
  const svg = el.append("svg").attr("viewBox", [0, 0, W, Math.max(height, 160)]);
  ["Input splits", comb ? "Map, then combine" : "Map output", "Shuffle: grouped by reducer", "Reduce output"].forEach((t, i) =>
    svg.append("text").attr("x", colX[i]).attr("y", 16).attr("font-size", 12).attr("font-weight", 650).attr("fill", "#52514e").text(t));

  const mono = (sel) => sel.attr("font-family", "ui-monospace, Menlo, monospace").attr("font-size", 12);
  let y = top;
  lines.forEach((line, i) => {
    mono(svg.append("text").attr("x", colX[0]).attr("y", y + 14)).text(`${i + 1}: ${line}`);
    mono(svg.append("text").attr("x", colX[1]).attr("y", y + 14))
      .selectAll("tspan").data(sent[i]).join("tspan").attr("fill", (d) => PAL[partition(d[0], R)]).text((d) => `(${d[0]},${d[1]}) `);
    y += rowH * 3;
  });
  y = top;
  reducers.forEach((red) => {
    svg.append("text").attr("x", colX[2]).attr("y", y + 14).attr("font-size", 12).attr("font-weight", 650).attr("fill", PAL[red.r]).text(`Reducer ${red.r + 1}`);
    svg.append("text").attr("x", colX[3]).attr("y", y + 14).attr("font-size", 12).attr("font-weight", 650).attr("fill", PAL[red.r]).text(`Reducer ${red.r + 1}`);
    y += rowH;
    red.groups.forEach(([k, vs]) => {
      mono(svg.append("text").attr("x", colX[2]).attr("y", y + 14)).text(`${k} [${vs.join(", ")}]`);
      mono(svg.append("text").attr("x", colX[3]).attr("y", y + 14)).attr("font-weight", 650).text(`(${k}, ${d3.sum(vs)})`);
      y += rowH;
    });
    if (!red.groups.length) { mono(svg.append("text").attr("x", colX[2]).attr("y", y + 14)).attr("fill", "#8a8984").text("(idle)"); y += rowH; }
    y += rowH * 0.5;
  });

  const mapOut = d3.sum(mapped, (m) => m.length), shuffled = d3.sum(sent, (s) => s.length);
  d3.select("#trace-stats").html(`
    <div class="stat"><div class="label">Map output pairs</div><div class="value">${mapOut}</div></div>
    <div class="stat"><div class="label">Pairs shuffled</div><div class="value">${shuffled}</div></div>
    <div class="stat"><div class="label">Distinct keys</div><div class="value">${d3.sum(reducers, (r) => r.groups.length)}</div></div>`);
}
["lines", "R", "comb"].forEach((id) => document.getElementById(id).addEventListener("input", trace));
document.getElementById("comb").addEventListener("change", trace);
trace();

// ---- Combiner on real data ----
const MR = PIPE.experiments.mapreduce;
(function combinerChart() {
  const a = MR.revenue.without_combiner, b = MR.revenue.with_combiner;
  const items = [
    { label: "Without a combiner", value: a.shuffled, colour: "#d03b3b", text: `${fmtInt(a.shuffled)} records` },
    { label: "With a combiner", value: b.shuffled, colour: "#2a78d6", text: `${fmtInt(b.shuffled)} records` }
  ];
  const W = 760, H = 110, M = { left: 150, right: 120, top: 8, bottom: 22 };
  const svg = d3.select("#comb-chart").append("svg").attr("viewBox", [0, 0, W, H]);
  const x = d3.scaleLinear().domain([0, a.shuffled]).range([M.left, W - M.right]);
  const y = d3.scaleBand().domain(items.map((d) => d.label)).range([M.top, H - M.bottom]).padding(0.3);
  svg.selectAll("rect").data(items).join("rect").attr("x", x(0)).attr("y", (d) => y(d.label)).attr("height", y.bandwidth())
    .attr("width", (d) => Math.max(2, x(d.value) - x(0))).attr("fill", (d) => d.colour).attr("rx", 3);
  svg.selectAll("text.l").data(items).join("text").attr("x", M.left - 8).attr("y", (d) => y(d.label) + y.bandwidth() / 2).attr("dy", "0.35em")
    .attr("text-anchor", "end").attr("font-size", 12).text((d) => d.label);
  svg.selectAll("text.v").data(items).join("text").attr("x", (d) => Math.max(x(d.value), x(0) + 2) + 6).attr("y", (d) => y(d.label) + y.bandwidth() / 2)
    .attr("dy", "0.35em").attr("font-size", 12).attr("font-weight", 650).text((d) => d.text);
  svg.append("text").attr("x", M.left).attr("y", H - 4).attr("font-size", 11).attr("fill", "#52514e")
    .text(`Records sent through the shuffle. Same answer either way: 12 routes, ${dollars(d3.sum(Object.values(MR.revenue.routes), (r) => r.revenue_cents))} of fares.`);
})();

// ---- Skew ----
(function skewChart() {
  const sk = MR.skew;
  const W = 760, H = 200, M = { left: 120, right: 20, top: 10, bottom: 30 };
  const svg = d3.select("#skew-chart").append("svg").attr("viewBox", [0, 0, W, H]);
  const rows = [{ label: "Plain key", loads: sk.plain_per_reducer, colour: "#d03b3b" }, { label: `Salted (${sk.salts} salts)`, loads: sk.salted_per_reducer, colour: "#2a78d6" }];
  const x = d3.scaleBand().domain(d3.range(6)).range([M.left, W - M.right]).padding(0.15);
  const y = d3.scaleLinear().domain([0, d3.max(rows, (r) => d3.max(r.loads))]).range([0, 60]);
  rows.forEach((r, i) => {
    const base = 80 + i * 85;
    svg.append("text").attr("x", 8).attr("y", base - 20).attr("font-size", 12).attr("font-weight", 650).text(r.label);
    svg.append("text").attr("x", 8).attr("y", base - 4).attr("font-size", 11).attr("fill", "#52514e").text(`skew ${r.label.startsWith("Plain") ? sk.plain_skew : sk.salted_skew}`);
    svg.selectAll(null).data(r.loads).join("rect").attr("x", (d, j) => x(j)).attr("width", x.bandwidth())
      .attr("y", (d) => base - y(d)).attr("height", (d) => Math.max(1, y(d))).attr("fill", r.colour).attr("rx", 2);
    svg.selectAll(null).data(r.loads).join("text").attr("x", (d, j) => x(j) + x.bandwidth() / 2).attr("y", base + 12)
      .attr("text-anchor", "middle").attr("font-size", 10).attr("fill", "#52514e").text((d, j) => `R${j + 1}: ${d ? fmtInt(d) : "idle"}`);
  });
  d3.select("#skew-note").html(`Plain: only ${sk.plain_per_reducer.filter((d) => d).length} of 6 reducers get any work (skew ${sk.plain_skew}: the busiest does
    ${sk.plain_skew}× the average). <b>Salting</b> appends a random suffix (<code>off#0</code> … <code>off#${sk.salts - 1}</code>) so the key is spread over many
    reducers (skew ${sk.salted_skew}); a second, tiny job strips the suffix and adds the ${sk.salted_keys} partial counts back up. Other fixes: a combiner, or a custom partitioner.`);
})();
