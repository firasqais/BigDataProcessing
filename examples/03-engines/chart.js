// 03 · Processing engines

flowDiagram("#flow-mr", {
  width: 860, height: 110, detailTarget: "#flow-detail", label: "MapReduce job chain",
  blocks: [
    { id: "in", x: 10, y: 30, w: 90, h: 50, title: "HDFS", sub: "input", kind: "store", detail: "The input is read from HDFS blocks." },
    { id: "j1", x: 150, y: 30, w: 120, h: 50, title: "Job 1", sub: "map → reduce", detail: "The first step: a full MapReduce job." },
    { id: "d1", x: 320, y: 30, w: 100, h: 50, title: "HDFS", sub: "written ×3", kind: "store",
      detail: "The whole intermediate result is written to HDFS and replicated three times, just so the next job can read it." },
    { id: "j2", x: 470, y: 30, w: 120, h: 50, title: "Job 2", sub: "map → reduce", detail: "The second step reads everything back from disk." },
    { id: "d2", x: 640, y: 30, w: 100, h: 50, title: "HDFS", sub: "written ×3", kind: "store", detail: "And writes it again." },
    { id: "more", x: 790, y: 30, w: 60, h: 50, title: "…", sub: "job N", detail: "An iterative algorithm repeats this 20 to 100 times." }
  ],
  links: [{ from: "in", to: "j1", speed: 0.5 }, { from: "j1", to: "d1", speed: 0.5 }, { from: "d1", to: "j2", speed: 0.5 },
          { from: "j2", to: "d2", speed: 0.5 }, { from: "d2", to: "more", speed: 0.5 }]
});

flowDiagram("#flow-spark", {
  width: 860, height: 180, detailTarget: "#flow-detail", label: "Spark DAG with cache",
  blocks: [
    { id: "in", x: 10, y: 50, w: 90, h: 50, title: "HDFS / S3", sub: "read once", kind: "store", detail: "Spark reads the input once." },
    { id: "parse", x: 150, y: 50, w: 120, h: 50, title: "Parse, filter", sub: "narrow steps",
      detail: "Steps that don't need a shuffle are pipelined together in one stage, record by record, with nothing written in between." },
    { id: "cache", x: 330, y: 40, w: 150, h: 70, title: "Cached in memory", sub: "df.cache()", kind: "store",
      detail: "The parsed data stays in executor RAM. Every later step and iteration reads it from memory." },
    { id: "iter", x: 560, y: 105, w: 130, h: 46, title: "Iteration", sub: "compute", detail: "Each iteration reads the cached data: no disk, no parsing." },
    { id: "out", x: 750, y: 50, w: 100, h: 50, title: "Result", sub: "written once", kind: "alert", detail: "Only the final answer is written out." }
  ],
  links: [{ from: "in", to: "parse" }, { from: "parse", to: "cache" }, { from: "cache", to: "iter", speed: 1.6 },
          { from: "iter", to: "cache", via: [[625, 172], [405, 172]], speed: 1.6 }, { from: "cache", to: "out" }]
});

flowDiagram("#flow-flink", {
  width: 860, height: 110, detailTarget: "#flow-detail", label: "Flink streaming job",
  blocks: [
    { id: "k", x: 10, y: 30, w: 100, h: 50, title: "Kafka", sub: "events", kind: "store", detail: "Events stream in continuously." },
    { id: "op1", x: 170, y: 30, w: 140, h: 50, title: "Parse, enrich", sub: "per event", detail: "Each event flows through the operators as soon as it arrives." },
    { id: "op2", x: 370, y: 30, w: 150, h: 50, title: "Keyed state", sub: "counts, windows", kind: "store",
      detail: "Per-key state (e.g. failed taps per card in the last minute) lives in memory and is checkpointed regularly for recovery." },
    { id: "op3", x: 580, y: 30, w: 120, h: 50, title: "Rule", sub: "decide", detail: "A decision per event: block, alert, pass." },
    { id: "out", x: 760, y: 30, w: 90, h: 50, title: "Action", sub: "ms later", kind: "alert", detail: "The result is out in milliseconds." }
  ],
  links: [{ from: "k", to: "op1", speed: 2 }, { from: "op1", to: "op2", speed: 2 }, { from: "op2", to: "op3", speed: 2 }, { from: "op3", to: "out", speed: 2 }]
});

// ---- Measured iterations ----
const E = PIPE.experiments.engines;
d3.select("#n-points").text(fmtInt(E.points));
d3.select("#n-iter").text(E.iterations);
d3.select("#eng-stats").html(`
  <div class="stat"><div class="label">MapReduce style</div><div class="value">${E.mapreduce_total} s</div></div>
  <div class="stat"><div class="label">Spark style</div><div class="value">${E.spark_total} s</div></div>
  <div class="stat"><div class="label">Speed-up</div><div class="value">${E.speedup}×</div></div>`);

(function chart() {
  const W = 760, H = 240, M = { left: 56, right: 120, top: 14, bottom: 32 };
  const svg = d3.select("#eng-chart").append("svg").attr("viewBox", [0, 0, W, H]);
  const cum = (xs) => xs.reduce((acc, v) => [...acc, (acc.at(-1) || 0) + v], []);
  const series = [{ name: "MapReduce style", vals: cum(E.mapreduce_seconds), colour: "#d03b3b" },
                  { name: "Spark style", vals: cum(E.spark_seconds), colour: "#2a78d6" }];
  const x = d3.scaleLinear().domain([0, E.iterations]).range([M.left, W - M.right]);
  const y = d3.scaleLinear().domain([0, d3.max(series, (s) => d3.max(s.vals)) * 1.1]).range([H - M.bottom, M.top]);
  svg.append("g").attr("class", "gridline").attr("transform", `translate(${M.left},0)`).call(d3.axisLeft(y).ticks(5).tickSize(-(W - M.left - M.right)).tickFormat(""));
  svg.append("g").attr("class", "axis").attr("transform", `translate(${M.left},0)`).call(d3.axisLeft(y).ticks(5).tickFormat((d) => `${d}s`));
  svg.append("g").attr("class", "axis").attr("transform", `translate(0,${H - M.bottom})`).call(d3.axisBottom(x).ticks(E.iterations));
  svg.append("text").attr("x", W - M.right).attr("y", H - 4).attr("text-anchor", "end").attr("font-size", 11).attr("fill", "#52514e").text("iterations");
  series.forEach((s) => {
    const pts = [[x(0), y(0)], ...s.vals.map((v, i) => [x(i + 1), y(v)])];
    svg.append("path").attr("d", d3.line()(pts)).attr("fill", "none").attr("stroke", s.colour).attr("stroke-width", 2.5);
    svg.append("text").attr("x", x(E.iterations) + 6).attr("y", y(s.vals.at(-1))).attr("dy", "0.35em").attr("font-size", 12).attr("fill", s.colour).text(s.name);
  });
  svg.append("text").attr("x", M.left + 4).attr("y", M.top + 4).attr("font-size", 11).attr("fill", "#52514e").text("cumulative time");
})();
