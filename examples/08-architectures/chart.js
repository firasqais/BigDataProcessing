// 08 · Architectures

const ETL = {
  etl: {
    note: "<b>ETL</b> (extract, transform, load): data is cleaned and reshaped on a separate server <i>before</i> it reaches the warehouse. Only the transformed result is kept, so a new question that needs a dropped field means going back to the source. Common when warehouse storage and compute were expensive.",
    blocks: [
      { id: "src", x: 10, y: 20, w: 120, h: 50, title: "Sources", sub: "apps, readers, CRM", detail: "Operational systems: the transport card readers, the customer database, the fare table." },
      { id: "t", x: 220, y: 20, w: 170, h: 50, title: "Transform", sub: "ETL server or tool", kind: "alert", detail: "Cleaning, joining and aggregating happen here, outside the warehouse. Raw data is usually discarded afterwards." },
      { id: "wh", x: 480, y: 20, w: 150, h: 50, title: "Warehouse", sub: "modelled tables only", kind: "store", detail: "Holds the curated, schema-on-write tables." },
      { id: "bi", x: 720, y: 20, w: 120, h: 50, title: "Reports", sub: "BI", detail: "Dashboards read the warehouse." }
    ],
    links: [{ from: "src", to: "t" }, { from: "t", to: "wh" }, { from: "wh", to: "bi" }]
  },
  elt: {
    note: "<b>ELT</b> (extract, load, transform): raw data is loaded first, then transformed <i>inside</i> the lake or warehouse with SQL or Spark (often managed with dbt). Because the raw copy is kept, transformations can be changed and rerun. This is the medallion pattern from example 06, and the usual choice now that storage is cheap and engines scale.",
    blocks: [
      { id: "src", x: 10, y: 20, w: 120, h: 50, title: "Sources", sub: "apps, readers, CRM", detail: "The same sources." },
      { id: "raw", x: 210, y: 20, w: 150, h: 50, title: "Raw (bronze)", sub: "loaded as-is", kind: "store", detail: "Everything lands untouched. Cheap object storage." },
      { id: "t", x: 430, y: 20, w: 170, h: 50, title: "Transform in place", sub: "SQL, Spark, dbt", detail: "Silver and gold are built from raw inside the platform and can be rebuilt at any time." },
      { id: "bi", x: 690, y: 20, w: 150, h: 50, title: "Gold → reports", sub: "BI, ML", kind: "store", detail: "Curated tables for dashboards and models." }
    ],
    links: [{ from: "src", to: "raw" }, { from: "raw", to: "t" }, { from: "t", to: "bi" }, { from: "raw", to: "t", via: [[285, 100], [515, 100]], label: "re-read raw to rebuild any time", labelDy: 14 }]
  }
};
function showEtl(k) {
  d3.selectAll("[data-etl]").classed("active", function () { return this.dataset.etl === k; });
  d3.select("#detail-etl").html("Click a block to see what it does.");
  flowDiagram("#flow-etl", { width: 860, height: 125, detailTarget: "#detail-etl", label: k.toUpperCase(), blocks: ETL[k].blocks, links: ETL[k].links });
  d3.select("#etl-note").html(ETL[k].note);
}
d3.selectAll("[data-etl]").on("click", function () { showEtl(this.dataset.etl); });
showEtl("etl");

flowDiagram("#flow-lambda", {
  width: 860, height: 230, detailTarget: "#detail-lambda", label: "Lambda architecture",
  blocks: [
    { id: "src", x: 6, y: 90, w: 100, h: 50, title: "Taps", sub: "events", detail: "Every event goes to both layers." },
    { id: "k", x: 150, y: 90, w: 100, h: 50, title: "Kafka", sub: "log", kind: "store", detail: "Feeds the speed layer directly and is archived to the master dataset." },
    { id: "master", x: 300, y: 14, w: 150, h: 50, title: "Master dataset", sub: "immutable, all history", kind: "store", detail: "Append-only raw history in HDFS or object storage. The source of truth." },
    { id: "batch", x: 500, y: 14, w: 140, h: 50, title: "Batch layer", sub: "Spark, nightly", detail: "Recomputes complete, correct views from all history. Hours of latency." },
    { id: "speed", x: 300, y: 166, w: 150, h: 50, title: "Speed layer", sub: "Flink, per event", detail: "Incremental, real-time views covering only data the last batch run hasn't seen. Approximate, and thrown away when the batch catches up." },
    { id: "rt", x: 500, y: 166, w: 140, h: 50, title: "Real-time views", sub: "last few hours", kind: "store", detail: "Small and fast to update." },
    { id: "serve", x: 690, y: 90, w: 160, h: 50, title: "Serving layer", sub: "merge batch + real-time", detail: "Queries combine the batch view (up to last night) with the real-time view (since then)." }
  ],
  links: [{ from: "src", to: "k" }, { from: "k", to: "master" }, { from: "master", to: "batch" }, { from: "batch", to: "serve" },
          { from: "k", to: "speed" }, { from: "speed", to: "rt", speed: 2 }, { from: "rt", to: "serve" }]
});

flowDiagram("#flow-kappa", {
  width: 860, height: 200, detailTarget: "#detail-kappa", label: "Kappa architecture",
  blocks: [
    { id: "src", x: 6, y: 70, w: 100, h: 50, title: "Taps", sub: "events", detail: "Events are produced once." },
    { id: "k", x: 160, y: 60, w: 150, h: 70, title: "Kafka", sub: "long retention", kind: "store", detail: "The log is the source of truth, kept for as long as you may need to reprocess." },
    { id: "v1", x: 380, y: 14, w: 150, h: 50, title: "Job v1", sub: "live, at the head", detail: "The current version, reading new events as they arrive." },
    { id: "v2", x: 380, y: 130, w: 150, h: 50, title: "Job v2", sub: "replaying from offset 0", kind: "alert", detail: "The fixed version, started from the beginning of the log. When it catches up, readers switch to its table and v1 is stopped." },
    { id: "t1", x: 600, y: 14, w: 120, h: 50, title: "Table v1", kind: "store", sub: "serving now", detail: "Readers use this until v2 catches up." },
    { id: "t2", x: 600, y: 130, w: 120, h: 50, title: "Table v2", kind: "store", sub: "being rebuilt", detail: "Becomes the serving table after the switch." },
    { id: "app", x: 770, y: 70, w: 80, h: 50, title: "Apps", sub: "readers", detail: "Dashboards, alerts, APIs." }
  ],
  links: [{ from: "src", to: "k" }, { from: "k", to: "v1" }, { from: "k", to: "v2", speed: 2.4 }, { from: "v1", to: "t1" }, { from: "v2", to: "t2", speed: 2.4 },
          { from: "t1", to: "app" }, { from: "t2", to: "app" }]
});

flowDiagram("#flow-lake", {
  width: 860, height: 220, detailTarget: "#detail-lake", label: "Lakehouse",
  blocks: [
    { id: "b", x: 30, y: 10, w: 120, h: 46, title: "Batch loads", sub: "files, CDC", detail: "Nightly extracts and database changes." },
    { id: "s", x: 30, y: 150, w: 120, h: 46, title: "Streams", sub: "Kafka", detail: "Events, continuously." },
    { id: "lake", x: 240, y: 50, w: 340, h: 110, title: "Object storage + table format", sub: "Parquet files · Delta / Iceberg log · bronze → silver → gold", kind: "store",
      detail: "One copy of each table, in open formats any engine can read. The table format gives transactions, schema evolution and time travel." },
    { id: "spark", x: 670, y: 4, w: 170, h: 44, title: "Spark", sub: "batch + structured streaming", detail: "Builds silver and gold; trains models." },
    { id: "sql", x: 670, y: 84, w: 170, h: 44, title: "SQL engines", sub: "Trino, Databricks SQL…", detail: "Interactive analytics straight on the tables." },
    { id: "flink", x: 670, y: 164, w: 170, h: 44, title: "Flink", sub: "low-latency jobs", detail: "Streaming jobs writing to the same tables." }
  ],
  links: [{ from: "b", to: "lake" }, { from: "s", to: "lake" }, { from: "lake", to: "spark" }, { from: "lake", to: "sql" }, { from: "lake", to: "flink" }]
});

// ---- Scenarios ----
const SC = [
  { q: "A bank must block a fraudulent card payment before it's approved (under 100 ms), and auditors want to rerun last year's rules on last year's data.",
    a: "Kappa", why: "One streaming path in Flink for the decision; the long-retention log lets you replay history through a new rule version for the audit." },
  { q: "A retailer's finance team needs correct daily sales by store each morning; analysts keep asking new questions of old data.",
    a: "Lakehouse", why: "Batch is enough for a morning report; keeping raw data (ELT, bronze) means new questions can be answered from history." },
  { q: "A company has a large, stable Hadoop estate with nightly MapReduce jobs, and now marketing wants a live view of today's sign-ups.",
    a: "Lambda", why: "Keep the proven batch layer and add a small speed layer for today. Accept the cost of two code paths, and plan the move to one." },
  { q: "The transport authority wants live crowding on each bus and monthly revenue reports from the same tap data.",
    a: "Lakehouse", why: "Stream taps into bronze/silver tables that both a streaming job (crowding) and batch jobs (revenue) use. One copy, one set of rules." }
];
const OPTS = ["Lambda", "Kappa", "Lakehouse"];
d3.select("#scenarios").selectAll("div.scen").data(SC).join("div").attr("class", "scen").each(function (s) {
  const el = d3.select(this);
  el.append("div").text(s.q);
  const o = el.append("div").attr("class", "opts");
  const fb = el.append("div").attr("class", "fb");
  o.selectAll("button").data(OPTS).join("button").text((d) => d).on("click", function (e, d) {
    o.selectAll("button").classed("active", (x) => x === d);
    fb.html(`${d === s.a ? '<span class="pill pass">✓ fits</span>' : `<span class="pill warn">a better fit: ${s.a}</span>`} ${s.why}`);
  });
});
