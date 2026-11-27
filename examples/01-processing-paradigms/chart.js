// 01 · Batch, micro-batch or stream?

flowDiagram("#flow", {
  width: 860, height: 270, detailTarget: "#flow-detail", label: "Three processing paradigms",
  blocks: [
    { id: "s1", x: 10, y: 15, w: 110, h: 50, title: "Events", sub: "all day" },
    { id: "b1", x: 200, y: 15, w: 150, h: 50, title: "Stored until 02:00", sub: "a day's pile", kind: "store",
      detail: "Batch: events are stored (HDFS, S3) and processed together on a schedule. Cheap and simple, but the answer is up to a day old." },
    { id: "p1", x: 430, y: 15, w: 150, h: 50, title: "Nightly job", sub: "MapReduce, Spark",
      detail: "One big job over a bounded dataset: very high throughput, easy to rerun, easy to test." },
    { id: "o1", x: 660, y: 15, w: 190, h: 50, title: "Report at 06:00", sub: "hours of latency", kind: "alert",
      detail: "Fine for invoices, payroll and the morning report. Useless for stopping a fraudulent payment." },
    { id: "s2", x: 10, y: 110, w: 110, h: 50, title: "Events", sub: "all day" },
    { id: "b2", x: 200, y: 110, w: 150, h: 50, title: "Small batches", sub: "every 1–5 seconds", kind: "store",
      detail: "Micro-batch: events are grouped into tiny batches by time. This is how Spark Structured Streaming works by default." },
    { id: "p2", x: 430, y: 110, w: 150, h: 50, title: "Micro-batch job", sub: "Spark Streaming",
      detail: "The same DataFrame code as batch, run again and again on each small batch, keeping state between them." },
    { id: "o2", x: 660, y: 110, w: 190, h: 50, title: "Dashboard", sub: "seconds of latency", kind: "alert",
      detail: "Good for live dashboards and alerts that can wait a few seconds." },
    { id: "s3", x: 10, y: 205, w: 110, h: 50, title: "Events", sub: "all day" },
    { id: "p3", x: 315, y: 205, w: 180, h: 50, title: "Event-at-a-time job", sub: "Flink, Kafka Streams",
      detail: "True streaming: each event is processed the moment it arrives, with state kept in memory and checkpointed." },
    { id: "o3", x: 660, y: 205, w: 190, h: 50, title: "Decision", sub: "milliseconds", kind: "alert",
      detail: "Approve or decline a card payment, raise an ICU alarm. The most powerful option, and the most expensive to build and run." }
  ],
  links: [
    { from: "s1", to: "b1", speed: 1.5 }, { from: "b1", to: "p1", dots: 1, speed: 0.15 }, { from: "p1", to: "o1", dots: 1, speed: 0.15 },
    { from: "s2", to: "b2", speed: 1.5 }, { from: "b2", to: "p2", dots: 2, speed: 0.6 }, { from: "p2", to: "o2", dots: 2, speed: 0.6 },
    { from: "s3", to: "p3", speed: 1.5 }, { from: "p3", to: "o3", speed: 1.5 }
  ]
});

// ---- Quiz ----
const SCENARIOS = [
  ["Approve or decline a card payment", "Stream", "The answer is worthless after the payment is approved: milliseconds. Make it exactly-once with idempotent processing."],
  ["Monthly electricity bills for 5 million customers", "Batch", "A bounded job once a month; hours are fine. Make reruns overwrite, never append."],
  ["A marketing dashboard refreshing every 5 seconds", "Micro-batch", "Seconds are enough, and at-least-once is acceptable for a dashboard."],
  ["Taps per 5-minute window for platform crowding", "Stream", "Event-time windows with a watermark; de-duplicate by tap_id. Micro-batch is also defensible if a few seconds' delay is fine."],
  ["Retrain a churn model every weekend", "Batch", "A big multi-pass job over historical data, on a schedule."],
  ["Alert ICU staff when vitals cross a threshold", "Stream", "Every second counts, and the rule is simple to apply event by event."],
  ["Nightly reconciliation of bank transactions", "Batch", "It must see the whole day's transactions, so it waits for the day to end."]
];
d3.select("#quiz").selectAll("div.check-row").data(SCENARIOS).join("div").attr("class", "check-row")
  .html((d, i) => `<div class="body"><b>${d[0]}</b><div class="evidence" id="fb-${i}"></div></div>
    <select id="q-${i}" aria-label="${d[0]}"><option value="">choose…</option><option>Batch</option><option>Micro-batch</option><option>Stream</option></select>`);
d3.select("#check").on("click", () => {
  let right = 0;
  SCENARIOS.forEach((d, i) => {
    const v = document.getElementById(`q-${i}`).value, ok = v === d[1];
    if (ok) right++;
    d3.select(`#fb-${i}`).html(v ? `<span class="pill ${ok ? "pass" : "fail"}">${ok ? "Yes" : d[1]}</span> ${d[2]}` : "");
  });
  d3.select("#score").text(`${right} of ${SCENARIOS.length}`);
});

// ---- Delivery guarantees simulation ----
function send() {
  const loss = +document.getElementById("loss").value, idem = document.getElementById("idem").checked;
  d3.select("#loss-out").text(fmtPct(loss, 0));
  let atMost = 0, atLeast = 0, atLeastUnique = new Set();
  for (let i = 0; i < 1000; i++) {
    // at-most-once: the message itself is lost when the network drops it (modelled with the same rate)
    if (Math.random() >= loss) atMost++;
    // at-least-once: keep sending until acknowledged; a lost ack means the message arrived but is sent again
    let sends = 0;
    for (;;) { sends++; atLeast++; atLeastUnique.add(i); if (Math.random() >= loss) break; }
  }
  const processed = idem ? atLeastUnique.size : atLeast;
  d3.select("#g-stats").html(`
    <div class="stat"><div class="label">Taps sent</div><div class="value">1,000</div></div>
    <div class="stat"><div class="label">At-most-once: counted</div><div class="value" style="color:#b52f2f">${fmtInt(atMost)}</div></div>
    <div class="stat"><div class="label">At-least-once: delivered</div><div class="value">${fmtInt(atLeast)}</div></div>
    <div class="stat"><div class="label">At-least-once: counted</div><div class="value" style="color:${processed === 1000 ? "#0f5d0f" : "#b52f2f"}">${fmtInt(processed)}</div></div>`);
  d3.select("#g-note").html(idem
    ? "With an idempotent consumer, every retry of the same tap_id is recognised and ignored: exactly 1,000 counted. That's <b>exactly-once effect</b>."
    : `Without de-duplication, retries are counted again: ${fmtInt(atLeast - 1000)} extra taps. Tick the box to make the consumer idempotent.`);
}
d3.select("#send").on("click", send);
document.getElementById("loss").addEventListener("input", send);
document.getElementById("idem").addEventListener("change", send);
send();
