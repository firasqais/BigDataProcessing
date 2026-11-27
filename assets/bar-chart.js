// A small, reusable D3 bar chart used by several example pages.
// barChart("#target", items, options) draws vertical (default) or horizontal bars.
//   items:   [{ label, value, colour, text }]   text = the direct label (optional)
//   options: { width, height, title, domain: [min, max], tickFormat, horizontal, margin, legend }
// It returns { svg, x, y, inner } so a page can add annotations on top.

function barChart(target, items, options = {}) {
  const W = options.width || 460, H = options.height || 260;
  const M = Object.assign({ top: options.title ? 34 : 12, right: 16, bottom: 34, left: 56 }, options.margin);
  const w = W - M.left - M.right, h = H - M.top - M.bottom;
  const tickFormat = options.tickFormat || ((d) => d);

  const container = d3.select(target);
  container.selectAll("*").remove();
  const svg = container.append("svg").attr("viewBox", [0, 0, W, H]);

  if (options.title) {
    svg.append("text").attr("x", 4).attr("y", 18)
      .attr("font-size", 14).attr("font-weight", 650).attr("class", "chart-title")
      .text(options.title);
  }

  const g = svg.append("g").attr("transform", `translate(${M.left},${M.top})`);
  const lo = options.domain ? options.domain[0] : Math.min(0, d3.min(items, (d) => d.value));
  const hi = options.domain ? options.domain[1] : d3.max(items, (d) => d.value);
  const band = d3.scaleBand().domain(items.map((d) => d.label)).padding(0.25);
  const value = d3.scaleLinear().domain([lo, hi]);
  if (!options.domain) value.nice();

  // Bars are clipped to the plot area, as a real charting library would do with a cut axis
  const clipId = "clip-" + Math.random().toString(36).slice(2);
  g.append("clipPath").attr("id", clipId).append("rect").attr("width", w).attr("height", h);

  let x, y;
  if (options.horizontal) {
    y = band.range([0, h]); x = value.range([0, w]);
    g.append("g").attr("class", "gridline").attr("transform", `translate(0,${h})`)
      .call(d3.axisBottom(x).ticks(5).tickSize(-h).tickFormat(""));
    g.append("g").attr("clip-path", `url(#${clipId})`).selectAll("rect").data(items).join("rect")
      .attr("y", (d) => y(d.label)).attr("height", y.bandwidth())
      .attr("x", (d) => x(Math.min(0, d.value))).attr("width", (d) => Math.abs(x(d.value) - x(0)))
      .attr("rx", 2).attr("fill", (d) => d.colour || "#2a78d6");
    g.append("g").attr("class", "axis").call(d3.axisLeft(y).tickSize(0))
      .call((a) => a.select(".domain").remove())
      .selectAll("text").attr("font-weight", (d) => (items.find((i) => i.label === d)?.bold ? 700 : 400));
    g.append("g").attr("class", "axis").attr("transform", `translate(0,${h})`).call(d3.axisBottom(x).ticks(5).tickFormat(tickFormat));
    g.selectAll("text.value").data(items.filter((d) => d.text)).join("text")
      .attr("class", "value").attr("font-size", 11)
      .attr("x", (d) => (d.value < 0 ? x(0) + 4 : x(d.value) + 4))
      .attr("y", (d) => y(d.label) + y.bandwidth() / 2).attr("dy", "0.35em")
      .text((d) => d.text);
  } else {
    x = band.range([0, w]); y = value.range([h, 0]);
    g.append("g").attr("class", "gridline").call(d3.axisLeft(y).ticks(5).tickSize(-w).tickFormat(""));
    g.append("g").attr("clip-path", `url(#${clipId})`).selectAll("rect").data(items).join("rect")
      .attr("x", (d) => x(d.label)).attr("width", x.bandwidth())
      .attr("y", (d) => y(Math.max(d.value, lo))).attr("height", (d) => Math.max(0, y(lo) - y(Math.max(d.value, lo))))
      .attr("rx", 2).attr("fill", (d) => d.colour || "#2a78d6");
    g.append("g").attr("class", "axis").attr("transform", `translate(0,${h})`).call(d3.axisBottom(x).tickSize(0))
      .selectAll("text").attr("dy", "1.1em");
    g.append("g").attr("class", "axis").call(d3.axisLeft(y).ticks(5).tickFormat(tickFormat));
    g.selectAll("text.value").data(items.filter((d) => d.text)).join("text")
      .attr("class", "value").attr("font-size", 11).attr("text-anchor", "middle")
      .attr("x", (d) => x(d.label) + x.bandwidth() / 2)
      .attr("y", (d) => y(Math.max(d.value, lo)) - 5)
      .text((d) => d.text);
  }

  if (options.legend) {
    const lg = svg.append("g").attr("transform", `translate(${W - 120},${M.top})`);
    items.forEach((d, i) => {
      lg.append("rect").attr("y", i * 15).attr("width", 10).attr("height", 10).attr("fill", d.colour);
      lg.append("text").attr("x", 14).attr("y", i * 15 + 9).attr("font-size", 10).text(d.label);
    });
  }

  return { svg, g, x, y, inner: { w, h, M } };
}
