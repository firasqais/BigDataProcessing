// A small block-and-arrow process diagram with data moving along the arrows.
//
//   flowDiagram("#target", {
//     width: 760, height: 220,
//     blocks: [{ id, x, y, w, h, title, sub, kind: "store" | "alert", detail }],
//     links:  [{ from, to, label, dots, drop: false, via: [[x, y], ...] }],   (dots default to one per 70 px)
//     detailTarget: "#panel"        // where a clicked block's detail text appears
//   });
//
// Dots travel from block to block so you can see where the data goes; a link with
// drop: true shows red dots (data that is discarded). Motion stops if the reader
// has asked their system for reduced motion.

function flowDiagram(target, spec) {
  const W = spec.width || 760, H = spec.height || 220;
  const root = d3.select(target).classed("flow", true);
  root.selectAll("*").remove();
  const svg = root.append("svg").attr("viewBox", [0, 0, W, H]).attr("role", "img")
    .attr("aria-label", spec.label || "Process diagram");
  const defs = svg.append("defs");
  defs.append("marker").attr("id", "arrow-" + target.replace(/\W/g, "")).attr("viewBox", "0 0 10 10")
    .attr("refX", 9).attr("refY", 5).attr("markerWidth", 7).attr("markerHeight", 7).attr("orient", "auto-start-reverse")
    .append("path").attr("d", "M0,0 L10,5 L0,10 z").attr("fill", "#8a8984");
  const markerUrl = `url(#arrow-${target.replace(/\W/g, "")})`;

  const byId = Object.fromEntries(spec.blocks.map((b) => [b.id, b]));
  const edgePoint = (b, toward) => {
    // Point on block b's border in the direction of toward = [x, y]
    const cx = b.x + b.w / 2, cy = b.y + b.h / 2, dx = toward[0] - cx, dy = toward[1] - cy;
    const sx = Math.abs(dx) / (b.w / 2 + 4), sy = Math.abs(dy) / (b.h / 2 + 4), s = Math.max(sx, sy) || 1;
    return [cx + dx / s, cy + dy / s];
  };

  const linkGroup = svg.append("g");
  const paths = spec.links.map((l) => {
    const a = byId[l.from], b = byId[l.to];
    const via = l.via || [];
    const first = via[0] || [b.x + b.w / 2, b.y + b.h / 2];
    const last = via[via.length - 1] || [a.x + a.w / 2, a.y + a.h / 2];
    const pts = [edgePoint(a, first), ...via, edgePoint(b, last)];
    const path = linkGroup.append("path").attr("class", "link").attr("d", d3.line()(pts)).attr("marker-end", markerUrl);
    if (l.label) {
      const node = path.node(), mid = node.getPointAtLength(node.getTotalLength() / 2);
      linkGroup.append("text").attr("class", "link-label").attr("x", mid.x + (l.labelDx ?? 0)).attr("y", mid.y + (l.labelDy ?? -8))
        .attr("text-anchor", l.labelAnchor || "middle").text(l.label);
    }
    const len = path.node().getTotalLength();
    return { node: path.node(), dots: l.dots ?? Math.max(1, Math.round(len / 70)), drop: !!l.drop, speed: (l.speed || 1) * 90 / Math.max(len, 40) };
  });

  const blocks = svg.append("g").selectAll("g.block").data(spec.blocks).join("g")
    .attr("class", (d) => "block" + (d.kind ? " " + d.kind : ""))
    .attr("transform", (d) => `translate(${d.x},${d.y})`)
    .attr("tabindex", 0).attr("role", "button").attr("aria-label", (d) => d.title);
  blocks.append("rect").attr("width", (d) => d.w).attr("height", (d) => d.h).attr("rx", 8);
  blocks.append("text").attr("class", "title").attr("x", (d) => d.w / 2).attr("y", (d) => (d.sub ? d.h / 2 - 3 : d.h / 2 + 4))
    .attr("text-anchor", "middle").text((d) => d.title);
  blocks.append("text").attr("class", "sub").attr("x", (d) => d.w / 2).attr("y", (d) => d.h / 2 + 13)
    .attr("text-anchor", "middle").text((d) => d.sub || "");

  const detail = spec.detailTarget ? d3.select(spec.detailTarget) : null;
  const show = (event, d) => {
    blocks.classed("active", (b) => b === d);
    if (detail) detail.html(`<b>${d.title}.</b> ${d.detail || ""}`);
  };
  blocks.on("click", show).on("keydown", (event, d) => { if (event.key === "Enter" || event.key === " ") { event.preventDefault(); show(event, d); } });
  if (detail && !detail.html()) detail.html("Click a block to see what it does.");

  // Moving dots
  const dotGroup = svg.append("g");
  const dots = paths.flatMap((p) => d3.range(p.dots).map((i) => ({ p, offset: i / p.dots })));
  const circles = dotGroup.selectAll("circle").data(dots).join("circle")
    .attr("class", (d) => "dot" + (d.p.drop ? " drop" : "")).attr("r", 3.5);
  const reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const place = (t) => circles.each(function (d) {
    const len = d.p.node.getTotalLength(), f = (d.offset + t * 0.00018 * d.p.speed) % 1;
    const pt = d.p.node.getPointAtLength(f * len);
    d3.select(this).attr("cx", pt.x).attr("cy", pt.y).attr("opacity", d.p.drop ? 1 - f : 1);
  });
  if (reduce) { place(0); return svg; }
  const timer = d3.timer((elapsed) => {
    if (!document.body.contains(svg.node())) { timer.stop(); return; }
    place(elapsed);
  });
  return svg;
}
