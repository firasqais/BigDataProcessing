// Helpers shared by the example pages. Needs D3 and pipeline-data.js.

const fmtInt = d3.format(",");
const fmtPct = (v, dp = 1) => d3.format(`.${dp}%`)(v);
const dollars = (cents) => "$" + d3.format(",.0f")(cents / 100);
const kb = (bytes) => (bytes >= 1e6 ? `${(bytes / 1e6).toFixed(1)} MB` : `${Math.round(bytes / 1e3)} KB`);
const esc = (s) => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

// A small, fast, non-cryptographic 32-bit hash for in-browser demos (FNV-1a, then MurmurHash3's finaliser).
function hash32(str, seed = 0) {
  let h = 0x811c9dc5 ^ seed;
  for (let i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 0x01000193); }
  h ^= h >>> 16; h = Math.imul(h, 0x85ebca6b); h ^= h >>> 13; h = Math.imul(h, 0xc2b2ae35); h ^= h >>> 16;
  return h >>> 0;
}

// Pretty-print one JSON line with the interesting fields highlighted
function jsonLine(line, highlight = []) {
  return esc(line).replace(/&quot;|"/g, '"').replace(/"([a-z_]+)":/g, (m, k) =>
    highlight.includes(k) ? `<b style="color:#eda100">"${k}"</b>:` : m);
}
