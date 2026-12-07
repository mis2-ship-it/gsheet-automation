const EMPTY_A = { net: 0, gross: 0, disc: 0, orders: 0, netIn: 0 };
function aggFor(rows, from, to, pass) {
  const a = { net: 0, gross: 0, disc: 0, orders: 0, netIn: 0 };
  for (const r of rows) {
    if (r[0] < from || r[0] > to || !pass(r)) continue;
    a.net += r[7]; a.gross += r[8]; a.disc += r[9]; a.orders += r[10];
    if (r[5] === 0) a.netIn += r[7];
  }
  return a;
}
function aggByDim(rows, from, to, pos, pass) {
  const m = new Map();
  for (const r of rows) {
    if (r[0] < from || r[0] > to || !pass(r)) continue;
    const k = r[pos];
    let a = m.get(k);
    if (!a) m.set(k, a = { net: 0, gross: 0, disc: 0, orders: 0, netIn: 0 });
    a.net += r[7]; a.gross += r[8]; a.disc += r[9]; a.orders += r[10];
    if (r[5] === 0) a.netIn += r[7];
  }
  return m;
}
function ratingAgg(rows, from, to, pass) {
  const a = { rated: 0, rsum: 0, orders: 0 };
  for (const r of rows) {
    if (r[0] < from || r[0] > to || !pass(r)) continue;
    a.rated += r[6]; a.rsum += r[7]; a.orders += r[8];
  }
  return a;
}
function ratingByDim(rows, from, to, pos, pass) {
  const m = new Map();
  for (const r of rows) {
    if (r[0] < from || r[0] > to || !pass(r)) continue;
    const k = r[pos];
    let a = m.get(k);
    if (!a) m.set(k, a = { rated: 0, rsum: 0, orders: 0 });
    a.rated += r[6]; a.rsum += r[7]; a.orders += r[8];
  }
  return m;
}

/* ============ Formatting ============ */
const inr = n => {
  const a = Math.abs(n);
  if (a >= 1e7) return "₹" + (n / 1e7).toFixed(2) + " Cr";
  if (a >= 1e5) return "₹" + (n / 1e5).toFixed(2) + " L";
  return "₹" + Math.round(n).toLocaleString("en-IN");
};
const num = n => Math.round(n).toLocaleString("en-IN");
const rel = (c, p) => (p ? ((c - p) / p) * 100 : null);
const pts = (c, p) => (p || p === 0 ? c - p : null);
const dlt = (v, unit, good, digits = 1) => {
  if (v === null || !isFinite(v)) return "";
  if (unit === "%" && Math.abs(v) > 999) return `<span class="d n">(n/m)</span>`;
  const cls = good === null ? "n" : (v >= 0) === good ? "up" : "down";
  const arrow = v > 0 ? "▲" : v < 0 ? "▼" : "•";
  return `<span class="d ${cls}">(${arrow} ${Math.abs(v).toFixed(digits)}${unit})</span>`;
};
const metrics = a => ({
  gross: a.gross / 100,
  disc: a.disc / 100,
  net: a.net / 100,
  txn: a.orders,
  aov: a.orders ? a.net / 100 / a.orders : 0,
  discPct: a.gross ? (a.disc / a.gross) * 100 : 0,
  offPct: a.net ? (a.netIn / a.net) * 100 : 0,
  onPct: a.net ? 100 - (a.netIn / a.net) * 100 : 0
});

function sumWins(kind, key) {
  if (kind === "daily") return { cur: [key, key], prev: [key - 7, key - 7], c: "Today", p: "LW" };
  if (kind === "weekly") return { cur: [key, key + 6], prev: [key - 7, key - 1], c: "This Week", p: "LW" };
  return { cur: [monStart(key), monEnd(key)], prev: [monStart(key - 1), monEnd(key - 1)], c: "This Month", p: "LM" };
}
function nameOf(pos, k) {
  if (pos === 2) return M.brands[k];
  if (pos === 4) return M.regions[k];
  if (pos === 5) return M.sources[k] === "In Store" ? "Offline (in store)" : M.sources[k];
  if (pos === 6) return M.sessions[k];
  return String(k);
}
function salesPass(r) {
  if (S.type !== "all" && r[3] !== +S.type) return false;
  if (S.brand !== "all" && r[2] !== +S.brand) return false;
  if (S.region !== "all" && r[4] !== +S.region) return false;
  if (S.source !== "all" && r[5] !== +S.source) return false;
  if (S.session !== "all" && r[6] !== +S.session) return false;
  if (S.store !== "all" && r[1] !== +S.store) return false;
  return true;
}
function ratingPass(r, platform) {
  if (r[5] !== platform) return false;
  if (S.type !== "all" && r[3] !== +S.type) return false;
  if (S.brand !== "all" && r[2] !== +S.brand) return false;
  if (S.region !== "all" && r[4] !== +S.region) return false;
  if (S.store !== "all" && r[1] !== +S.store) return false;
  return true;
}
const baseSales = () => (S.store === "all" ? ROLL.rows : (STORE_ROWS.get(+S.store) || []));

