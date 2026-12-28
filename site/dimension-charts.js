/* Daily and Weekly: a chart for Brand, Region and Source under each summary table (with data labels), an Area manager
   chart at the end of the view, and an RCA note under every chart. Each chart compares the period with last week (LW).
   The RCA note says which item moved the net most, by how much, and what share of the net change it is, with a table of
   every item. Loaded after slicer.js. Uses the page's helpers: sumWins, aggByDim, baseSales, salesPass, nameOf, storeAm,
   rel, dlt, inr, PERIOD, summaryTable and salesPeriodView. */
(function () {
  if (window.FB_DIM_CHARTS) return;
  const DIMS = { 2: { title: "Brand", kind: "column" }, 4: { title: "Region", kind: "bar" }, 5: { title: "Source", kind: "pie" } };
  const COLORS = ["#2563EB", "#16A34A", "#D97706", "#DC2626", "#7C3AED", "#0891B2", "#DB2777", "#65A30D"];
  const W = 560, H = 230;
  const esc = s => String(s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  const colour = i => COLORS[i % COLORS.length];
  // Indian units: lakh (L) below one crore, crore (Cr) from one crore. Values here are rupees.
  const amount = a => (a >= 1e7 ? (a / 1e7).toFixed(2) + " Cr" : (a / 1e5).toFixed(2) + " L");
  const money = v => (v < 0 ? "−" : "") + "₹" + amount(Math.abs(v));
  const sgn = v => (v < 0 ? "−" : "+") + "₹" + amount(Math.abs(v));
  // Tables use Indian grouping with no unit, as the page's own tables do (7,69,983).
  const tnum = v => (v < 0 ? "−" : "") + num(Math.abs(v));
  const tchg = v => (v < 0 ? "−" : "+") + num(Math.abs(v));
  // Store rows hold paise; the page's aggregates and metrics() give rupees.
  const val = a => (a ? metrics(a).net : 0);
  const svg = (inner, h) => `<svg class="dc-svg" viewBox="0 0 ${W} ${h || H}" width="100%" role="img">${inner}</svg>`;
  const txt = (x, y, s, anchor, cls) => `<text x="${x.toFixed(1)}" y="${y.toFixed(1)}" text-anchor="${anchor || "middle"}" class="${cls || "dc-lbl"}">${esc(s)}</text>`;
  const biggest = items => items.filter(x => x.cur > 0).sort((a, b) => b.cur - a.cur);
  const dayLabel = d => new Date(Date.UTC(2025, 0, 1) + d * 864e5).toLocaleDateString("en-GB", { day: "2-digit", month: "short", timeZone: "UTC" });
  const range = (a, b) => { const out = []; for (let d = a; d <= b; d++) out.push(d); return out; };

  // Column chart: today's net per brand, the value above each column.
  function columnChart(items) {
    const data = biggest(items).slice(0, 8);
    const max = Math.max(1, ...data.map(x => x.cur)), base = H - 44, topY = 26, slot = (W - 40) / Math.max(1, data.length);
    let s = "";
    data.forEach((x, i) => {
      const cx = 20 + slot * i + slot / 2, h = (x.cur / max) * (base - topY), bw = Math.min(64, slot * 0.6);
      s += `<rect x="${(cx - bw / 2).toFixed(1)}" y="${(base - h).toFixed(1)}" width="${bw.toFixed(1)}" height="${h.toFixed(1)}" fill="${colour(i)}"/>`;
      s += txt(cx, base - h - 6, money(x.cur)) + txt(cx, base + 16, x.name);
    });
    return svg(s + `<line x1="16" y1="${base}" x2="${W - 16}" y2="${base}" class="dc-axis"/>`);
  }

  // Bar chart: today's net per region, the value at the end of each bar.
  function barChart(items) {
    const data = biggest(items).slice(0, 8), max = Math.max(1, ...data.map(x => x.cur)), left = 120, width = W - left - 100, rowH = 28;
    let s = "";
    data.forEach((x, i) => {
      const y = 12 + i * rowH, w = (x.cur / max) * width;
      s += txt(left - 8, y + 14, x.name, "end") + `<rect x="${left}" y="${y + 2}" width="${w.toFixed(1)}" height="18" fill="${colour(i)}"/>`;
      s += txt(left + w + 6, y + 15, money(x.cur), "start");
    });
    return svg(s, 24 + data.length * rowH);
  }

  // Pie chart: today's share of net per source, the share inside each slice and the value in the legend.
  function pieChart(items) {
    const data = biggest(items), sum = data.reduce((t, x) => t + x.cur, 0) || 1, R = 84, cx = 100, cy = 110;
    let s = "", a0 = -Math.PI / 2;
    data.forEach((x, i) => {
      const f = x.cur / sum, a1 = a0 + f * 2 * Math.PI;
      if (data.length === 1) s += `<circle cx="${cx}" cy="${cy}" r="${R}" fill="${colour(i)}"/>`;
      else {
        const px = a => cx + R * Math.cos(a), py = a => cy + R * Math.sin(a);
        s += `<path d="M${cx} ${cy} L${px(a0).toFixed(1)} ${py(a0).toFixed(1)} A${R} ${R} 0 ${f > 0.5 ? 1 : 0} 1 ${px(a1).toFixed(1)} ${py(a1).toFixed(1)} Z" fill="${colour(i)}"/>`;
      }
      const am = (a0 + a1) / 2;
      s += txt(cx + R * 0.62 * Math.cos(am), cy + R * 0.62 * Math.sin(am) + 4, (f * 100).toFixed(1) + "%", "middle", "dc-lbl dc-in");
      s += `<text x="230" y="${40 + i * 24}" text-anchor="start" class="dc-lbl"><tspan fill="${colour(i)}">■</tspan> ${esc(x.name)}: ${money(x.cur)} (${(f * 100).toFixed(1)}%)</text>`;
      a0 = a1;
    });
    return svg(s, 230);
  }

  // Line chart: net per day for each area manager, a value label on every point.
  function lineChart(series, days) {
    const L = 44, R = W - 16, T = 22, B = H - 34, max = Math.max(1, ...series.flatMap(s => s.values));
    const x = i => (days.length === 1 ? (L + R) / 2 : L + (i * (R - L)) / (days.length - 1));
    const y = v => B - (v / max) * (B - T);
    let s = `<line x1="${L}" y1="${B}" x2="${R}" y2="${B}" class="dc-axis"/>`;
    days.forEach((d, i) => { s += txt(x(i), H - 12, dayLabel(d)); });
    series.forEach((sr, k) => {
      s += `<polyline points="${sr.values.map((v, i) => x(i).toFixed(1) + "," + y(v).toFixed(1)).join(" ")}" fill="none" stroke="${colour(k)}" stroke-width="2"/>`;
      sr.values.forEach((v, i) => {
        s += `<circle cx="${x(i).toFixed(1)}" cy="${y(v).toFixed(1)}" r="3" fill="${colour(k)}"/>`;
        s += txt(x(i), y(v) - 7, money(v), "middle", "dc-pt");
      });
    });
    const legend = series.map((sr, k) => `<tspan fill="${colour(k)}">■</tspan> ${esc(sr.name)}`).join("   ");
    s += `<text x="${L}" y="14" text-anchor="start" class="dc-lbl">${legend}</text>`;
    return svg(s);
  }

  // RCA: the net against LW, the main drop and the main gain with their share of the change, and every item.
  function rcaBlock(items, what) {
    const cur = items.reduce((t, x) => t + x.cur, 0), prev = items.reduce((t, x) => t + x.prev, 0), delta = cur - prev;
    const moved = items.map(x => ({ ...x, d: x.cur - x.prev }));
    const drops = moved.filter(x => x.d < 0).sort((a, b) => a.d - b.d), gains = moved.filter(x => x.d > 0).sort((a, b) => b.d - a.d);
    const share = d => (delta ? Math.round((d / delta) * 100) + "%" : "—");
    const lines = [`<li>Net ${sgn(delta)} vs LW ${dlt(rel(cur, prev), "%", true)}</li>`];
    if (drops.length) lines.push(`<li>Main drop: ${esc(drops[0].name)} ${sgn(drops[0].d)} (${share(drops[0].d)} of the net change)</li>`);
    if (gains.length) lines.push(`<li>Main gain: ${esc(gains[0].name)} ${sgn(gains[0].d)}</li>`);
    if (!drops.length && !gains.length) lines.push(`<li>No ${what} moved against LW.</li>`);
    const rowsHtml = moved.slice().sort((a, b) => Math.abs(b.d) - Math.abs(a.d)).map(x =>
      `<tr><td>${esc(x.name)}</td><td>${tnum(x.cur)}</td><td>${tnum(x.prev)}</td><td>${tchg(x.d)}</td>` +
      `<td>${dlt(rel(x.cur, x.prev), "%", true)}</td><td>${share(x.d)}</td></tr>`).join("");
    return `<div class="dc-rca"><h3>RCA: what moved the net, by ${what}</h3><ul>${lines.join("")}</ul>` +
      `<div class="scroll"><table class="tbl"><thead><tr><th>${esc(what)}</th><th>Net (₹)</th><th>LW net (₹)</th><th>Change (₹)</th>` +
      `<th>Growth</th><th>Share of change</th></tr></thead><tbody>${rowsHtml}</tbody></table></div></div>`;
  }

  // Channels for the whole Daily day: each channel's net today against last week, with its status, so a drop shows which
  // channel fell (store rows carry the source; values are paise, shown in lakhs).
  function channelDaily(day) {
    const cur = new Map(), prev = new Map();
    for (const st of M.stores) for (const r of STORE_ROWS.get(st.i) || []) {
      if (!salesPass(r)) continue;
      if (r[0] === day) cur.set(r[5], (cur.get(r[5]) || 0) + r[7]);
      else if (r[0] === day - 7) prev.set(r[5], (prev.get(r[5]) || 0) + r[7]);
    }
    const rows = [...new Set([...cur.keys(), ...prev.keys()])].map(k => {
      const now = (cur.get(k) || 0) / 100, base = (prev.get(k) || 0) / 100, change = now - base;
      const status = now === 0 && base > 0 ? "No sales today" : change < 0 ? "Dropped" : change > 0 ? "Up" : "Flat";
      return { name: k === 0 ? "In store" : nameOf(5, k), now, base, change, status };
    }).sort((a, b) => a.change - b.change);
    const body = rows.map(x => `<tr><td>${esc(x.name)}</td><td>${money(x.now)}</td><td>${money(x.base)}</td><td>${sgn(x.change)}</td>` +
      `<td>${dlt(rel(x.now, x.base), "%", true)}</td><td style="color:${x.status === "Up" || x.status === "Flat" ? "var(--up)" : "var(--down)"}">${x.status}</td></tr>`).join("");
    return `<section class="block dc-block"><h2>Channels: which one dropped, today against LW</h2>` +
      `<div class="scroll"><table class="tbl"><thead><tr><th>Channel</th><th>Today</th><th>Last week</th><th>Change</th>` +
      `<th>Growth</th><th>Status</th></tr></thead><tbody>${body}</tbody></table></div></section>`;
  }
  function dimItems(kind, key, pos) {
    const w = sumWins(kind, key), rows = baseSales();
    const cur = aggByDim(rows, w.cur[0], w.cur[1], pos, salesPass);
    const prev = aggByDim(rows, w.prev[0], w.prev[1], pos, salesPass);
    return [...new Set([...cur.keys(), ...prev.keys()])]
      .map(k => ({ name: nameOf(pos, k), cur: val(cur.get(k)), prev: val(prev.get(k)) }))
      .filter(x => x.cur || x.prev);
  }

  function dimBlock(kind, key, pos) {
    const d = DIMS[pos], items = dimItems(kind, key, pos);
    const chart = d.kind === "column" ? columnChart(items) : d.kind === "bar" ? barChart(items) : pieChart(items);
    const when = kind === "weekly" ? "this week" : "today";
    return `<section class="block dc-block"><h2>${d.title}: net ${when}, against LW</h2>${chart}${rcaBlock(items, d.title.toLowerCase())}</section>`;
  }

  // Area manager: the stores' net, by area manager, for each day of the last 7 days (or the week).
  // Each store's area manager is the field "a" of its entry in M.stores (the same list the insights module reads).
  // The store's own rows come from STORE_ROWS, one list per store.
  // In M.stores, "a" is the index of the manager in M.ams (the same as the insights module); a name is accepted too.
  function amOfStore(i) {
    const st = M.stores.find(s => s.i === i);
    if (!st) return "No area manager";
    return (typeof st.a === "number" ? (M.ams || [])[st.a] : st.a) || "No area manager";
  }
  function amNets(from, to) {
    const m = new Map();
    for (const st of M.stores) {
      const n = amOfStore(st.i);
      for (const r of STORE_ROWS.get(st.i) || []) {
        if (r[0] < from || r[0] > to || !salesPass(r)) continue;
        m.set(n, (m.get(n) || 0) + r[7] / 100);
      }
    }
    return m;
  }
  function amBlock(kind, key) {
    const w = sumWins(kind, key), cur = amNets(w.cur[0], w.cur[1]), prev = amNets(w.prev[0], w.prev[1]);
    const items = [...new Set([...cur.keys(), ...prev.keys()])]
      .map(n => ({ name: n, cur: cur.get(n) || 0, prev: prev.get(n) || 0 }))
      .filter(x => x.cur || x.prev).sort((a, b) => b.cur - a.cur);
    const days = kind === "weekly" ? range(w.cur[0], w.cur[1]) : range(key - 6, key);
    const series = items.slice(0, 6).map(it => ({ name: it.name, values: days.map(d => amNets(d, d).get(it.name) || 0) }));
    const span = kind === "weekly" ? "this week" : "last 7 days";
    return `<section class="block dc-block"><h2>Area manager: net by day (${span}), against LW</h2>` +
      lineChart(series, days) + rcaBlock(items, "area manager") + `</section>`;
  }

  // A chart that cannot be drawn is left out with a note in the console; the table and the view still load.
  const safe = fn => { try { return fn(); } catch (e) { console.warn("Daily chart left out: " + e.message); return ""; } };
  // Key figures on top, then every chart, then the tables. While a Daily or Weekly view is drawn, each table's chart is
  // collected here and placed after the key figures, so the charts are not between the tables.
  let PENDING = null;
  const baseSummary = summaryTable;
  summaryTable = function (kind, key, pos) {
    const t = baseSummary(kind, key, pos);
    if (!((kind === "daily" || kind === "weekly") && DIMS[pos])) return t;
    const chart = safe(() => dimBlock(kind, key, pos));
    if (PENDING) { PENDING.push(chart); return t; }
    return t + chart;
  };
  const basePeriod = salesPeriodView;
  salesPeriodView = function (kind) {
    if (kind !== "daily" && kind !== "weekly") return basePeriod.apply(this, arguments);
    const saved = PENDING, charts = [];
    PENDING = charts;
    let out;
    try { out = basePeriod.apply(this, arguments); } finally { PENDING = saved; }
    const kpi = safe(() => kpiBlock(kind, PERIOD.key));
    const am = safe(() => amBlock(kind, PERIOD.key));
    const chan = safe(() => channelDaily(PERIOD.key));
    return kpi + charts.join("") + chan + am + out;
  };
  // A chart block for a list of items ({name, cur}), placed above a table. Used by the Area manager table.
  function topChart(items, title) { return `<section class="block dc-block"><h2>${esc(title)}</h2>${columnChart(items)}</section>`; }
  // Key figures on top of the Daily and Weekly views: net sales, transactions, average order and discount, against LW.
  // Transactions and average order read the field names the page's metrics() uses; a missing field shows a dash.
  const rupee = v => (v === null || v === undefined || !Number.isFinite(v) ? "—" : "₹" + num(Math.round(v)));
  const pts = (a, b) => (Number.isFinite(a) && Number.isFinite(b) ? ((a - b) >= 0 ? "▲ " : "▼ ") + Math.abs(a - b).toFixed(1) + " pts" : "—");
  function kpiStyle() {
    if (typeof document === "undefined" || !document.getElementById || document.getElementById("dc-kpi-style")) return;
    const st = document.createElement("style");
    st.id = "dc-kpi-style";
    st.textContent = ".dc-kpi-row{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px}" +
      ".dc-kpi{border:1px solid var(--line);border-radius:12px;padding:12px 14px;background:var(--surface)}" +
      ".dc-kl{font-size:12px;color:var(--ink-2)}.dc-kv{font-size:22px;font-weight:700;color:var(--ink);margin-top:4px}" +
      ".dc-kc{font-size:12px;color:var(--ink-2);margin-top:2px}" +
      "@media (max-width:760px){.dc-kpi-row{grid-template-columns:repeat(2,minmax(0,1fr))}}";
    document.head.appendChild(st);
  }
  function kpiBlock(kind, key) {
    kpiStyle();
    const w = sumWins(kind, key), rows = baseSales();
    const c = metrics(aggFor(rows, w.cur[0], w.cur[1], salesPass)), p = metrics(aggFor(rows, w.prev[0], w.prev[1], salesPass));
    const txn = m => (m.txn !== undefined ? m.txn : m.orders);
    const aov = m => (txn(m) ? m.net / txn(m) : null);
    const grow = (a, b) => dlt(rel(a, b), "%", true);
    const card = (label, value, cmp) =>
      `<div class="dc-kpi"><div class="dc-kl">${label}</div><div class="dc-kv">${value}</div><div class="dc-kc">vs LW ${cmp}</div></div>`;
    const when = kind === "weekly" ? "this week" : "today";
    return `<section class="block dc-kpis"><h2>Key figures: net ${when}, against LW</h2><div class="dc-kpi-row">` +
      card("Net sales", money(c.net), grow(c.net, p.net)) +
      card("Transactions", num(txn(c)), grow(txn(c), txn(p))) +
      card("Average order", rupee(aov(c)), grow(aov(c), aov(p))) +
      card("Discount %", c.discPct.toFixed(1) + "%", pts(c.discPct, p.discPct)) +
      `</div></section>`;
  }
  window.FB_DIM_CHARTS = { dimBlock, amBlock, rcaBlock, money, topChart, kpiBlock, channelDaily };
})();
