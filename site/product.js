/* Product Level (Sales tab): the closed item lines of the last 62 days, by store, brand, region, store type, source,
   category and item. The data is data/product_items.csv.gz (the days, cut to the login's stores).
   Measures: Net sales, Orders, Dis % (discount / gross), Discount, AOV (net / orders). Orders counts the distinct orders
   with the product. Each product opens to its categories. The columns are the chosen dimension: Brand, Source, Region or Store. */
(function () {
  "use strict";
  const PL_DAY = 86400000, PL_EPOCH = Date.UTC(2025, 0, 1), PL_MAX_COLS = 12;
  const PL = { rows: null, loading: false, error: null, brand: "all", region: "all", type: "all", store: "all", am: "all",
               metric: "net", pivot: "brand", from: null, to: null, open: new Set() };
  const PL_METRICS = [["net", "Net sales"], ["orders", "Orders"], ["dispct", "Dis %"], ["discount", "Discount"], ["aov", "AOV"]];
  const PL_PIVOTS = [["brand", "Brand"], ["src", "Source"], ["region", "Region"], ["branch", "Store"]];
  const plEsc = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;", "'": "&#39;" }[c]));
  const plDayOf = iso => { const p = String(iso || "").split("-").map(Number); return Math.round((Date.UTC(p[0], p[1] - 1, p[2]) - PL_EPOCH) / PL_DAY); };
  const plIsoOf = day => new Date(PL_EPOCH + day * PL_DAY).toISOString().slice(0, 10);
  const plZero = () => ({ orders: 0, qty: 0, gross: 0, disc: 0, net: 0 });
  const plAdd = (x, r) => { x.orders += r.orders; x.qty += r.qty; x.gross += r.gross; x.disc += r.disc; x.net += r.net; return x; };
  const plNum = v => Math.round(v).toLocaleString("en-IN");

  // CSV: a quoted field may hold commas and line breaks.
  function plParseCsv(text) {
    const rows = []; let row = [], field = "", q = false;
    for (let i = 0; i < text.length; i++) {
      const c = text[i];
      if (q) { if (c === "\"") { if (text[i + 1] === "\"") { field += "\""; i++; } else q = false; } else field += c; }
      else if (c === "\"") q = true;
      else if (c === ",") { row.push(field); field = ""; }
      else if (c === "\n" || c === "\r") { if (c === "\r" && text[i + 1] === "\n") i++; row.push(field); rows.push(row); row = []; field = ""; }
      else field += c;
    }
    if (field.length || row.length) { row.push(field); rows.push(row); }
    const head = (rows.shift() || []).map(h => h.trim());
    return rows.filter(r => r.length > 1).map(r => Object.fromEntries(head.map((h, i) => [h, r[i] === undefined ? "" : r[i]])));
  }
  // The area manager of a store, from the page's store list.
  function plAmOfMaker() {
    const byName = new Map(((typeof M !== "undefined" && M && M.stores) || []).map(s => [s.name, s]));
    return name => {
      const st = byName.get(name);
      return st && M.ams && M.ams[st.a] !== undefined ? M.ams[st.a] : "Unassigned";
    };
  }
  // The file's rows as the tab uses them (Date becomes a day number; dims as names; the area manager from the store).
  function plRowsFrom(objs, amOf) {
    const am = amOf || plAmOfMaker();
    return objs.map(o => ({ day: plDayOf(o.Date), branch: o.Branch, brand: o.Brand, region: o.Region, type: o["Store Type"],
      src: o.Source, cat: o.Category, item: o.Item, am: am(o.Branch), orders: +o.Orders || 0, qty: +o.Qty || 0,
      gross: +o.Gross || 0, disc: +o.Discount || 0, net: +o.Net || 0 }))
      .filter(r => !isNaN(r.day));
  }
  function plPass(r, s, from, to) {
    if (r.day < from || r.day > to) return false;
    if (s.brand !== "all" && r.brand !== s.brand) return false;
    if (s.region !== "all" && r.region !== s.region) return false;
    if (s.type !== "all" && r.type !== s.type) return false;
    if (s.store !== "all" && r.branch !== s.store) return false;
    if (s.am !== "all" && r.am !== s.am) return false;
    return true;
  }
  // The measure of a sum: Net sales, Orders, Dis % (discount over gross), Discount, AOV (net over orders).
  function plValue(x, metric) {
    if (!x) return null;
    if (metric === "net") return x.net;
    if (metric === "orders") return x.orders;
    if (metric === "dispct") return x.gross ? (x.disc / x.gross) * 100 : null;
    if (metric === "discount") return x.disc;
    if (metric === "aov") return x.orders ? x.net / x.orders : null;
    return null;
  }
  // Growth against the previous period of the same length: a percentage, or points for Dis %.
  function plGrowthText(metric, cur, prev) {
    if (cur === null || prev === null || prev === undefined) return "—";
    if (metric === "dispct") return (cur - prev >= 0 ? "+" : "") + (cur - prev).toFixed(2) + " pts";
    if (!prev) return "—";
    const g = (cur / prev - 1) * 100;
    return (g >= 0 ? "+" : "") + g.toFixed(1) + "%";
  }
  const plFmt = (metric, v) => {
    if (v === null || v === undefined || isNaN(v)) return "—";
    if (metric === "dispct") return v.toFixed(2) + "%";
    if (metric === "orders") return plNum(v);
    return "₹" + plNum(v);
  };
  const pivotValue = pivot => r => (pivot === "brand" ? r.brand : pivot === "src" ? r.src : pivot === "region" ? r.region : r.branch);

  // The table: products (sorted by the measure), each with its categories and the columns of the pivot.
  // The table: categories (sorted by the measure), each with its products, and the columns of the pivot.
  // The days moved back for each comparison: 1 day (DoD), 7 days (LW), 14 days (L2W), and the same days of the previous
  // month (MoM). Growth % is still against the previous period of the same length.
  const PL_WINDOWS = ["dod", "lw", "l2w", "mom"];
  function plShiftMonths(s, months) {
    const shift = day => {
      const [y, m, d] = plIsoOf(day).split("-").map(Number);
      const first = new Date(Date.UTC(y, m - 1 + months, 1));
      const last = new Date(Date.UTC(first.getUTCFullYear(), first.getUTCMonth() + 1, 0)).getUTCDate();
      const iso = new Date(Date.UTC(first.getUTCFullYear(), first.getUTCMonth(), Math.min(d, last))).toISOString().slice(0, 10);
      return plDayOf(iso);
    };
    return { from: shift(s.from), to: shift(s.to) };
  }
  function plWindows(s) {
    const len = s.to - s.from + 1;
    return {
      prev: { from: s.from - len, to: s.from - 1 },
      dod: { from: s.from - 1, to: s.to - 1 },
      lw: { from: s.from - 7, to: s.to - 7 },
      l2w: { from: s.from - 14, to: s.to - 14 },
      mom: plShiftMonths(s, -1)
    };
  }
  function plModel(rows, s) {
    const W = plWindows(s);
    const pv = pivotValue(s.pivot);
    const total = plZero(), prev = plZero(), colTot = new Map(), cats = new Map();
    const prevCat = new Map(), prevCI = new Map();
    const winTot = {}, winCat = {}, winCI = {};
    for (const w of PL_WINDOWS) { winTot[w] = plZero(); winCat[w] = new Map(); winCI[w] = new Map(); }
    for (const r of rows) {
      const ck = r.cat + "\u0001" + r.item;
      if (plPass(r, s, W.prev.from, W.prev.to)) {
        plAdd(prev, r);
        prevCat.set(r.cat, plAdd(prevCat.get(r.cat) || plZero(), r));
        prevCI.set(ck, plAdd(prevCI.get(ck) || plZero(), r));
      }
      for (const w of PL_WINDOWS) {
        if (!plPass(r, s, W[w].from, W[w].to)) continue;
        plAdd(winTot[w], r);
        winCat[w].set(r.cat, plAdd(winCat[w].get(r.cat) || plZero(), r));
        winCI[w].set(ck, plAdd(winCI[w].get(ck) || plZero(), r));
      }
      if (!plPass(r, s, s.from, s.to)) continue;
      plAdd(total, r);
      const v = pv(r);
      colTot.set(v, plAdd(colTot.get(v) || plZero(), r));
      let c = cats.get(r.cat);
      if (!c) { c = { name: r.cat, x: plZero(), cols: new Map(), items: new Map() }; cats.set(r.cat, c); }
      plAdd(c.x, r);
      c.cols.set(v, plAdd(c.cols.get(v) || plZero(), r));
      let it = c.items.get(r.item);
      if (!it) { it = { name: r.item, x: plZero(), cols: new Map() }; c.items.set(r.item, it); }
      plAdd(it.x, r);
      it.cols.set(v, plAdd(it.cols.get(v) || plZero(), r));
    }
    const ordered = [...colTot.entries()].sort((a, b) => b[1].net - a[1].net).map(e => e[0]);
    const shown = ordered.slice(0, PL_MAX_COLS);
    const colOf = v => (shown.includes(v) ? v : "Others");
    const columns = ordered.length > PL_MAX_COLS ? [...shown, "Others"] : shown;
    const fold = m => { const out = new Map(); for (const [v, x] of m) { const k = colOf(v); out.set(k, plAdd(out.get(k) || plZero(), x)); } return out; };
    const byMeasure = (a, b) => (plValue(b.x, s.metric) ?? -Infinity) - (plValue(a.x, s.metric) ?? -Infinity);
    const winOf = (maps, key) => { const out = {}; for (const w of PL_WINDOWS) out[w] = maps[w].get(key) || plZero(); return out; };
    const totalWin = {}; for (const w of PL_WINDOWS) totalWin[w] = winTot[w];
    const categories = [...cats.values()].map(c => ({
      name: c.name, x: c.x, prev: prevCat.get(c.name) || plZero(), cols: fold(c.cols), win: winOf(winCat, c.name),
      items: [...c.items.values()].map(it => ({ name: it.name, x: it.x, cols: fold(it.cols),
                                               prev: prevCI.get(c.name + "\u0001" + it.name) || plZero(),
                                               win: winOf(winCI, c.name + "\u0001" + it.name) })).sort(byMeasure)
    })).sort(byMeasure);
    return { columns, categories, total, prev, colTotals: fold(colTot), totalWin };
  }

  function plRender(s) {
    if (PL.error) return `<section class="block"><h2>Product Level</h2><p class="muted">${plEsc(PL.error)}</p></section>`;
    if (!PL.rows) return `<section class="block"><h2>Product Level</h2><p class="muted">Loading the product sales.</p></section>`;
    const pick = (key, label, list) => `<label class="mt-f"><span class="muted">${label}</span><select data-pl="${key}">` +
      `<option value="all">All</option>${list.map(v => `<option value="${plEsc(v)}"${s[key] === v ? " selected" : ""}>${plEsc(v)}</option>`).join("")}</select></label>`;
    const uniq = k => [...new Set(PL.rows.map(r => r[k]))].filter(Boolean).sort();
    const bar = [pick("brand", "Brand", uniq("brand")), pick("region", "Region", uniq("region")), pick("type", "Store type", uniq("type")),
                 pick("store", "Store name", uniq("branch")), pick("am", "Area manager", uniq("am"))].join("");
    const dates = `<label class="mt-f"><span class="muted">From</span><input type="date" data-pl="from" value="${plIsoOf(s.from)}"></label>` +
                  `<label class="mt-f"><span class="muted">To</span><input type="date" data-pl="to" value="${plIsoOf(s.to)}"></label>`;
    const metricSel = `<label class="mt-f"><span class="muted">Measure</span><select data-pl="metric">` +
      PL_METRICS.map(([v, l]) => `<option value="${v}"${s.metric === v ? " selected" : ""}>${l}</option>`).join("") + `</select></label>`;
    const pivotSel = `<label class="mt-f"><span class="muted">Columns</span><select data-pl="pivot">` +
      PL_PIVOTS.map(([v, l]) => `<option value="${v}"${s.pivot === v ? " selected" : ""}>${l}</option>`).join("") + `</select></label>`;
    const m = plModel(PL.rows, s);
    const len = s.to - s.from + 1;
    let dmin = Infinity, dmax = -Infinity;
    for (const r of PL.rows) { if (r.day < dmin) dmin = r.day; if (r.day > dmax) dmax = r.day; }
    const cover = PL.rows.length ? `<p class="muted">Product data covers ${plIsoOf(dmin)} to ${plIsoOf(dmax)}.</p>` : "";
    const prevNote = m.prev.net === 0 ? `<p class="muted">No sales in the previous period (${plIsoOf(s.from - len)} to ${plIsoOf(s.from - 1)}), so the growth shows a dash.</p>` : "";
    if (!PL.src) PL.src = new Set();
    const val = x => plValue(x, s.metric);
    const g = (x, p) => plGrowthText(s.metric, val(x), val(p));
    // The share of net sales (the period's total) of a category, or of the category a product sits under.
    const shareText = x => (m.total.net ? ((x.net / m.total.net) * 100).toFixed(1) + "%" : "—");
    const growthCells = node => PL_WINDOWS.map(w => `<td>${g(node.x, node.win[w])}</td>`).join("");
    const attrs = (cat, item, col) => `data-pl-cat="${plEsc(cat)}" data-pl-item="${plEsc(item)}" data-pl-col="${plEsc(col)}" class="pl-click"`;
    const valueCell = (x, cat, item, col) => `<td ${attrs(cat, item, col)}>${plFmt(s.metric, val(x.cols.get(col) || plZero()))}</td>`;
    const panelsFor = (cat, item) => [...PL.src].map(k => k.split("\u0001"))
      .filter(p => p[0] === cat && p[1] === item)
      .map(p => `<tr class="ins-st"><td colspan="${m.columns.length + 8}">${plSourcePanel(s, m, p[0], p[1], p[2])}</td></tr>`).join("");
    const measure = PL_METRICS.find(x => x[0] === s.metric)[1];
    const head = `<tr><th>Category / product</th><th>${measure}</th><th>Category sales contribution</th><th>Growth %</th><th>DoD %</th><th>LW %</th><th>L2W %</th><th>MoM %</th>` +
                 m.columns.map(c => `<th>${plEsc(c)}</th>`).join("") + `</tr>`;
    const totalRow = `<tr class="tot"><td>All categories</td><td>${plFmt(s.metric, val(m.total))}</td><td>${shareText(m.total)}</td><td>${g(m.total, m.prev)}</td>` +
                     PL_WINDOWS.map(w => `<td>${g(m.total, m.totalWin[w])}</td>`).join("") +
                     m.columns.map(c => `<td>${plFmt(s.metric, val(m.colTotals.get(c) || plZero()))}</td>`).join("") + `</tr>`;
    let body = "";
    for (const c of m.categories) {
      const open = PL.open.has(c.name);
      body += `<tr><td><button data-pl-open="${plEsc(c.name)}">${open ? "▾" : "▸"} ${plEsc(c.name || "(no category)")}</button></td>` +
              `<td>${plFmt(s.metric, val(c.x))}</td><td>${shareText(c.x)}</td><td>${g(c.x, c.prev)}</td>` + growthCells(c) +
              m.columns.map(k => valueCell(c, c.name, "", k)).join("") + `</tr>`;
      body += panelsFor(c.name, "");
      if (open) for (const it of c.items) {
        body += `<tr class="ins-st"><td><button ${attrs(c.name, it.name, "all")}>${plEsc(it.name)}</button><div class="muted" style="font-size:12px">${plEsc(c.name || "(no category)")} · ${shareText(c.x)} of sales</div></td>` +
                `<td>${plFmt(s.metric, val(it.x))}</td><td>${shareText(it.x)}</td><td>${g(it.x, it.prev)}</td>` + growthCells(it) +
                m.columns.map(k => valueCell(it, c.name, it.name, k)).join("") + `</tr>`;
        body += panelsFor(c.name, it.name);
      }
    }
    return `<section class="block"><h2>Product Level</h2>` +
      `<p class="sub">Closed sales by category. Click a category to see its products, or any value for its source-wise table. Category sales contribution is each category's share of net sales in the period. ` +
      `Growth is against the previous period of the same length. DoD, LW, L2W and MoM compare the same days moved back by 1 day, 7 days, 14 days and one month.</p>${cover}${prevNote}` +
      `<div style="display:flex;gap:12px;align-items:flex-end;overflow-x:auto;white-space:nowrap">${bar}${dates}${metricSel}${pivotSel}</div>` +
      `<div class="scroll"><table class="tbl"><thead>${head}</thead><tbody>${totalRow}${body || `<tr><td colspan="${m.columns.length + 8}" class="muted">No products for these filters.</td></tr>`}</tbody></table></div></section>`;
  }

  async function plFetch(url) {
    const res = await fetch(url, { credentials: "same-origin", cache: "no-store" });
    if (!res.ok) throw new Error(`The product sales could not be read (${res.status}). Run the Product pull and the dashboard build.`);
    return await new Response(res.body.pipeThrough(new DecompressionStream("gzip"))).text();
  }
  async function plLoad() {
    if (PL.rows || PL.loading) return;
    PL.loading = true;
    try {
      PL.rows = plRowsFrom(plParseCsv(await plFetch("data/product_items.csv.gz")));
      const last = PL.rows.reduce((mx, r) => Math.max(mx, r.day), -Infinity);
      if (PL.to === null) PL.to = last;
      if (PL.from === null) PL.from = last - 6;
    } catch (err) { PL.error = err.message; }
    PL.loading = false;
    render();
  }
  function plView() {
    setPeriodBar("product", null, null);
    if (!PL.rows && !PL.error) plLoad();
    return plRender(PL);
  }

  // Filters: each control has data-pl; a product opens with data-pl-open.
  document.addEventListener("change", e => {
    const el = e.target, k = el && el.dataset ? el.dataset.pl : null;
    if (!k) return;
    if (k === "from" || k === "to") { const d = plDayOf(el.value); if (!isNaN(d)) PL[k] = d; }
    else PL[k] = el.value;
    render();
  });
  document.addEventListener("click", e => {
    const b = e.target && e.target.closest ? e.target.closest("[data-pl-open]") : null;
    if (!b) return;
    const k = b.dataset.plOpen;
    if (PL.open.has(k)) PL.open.delete(k); else PL.open.add(k);
    render();
  });

  // The Product Level tab, added to the Sales tabs.
  if (typeof SUBS !== "undefined" && SUBS.sales && !SUBS.sales.some(x => x[0] === "product")) SUBS.sales.push(["product", "Product Level"]);
  const salesPeriodViewPl = salesPeriodView;
  salesPeriodView = function (kind) { return kind === "product" ? plView() : salesPeriodViewPl(kind); };
    // The source-wise table under a product, a category, or one of their columns: net, growth, orders, Dis %, and their change.
  function addAgg(acc, x) { for (const k of Object.keys(acc)) acc[k] += x[k] || 0; return acc; }
  function plSourcePanel(s, m, cat, item, col) {
    const len = s.to - s.from + 1, pfrom = s.from - len, pto = s.from - 1;
    const pv = pivotValue(s.pivot);
    const shown = m.columns.filter(c => c !== "Others");
    const inCol = r => col === "all" || (col === "Others" ? !shown.includes(pv(r)) : pv(r) === col);
    const bySrc = new Map();
    for (const r of PL.rows) {
      if (r.cat !== cat || (item !== "" && r.item !== item) || !inCol(r)) continue;
      const curOk = plPass(r, s, s.from, s.to), prevOk = plPass(r, s, pfrom, pto);
      if (!curOk && !prevOk) continue;
      let g = bySrc.get(r.src);
      if (!g) { g = { cur: plZero(), prev: plZero() }; bySrc.set(r.src, g); }
      if (curOk) plAdd(g.cur, r);
      if (prevOk) plAdd(g.prev, r);
    }
    const rows = [...bySrc.entries()].sort((a, b) => b[1].cur.net - a[1].cur.net);
    const tot = plZero(), totPrev = plZero();
    for (const [, g] of rows) { addAgg(tot, g.cur); addAgg(totPrev, g.prev); }
    const line = (name, c, p, bold) => `<tr${bold ? ' class="tot"' : ""}><td>${plEsc(name)}</td>` +
      `<td>${plFmt("net", c.net)}</td><td>${plGrowthText("net", c.net, p.net)}</td>` +
      `<td>${plFmt("orders", c.orders)}</td><td>${plGrowthText("orders", c.orders, p.orders)}</td>` +
      `<td>${plFmt("dispct", plValue(c, "dispct"))}</td><td>${plGrowthText("dispct", plValue(c, "dispct"), plValue(p, "dispct"))}</td></tr>`;
    const body = rows.map(([src, g]) => line(src, g.cur, g.prev, false)).join("") + line("All sources", tot, totPrev, true);
    return `<div class="live-panel"><div class="live-panel-head"><b>${plEsc(item || cat)} · ${plEsc(col === "all" ? "all columns" : col)}: by source</b></div>` +
      `<p class="sub">Growth is against the previous period of the same length.</p>` +
      `<div class="scroll"><table class="tbl"><thead><tr><th>Source</th><th>Net sales</th><th>Growth %</th><th>Orders</th>` +
      `<th>Orders growth %</th><th>Dis %</th><th>Dis change</th></tr></thead><tbody>${body}</tbody></table></div></div>`;
  }
  // A click on a product, a category, or a value opens or closes its source-wise table.
  document.addEventListener("click", e => {
    const t = e.target;
    const cell = t && t.closest ? t.closest("[data-pl-cat]") : null;
    if (!cell) return;
    if (!PL.src) PL.src = new Set();
    const k = [cell.dataset.plCat, cell.dataset.plItem || "", cell.dataset.plCol].join("\u0001");
    if (PL.src.has(k)) PL.src.delete(k); else PL.src.add(k);
    render();
  });
  window.FB_PRODUCT = { plSourcePanel, plFmt, PL, PL_MAX_COLS, plParseCsv, plRowsFrom, plModel, plPass, plValue, plGrowthText, plRender, plLoad, plDayOf, plIsoOf };
})();
