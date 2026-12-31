/* ============ By area manager: every sales tab, Live, Rating, and KPT and O2D ============
   Each tab gets a "By area manager" table. Each area manager's stores are added up with the same filters.
   The area manager for each store comes from the User Access tab (AM Name).
   The store view has no area manager split. Loaded after spikes.js, live.js, ratings.js, products.js and kpt.js. */
const amAdd = (x, y) => { const r = Object.assign({}, x); for (const k of Object.keys(y)) r[k] = (r[k] || 0) + y[k]; return r; };
const escA = t => String(t).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const amName = k => (M.ams && M.ams[k]) || "Unassigned";
let AM_OF_STORE = null;
function amOfStore(i) {
  if (!AM_OF_STORE) AM_OF_STORE = new Map(M.stores.map(s => [s.i, s.a || 0]));
  return AM_OF_STORE.get(i) || 0;
}

// One table: this period against the period it is compared with. Each map is keyed by area manager.
function amTableFromMaps(ca, cb, c, p, note) {
  const sumAll = m => [...m.values()].reduce((acc, a) => amAdd(acc, a), Object.assign({}, EMPTY_A));
  const keys = [...new Set([...ca.keys(), ...cb.keys()])]
    .filter(k => (ca.get(k) || EMPTY_A).net || (cb.get(k) || EMPTY_A).net)
    .sort((x, y) => (ca.get(y) || EMPTY_A).net - (ca.get(x) || EMPTY_A).net);
  const gr = (a, b) => (b ? dlt(rel(a, b), "%", true) : "—");
  const line = (label, a, b, cls) => {
    const am = metrics(a), bm = metrics(b);
    return `<tr class="${cls || ""}"><td>${escA(label)}</td><td>${num(am.net)}</td><td>${num(bm.net)}</td><td>${gr(am.net, bm.net)}</td>` +
      `<td>${num(am.txn)}</td><td>${num(bm.txn)}</td><td>${gr(am.txn, bm.txn)}</td>` +
      `<td>${am.discPct.toFixed(1)}%</td><td>${bm.discPct.toFixed(1)}%</td><td>${dlt(pts(am.discPct, bm.discPct), " pts", false)}</td></tr>`;
  };
  const body = line("Total", sumAll(ca), sumAll(cb), "tot") +
    keys.map(k => line(amName(k), ca.get(k) || EMPTY_A, cb.get(k) || EMPTY_A)).join("");
  return `<section class="block"><h2>By area manager</h2><p class="sub">${note}</p>` +
    `<div class="scroll"><table class="tbl"><thead><tr><th>Area manager</th><th>${c} net</th><th>${p} net</th><th>Growth</th>` +
    `<th>${c} orders</th><th>${p} orders</th><th>Growth</th><th>${c} Dis %</th><th>${p} Dis %</th><th>Dis change</th></tr></thead>` +
    `<tbody>${body}</tbody></table></div></section>`;
}

// Sales tabs: the sales rows already carry the area manager in their second column.
function amByWins(rows, wins, pass) {
  const out = new Map();
  for (const w of wins) {
    for (const [k, a] of aggByDim(rows, w[0], w[1], 1, pass)) {
      out.set(k, out.has(k) ? amAdd(out.get(k), a) : Object.assign({}, a));
    }
  }
  return out;
}
function amSalesBlock(curWins, prevWins, c, p, note) {
  const rows = baseSales();
  return amTableFromMaps(amByWins(rows, curWins, salesPass), amByWins(rows, prevWins, salesPass), c, p, note);
}
function amPeriodWins(kind) {
  if (kind === "mtd") {
    const last = Math.min(M.last_day, yesterdayIdx());
    const cm = monthKeyOfDay(last);
    const span = last - monStart(cm);
    const pm = cm - 1;
    return { cur: [[monStart(cm), last]], prev: [[monStart(pm), Math.min(monStart(pm) + span, monEnd(pm))]],
             c: "Month to date", p: "Same days last month", note: "Month to date, 1st to yesterday, with each area manager's stores." };
  }
  const keys = periodKeys(kind);
  if (!keys.length) return null;
  const key = S.sel !== null && keys.includes(S.sel) ? S.sel : keys[keys.length - 1];
  const w = sumWins(kind, key);
  return { cur: [w.cur], prev: [w.prev], c: w.c, p: w.p, note: "Each area manager's stores, with the filters above." };
}
const salesPeriodViewAm = salesPeriodView;
salesPeriodView = function (kind) {
  const base = salesPeriodViewAm(kind);
  if (!["daily", "weekly", "monthly", "mtd"].includes(kind) || S.store !== "all") return base;
  const w = amPeriodWins(kind);
  return w ? base + amSalesBlock(w.cur, w.prev, w.c, w.p, w.note) : base;
};
const spikeBlockAm = spikeBlock;
spikeBlock = function () {
  const base = spikeBlockAm();
  if (S.store !== "all") return base;
  const events = spEvents(SP.year, SP.month);
  if (!events.length) return base;
  const g = spGroup(events, SP.year, spAvail(), baseSales());
  return base + amSalesBlock(g.curWins, g.prevWins, String(SP.year), String(SP.year - 1),
    `Spike days in ${spMonthName(SP.month)} ${SP.year}, with the same festivals last year.`);
};

// Live: complete hours, from the hourly rows, grouped by the area manager of each store.
function amFromStoreMap(m) {
  const out = new Map();
  for (const [st, a] of m) {
    const k = amOfStore(st);
    out.set(k, out.has(k) ? amAdd(out.get(k), a) : Object.assign({}, a));
  }
  return out;
}
// Live: the area manager table. Click an area manager to see its stores; click a store to open its brand-by-source table
// right under that store, in place. The page keeps its scroll position when a table opens or closes.
const AM_LIVE = { open: new Set(), stores: new Set() };
const amGrowth = (x, y) => (y ? dlt(rel(x, y), "%", true) : "—");
function amLiveLine(labelHtml, a, b, q, cls) {
  const am = metrics(a), bm = metrics(b), qm = metrics(q);
  return `<tr class="${cls || ""}"><td>${labelHtml}</td><td>${num(am.net)}</td><td>${num(bm.net)}</td><td>${amGrowth(am.net, bm.net)}</td><td>${num(qm.net)}</td><td>${amGrowth(am.net, qm.net)}</td>` +
    `<td>${num(am.txn)}</td><td>${num(bm.txn)}</td><td>${amGrowth(am.txn, bm.txn)}</td>` +
    `<td>${am.discPct.toFixed(1)}%</td><td>${bm.discPct.toFixed(1)}%</td><td>${dlt(pts(am.discPct, bm.discPct), " pts", false)}</td></tr>`;
}
// sa, sb: store index -> sums for today and for last week, the same complete hours. detail(st): the table under an open store.
function amLiveTable(sa, sb, s2, detail) {
  const ca = amFromStoreMap(sa), cb = amFromStoreMap(sb), cq = amFromStoreMap(s2);
  const sumAll = m => [...m.values()].reduce((acc, x) => amAdd(acc, x), Object.assign({}, EMPTY_A));
  const keys = [...new Set([...ca.keys(), ...cb.keys()])]
    .filter(k => (ca.get(k) || EMPTY_A).net || (cb.get(k) || EMPTY_A).net)
    .sort((x, y) => (ca.get(y) || EMPTY_A).net - (ca.get(x) || EMPTY_A).net);
  let body = amLiveLine("Total", sumAll(ca), sumAll(cb), sumAll(cq), "tot");
  for (const k of keys) {
    const open = AM_LIVE.open.has(String(k));
    body += amLiveLine(`<button data-live-am="${escA(k)}">${open ? "▾" : "▸"} ${escA(amName(k))}</button>`,
      ca.get(k) || EMPTY_A, cb.get(k) || EMPTY_A, cq.get(k) || EMPTY_A, "");
    if (!open) continue;
    const stores = [...new Set([...sa.keys(), ...sb.keys()])]
      .filter(st => amOfStore(st) === k && ((sa.get(st) || EMPTY_A).net || (sb.get(st) || EMPTY_A).net))
      .sort((x, y) => (sa.get(y) || EMPTY_A).net - (sa.get(x) || EMPTY_A).net);
    for (const st of stores) {
      const nm = (M.stores.find(x => x.i === st) || { name: "Store " + st }).name;
      body += amLiveLine(`<button data-live-store="${st}">${escA(nm)}</button>`, sa.get(st) || EMPTY_A, sb.get(st) || EMPTY_A, s2.get(st) || EMPTY_A, "ins-st");
      if (AM_LIVE.stores.has(st)) body += `<tr class="live-detail"><td colspan="12">${detail(st)}</td></tr>`;
    }
  }
  return body;
}
function amLiveBlock() {
  const clock = liveClock();
  if (!clock.active || clock.cut === 0) {
    return `<section class="block"><h2>By area manager</h2><p class="muted">No complete hour yet.</p></section>`;
  }
  const cut = clock.cut, day = M.live_day;
  return `<section class="block"><h2>By area manager</h2>` +
    `<p class="sub">Complete hours, 9 AM to ${hourName(cut)}. Brackets compare with last week, same hours. ` +
    `Click an area manager to see its stores, and a store to see it by brand and source.</p>` +
    `<div class="scroll"><table class="tbl"><thead><tr><th>Area manager</th><th>Today net</th><th>Last week net</th><th>Growth</th><th>L2W net</th><th>L2W %</th>` +
    `<th>Today orders</th><th>Last week orders</th><th>Growth</th><th>Today Dis %</th><th>Last week Dis %</th><th>Dis change</th></tr></thead>` +
    `<tbody>${amLiveTable(hourlyDim(day, cut, 1), hourlyDim(day - 7, cut, 1), hourlyDim(day - 14, cut, 1), st => liveStoreDetail(st, cut, day))}</tbody></table></div></section>`;
}
// One store's table: net by brand and source for today's complete hours, growth against last week's same hours.
function liveStoreDetail(i, cut, day) {
  const s = M.stores.find(x => x.i === i);
  if (!s) return "";
  const cur = new Map(), prev = new Map();
  for (const r of HOURLY) {
    if (r[1] !== i || r[7] >= cut || !hourlyPass(r)) continue;
    const m = r[0] === day ? cur : r[0] === day - 7 ? prev : null;
    if (!m) continue;
    const k = r[2] + "|" + r[5];
    const x = m.get(k) || blankA();
    addRow(x, r);
    m.set(k, x);
  }
  const srcs = M.sources.map((_, j) => j);
  const cell = (b, j) => {
    const c = cur.get(b + "|" + j) || blankA(), p = prev.get(b + "|" + j) || blankA();
    if (!c.net && !p.net) return `<td class="muted">—</td>`;
    return `<td>${num(c.net / 100)}<br><span class="muted">${amGrowth(c.net, p.net)}</span></td>`;
  };
  const body = M.brands.map((name, b) => {
    const any = srcs.some(j => cur.has(b + "|" + j) || prev.has(b + "|" + j));
    return any ? `<tr><td>${escA(name)}</td>${srcs.map(j => cell(b, j)).join("")}</tr>` : "";
  }).join("");
  const head = srcs.map(j => `<th>${escA(M.sources[j] === "In Store" ? "Offline" : M.sources[j])}</th>`).join("");
  return `<div class="live-panel"><div class="live-panel-head"><b>${escA(s.name)}: by brand and source</b> ` +
    `<button class="ghost" data-live-close="${i}">Close ×</button></div>` +
    `<p class="sub">Net ₹, complete hours 9 AM to ${hourName(cut)}. Brackets show growth against last week, same hours.</p>` +
    `<div class="scroll"><table class="tbl"><thead><tr><th>Brand</th>${head}</tr></thead>` +
    `<tbody>${body || `<tr><td colspan="${srcs.length + 1}" class="muted">No sales for this store in these hours.</td></tr>`}</tbody></table></div></div>`;
}
const salesLiveViewAm = salesLiveView;
salesLiveView = function () {
  const base = salesLiveViewAm();
  if (S.store !== "all" || typeof HOURLY === "undefined" || !HOURLY || !M.has_live) return base;
  return base + amLiveBlock();
};
// A click opens or closes an area manager, a store (its table opens under it), or a store's Close button. The page
// keeps its scroll position, so the table opens where the store was clicked.
document.addEventListener("click", e => {
  const t = e.target;
  const near = sel => (t && t.closest ? t.closest(sel) : null);
  const keepPlace = change => {
    const y = typeof window !== "undefined" && typeof window.scrollY === "number" ? window.scrollY : 0;
    change();
    render();
    if (typeof window !== "undefined" && typeof window.scrollTo === "function") window.scrollTo(0, y);
  };
  const am = near("[data-live-am]");
  if (am) {
    const k = am.getAttribute("data-live-am");
    keepPlace(() => (AM_LIVE.open.has(k) ? AM_LIVE.open.delete(k) : AM_LIVE.open.add(k)));
    return;
  }
  const st = near("[data-live-store]");
  if (st) {
    const i = +st.getAttribute("data-live-store");
    keepPlace(() => (AM_LIVE.stores.has(i) ? AM_LIVE.stores.delete(i) : AM_LIVE.stores.add(i)));
    return;
  }
  const cl = near("[data-live-close]");
  if (cl) {
    const i = +cl.getAttribute("data-live-close");
    keepPlace(() => AM_LIVE.stores.delete(i));
  }
});

// The dashboard's extra tabs (Cancellation, Product Level, TGT vs ACHD). If the page does not list their scripts, this file
// loads them, so the tabs appear without a change to the page. Each script is loaded once.
(function loadExtraTabs() {
  if (typeof document === "undefined" || !document.head || typeof document.getElementsByTagName !== "function") return;
  const names = ["cancel.js", "product.js", "target.js", "live-insights.js", "rating-feedback.js", "overall-rating.js", "exec-summary.js", "sssg-monthly.js", "food-cost-tab.js", "sales-export.js", "daily-table.js", "city.js", "product-city.js", "city-sales.js", "layout-shell.js", "dimension-charts.js", "hour-stores.js", "hour-platforms.js", "hourly-tracker.js"];
  const listed = [...document.getElementsByTagName("script")].map(s => s.getAttribute("src") || "");
  for (const name of names) {
    if (listed.some(src => src.endsWith(name))) continue;
    const s = document.createElement("script");
    s.src = name;
    s.async = false;
    s.onload = () => { if (typeof render === "function") render(); };
    document.head.appendChild(s);
  }
})();
