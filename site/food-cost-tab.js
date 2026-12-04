/* Food Cost tab (Sales tab). Food cost per store and month, from data/food_cost_monthly.json.gz (the costs of the monthly food
   cost files). Net sales are the dashboard's own net sales for the same store and month, so they match the rest of the
   dashboard. One filter row here: AM, Period and Metric. Region, store name and COCO/FOFO come from the filters at the top of
   the page; brand, source and session do not apply to food cost. Base food cost is 35% of net sales. Each month is shown on
   its own, with its change against the month before. */
(function () {
  if (typeof salesPeriodView !== "function") return;
  const FCT_METRICS = [["ideal", "Ideal food cost"], ["actual", "Actual food cost"], ["shrink", "Shrinkage cost"], ["variance", "Variance cost"]];
  const FCT_PERIODS = [["LM", 1], ["L2M", 2], ["L3M", 3], ["L4M", 4], ["L6M", 6]];
  const MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const FCT = { loaded: false, loading: false, error: null, data: null, f: { am: "all", period: "LM", metric: "actual" }, amOpen: new Set() };
  const MEMO = new Map();
  let DASH = null, DASH_SIZE = -1;
  const esc = s => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const num = v => (v === null || v === undefined || !isFinite(v) ? "—" : Math.round(v).toLocaleString("en-IN"));
  const rs = v => (v === null || v === undefined || !isFinite(v) ? "—" : "₹" + Math.round(v).toLocaleString("en-IN"));
  const pc = v => (v === null || v === undefined || !isFinite(v) ? "—" : v.toFixed(1) + "%");
  const pts = v => (v === null || v === undefined || !isFinite(v) ? "—" : (v >= 0 ? "+" : "−") + Math.abs(v).toFixed(1) + " pts");
  const colour = (v, badIfUp) => (v === null || v === undefined || !isFinite(v) ? "var(--ink-2)" : ((badIfUp ? v > 0 : v < 0) ? "var(--down)" : "var(--up)"));
  const keyOf = s => String(s).replace(/\s+/g, " ").trim().toLowerCase();   // the same rule as the food cost builder
  const monLabel = k => { const [y, m] = k.split("-").map(Number); return MON[m - 1] + " " + y; };
  const shiftKey = (k, by) => { const [y, m] = k.split("-").map(Number); const t = y * 12 + (m - 1) + by; return Math.floor(t / 12) + "-" + String((t % 12) + 1).padStart(2, "0"); };
  const table = (heads, rows) => `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead>` +
    `<tbody>${rows.length ? rows.join("") : `<tr><td colspan="${heads.length}" class="muted">No rows for these filters.</td></tr>`}</tbody></table></div>`;
  const base = () => (FCT.data && FCT.data.base) || 35;
  const metricName = () => (FCT_METRICS.find(x => x[0] === FCT.f.metric) || FCT_METRICS[1])[1];

  function load() {
    if (FCT.loaded || FCT.loading) return;
    FCT.loading = true;
    if (typeof loadGz !== "function") { FCT.error = "the data reader is not available"; FCT.loaded = true; FCT.loading = false; return; }
    loadGz("data/food_cost_monthly.json.gz").then(d => {
      FCT.data = d; FCT.loaded = true; FCT.loading = false; render();
    }).catch(e => {
      FCT.error = String((e && e.message) || e); FCT.loaded = true; FCT.loading = false; render();
    });
  }
  const monthKeys = () => (FCT.data && FCT.data.months ? Object.keys(FCT.data.months).sort() : []);
  function windowKeys() {
    const n = (FCT_PERIODS.find(p => p[0] === FCT.f.period) || FCT_PERIODS[0])[1];
    const ks = monthKeys();
    return ks.slice(Math.max(0, ks.length - n));
  }
  // The dashboard's net sales of every store, by month (rupees). These are the figures the rest of the dashboard shows.
  const monthOfDay = day => { const d = toDate(day); return d.getUTCFullYear() + "-" + String(d.getUTCMonth() + 1).padStart(2, "0"); };
  function dashSales() {
    if (DASH && DASH_SIZE === STORE_ROWS.size) return DASH;
    DASH = new Map(); DASH_SIZE = STORE_ROWS.size;
    for (const s of M.stores) {
      for (const r of STORE_ROWS.get(s.i) || []) {
        const k = monthOfDay(r[0]);
        let mm = DASH.get(k);
        if (!mm) { mm = new Map(); DASH.set(k, mm); }
        mm.set(s.i, (mm.get(s.i) || 0) + r[7] / 100);
      }
    }
    return DASH;
  }
  // The food cost rows of a month, one per dashboard store: the costs of the store's food cost rows, and the dashboard's sales.
  // A store with no dashboard sales in the month is left out; a store listed twice has its costs added, its sales counted once.
  function monthRows(key) {
    const data = FCT.data.months[key];
    if (!data) return null;
    const byName = new Map(M.stores.map(s => [keyOf(s.name), s]));
    const dash = dashSales().get(key) || new Map();
    const perStore = new Map();
    for (const r of data.stores || []) {
      const s = byName.get(keyOf(r.name));
      if (!s) continue;
      const sales = dash.get(s.i) || 0;
      if (!sales) continue;
      let x = perStore.get(s.i);
      if (!x) { x = { s, key, sales, foodSales: 0, ideal: 0, audit: 0, shrink: 0, actual: 0, variance: 0 }; perStore.set(s.i, x); }
      x.foodSales += r.sales || 0;
      x.ideal += r.ideal || 0; x.audit += r.audit || 0; x.shrink += r.shrink || 0; x.actual += r.actual || 0; x.variance += r.variance || 0;
    }
    return [...perStore.values()];
  }
  // The filters: the AM here; region, store name and COCO/FOFO from the page's filters at the top.
  function passes(s, am) {
    const a = am === undefined ? FCT.f.am : am;
    if (a !== "all" && s.a !== +a) return false;
    if (typeof S !== "undefined") {
      if (S.region !== "all" && s.region !== M.regions[+S.region]) return false;
      if (S.store !== "all" && s.i !== +S.store) return false;
      if (S.type !== "all" && s.type !== (M.types || M.storeTypes || [])[+S.type]) return false;
    }
    return true;
  }
  function rowsOf(k) {
    if (!MEMO.has(k)) MEMO.set(k, (monthRows(k) || []).filter(x => passes(x.s)));
    return MEMO.get(k);
  }
  function agg(rows) {
    const t = { stores: 0, sales: 0, foodSales: 0, ideal: 0, actual: 0, shrink: 0, variance: 0, above: 0, costAbove: 0 };
    for (const x of rows) {
      t.stores++; t.sales += x.sales; t.foodSales += x.foodSales;
      t.ideal += x.ideal; t.actual += x.actual; t.shrink += x.shrink; t.variance += x.variance;
      const lim = (base() / 100) * x.sales;
      if (x.actual > lim) { t.above++; t.costAbove += x.actual - lim; }
    }
    return t;
  }
  const val = (t, m) => (m === "ideal" ? t.ideal : m === "actual" ? t.actual : m === "shrink" ? t.shrink : t.variance);
  const share = (t, m) => (t.sales ? (val(t, m) / t.sales) * 100 : null);

  // The sales check: the food cost file's sales against the dashboard's, for the same stores and months.
  function salesCheck(keys) {
    let food = 0, dash = 0;
    for (const k of keys) for (const x of rowsOf(k)) { food += x.foodSales; dash += x.sales; }
    const d = food - dash;
    return `<p class="sub">Sales check: the food cost file has ${rs(food)} of sales for these stores and months; the dashboard has ${rs(dash)}. ` +
      (Math.abs(d) < 1 ? "They match." : `The difference is ${rs(d)}. The tables use the dashboard figure.`) + `</p>`;
  }
  // One row per month, with the month before the first month shown for comparison (when the data has it).
  function summary(keys) {
    const shown = [];
    if (FCT.data.months[shiftKey(keys[0], -1)]) shown.push(shiftKey(keys[0], -1));
    shown.push(...keys);
    const m = FCT.f.metric;
    const rows = shown.map((k, i) => {
      const t = agg(rowsOf(k));
      const prevK = shiftKey(k, -1);
      const sh = share(t, m);
      const psh = FCT.data.months[prevK] ? share(agg(rowsOf(prevK)), m) : null;
      const mom = sh === null || psh === null ? null : sh - psh;
      const note = i === 0 && shown.length > keys.length ? ` <span class="muted">(for comparison)</span>` : "";
      return `<tr><td>${esc(monLabel(k))}${note}</td><td>${num(t.stores)}</td><td>${rs(t.sales)}</td><td>${rs(val(t, m))}</td>` +
        `<td>${pc(sh)}</td><td style="color:${colour(mom, true)}">${pts(mom)}</td><td>${t.above} of ${t.stores}</td><td>${rs(t.costAbove)}</td></tr>`;
    });
    return table(["Month", "Stores", "Net sales", metricName(), "Metric %", "Change vs previous month", "Stores above base", "Cost above base"], rows);
  }
  // A group table (region, or AM with its stores under it when opened): the metric % for each month, and the change against
  // the month before, for each month.
  function groupTable(keys, keyFn, nameOf, label, drill) {
    const latest = keys[keys.length - 1];
    const groups = new Map();
    for (const k of keys) for (const x of rowsOf(k)) {
      const gk = keyFn(x.s);
      if (!groups.has(gk)) groups.set(gk, { gk, stores: new Set(), sales: 0 });
      groups.get(gk).stores.add(x.s.i);
    }
    for (const g of groups.values()) g.sales = agg(rowsOf(latest).filter(x => keyFn(x.s) === g.gk)).sales;
    const m = FCT.f.metric;
    const pick = (k, gk) => agg(rowsOf(k).filter(x => keyFn(x.s) === gk));
    const rows = [];
    for (const g of [...groups.values()].sort((p, q) => q.sales - p.sales)) {
      const open = drill && FCT.amOpen.has(String(g.gk));
      const cur = keys.map(k => share(pick(k, g.gk), m));
      const moms = keys.map(k => { const c = share(pick(k, g.gk), m), p = FCT.data.months[shiftKey(k, -1)] ? share(pick(shiftKey(k, -1), g.gk), m) : null; return c === null || p === null ? null : c - p; });
      const label0 = drill ? `<button data-fc-am="${g.gk}">${open ? "▾" : "▸"} ${esc(nameOf(g.gk))}</button>` : esc(nameOf(g.gk));
      rows.push(`<tr class="ins-am"><td>${label0}</td><td>${num(g.stores.size)}</td>` + cur.map(v => `<td>${pc(v)}</td>`).join("") +
        moms.map(v => `<td style="color:${colour(v, true)}">${pts(v)}</td>`).join("") + `</tr>`);
      if (open) {
        const storeIds = [...g.stores].sort((a, b) => a - b);
        for (const i of storeIds) {
          const st = M.stores.find(s => s.i === i);
          const sc = keys.map(k => share(agg(rowsOf(k).filter(x => x.s.i === i)), m));
          rows.push(`<tr class="ins-st"><td>${esc(st ? st.name : "Store " + i)}</td><td>1</td>` + sc.map(v => `<td>${pc(v)}</td>`).join("") +
            keys.map((k, j) => `<td style="color:${colour(sc[j] === null || j === 0 ? null : sc[j] - sc[j - 1], true)}">${j === 0 ? "—" : pts(sc[j] === null || sc[j - 1] === null ? null : sc[j] - sc[j - 1])}</td>`).join("") + `</tr>`);
        }
      }
    }
    const heads = [label, "Stores"].concat(keys.map(k => `${esc(monLabel(k))} ${esc(metricName())}`), keys.map(k => `${esc(monLabel(k))} change`));
    return table(heads, rows);
  }
  function brokeTable(keys) {
    const latest = keys[keys.length - 1], prevK = shiftKey(latest, -1);
    const prev = FCT.data.months[prevK] ? rowsOf(prevK) : [];
    const lim = base() / 100;
    const rows = rowsOf(latest).filter(x => x.actual > lim * x.sales).map(x => ({ x, cost: x.actual - lim * x.sales })).sort((p, q) => q.cost - p.cost);
    const html = rows.map(({ x, cost }) => {
      const pr = prev.find(p => p.s.i === x.s.i);
      const a = (x.actual / x.sales) * 100, pa = pr ? (pr.actual / pr.sales) * 100 : null;
      return `<tr><td>${esc(x.s.name)}</td><td>${esc((M.ams || [])[x.s.a] || "Unassigned")}</td><td>${esc(x.s.region || "")}</td>` +
        `<td>${rs(x.sales)}</td><td>${pc(share(x, FCT.f.metric))}</td><td>${pc(a)}</td>` +
        `<td style="color:var(--down)">${pts(a - base())}</td><td>${rs(cost)}</td><td>${pc(pa)}</td>` +
        `<td style="color:${colour(pa === null ? null : a - pa, true)}">${pts(pa === null ? null : a - pa)}</td></tr>`;
    });
    return table(["Store", "AM", "Region", "Net sales", metricName() + " %", "Actual %", "Vs base", "Cost above base", "Actual % previous month", "Change"], html);
  }
  function bar() {
    const f = FCT.f;
    const sel = (key, label, opts, cur) => `<label class="mt-f"><span class="muted">${label}</span><select data-fc="${key}">` +
      `<option value="all"${cur === "all" ? " selected" : ""}>All</option>` +
      opts.map(([v, l]) => `<option value="${v}"${String(cur) === String(v) ? " selected" : ""}>${esc(l)}</option>`).join("") + `</select></label>`;
    return `<div class="smm-bar"><div class="smm-row">` +
      sel("am", "AM", (M.ams || []).map((a, i) => [i, a]), f.am) +
      `<label class="mt-f"><span class="muted">Period</span><select data-fc="period">` +
      FCT_PERIODS.map(([v]) => `<option value="${v}"${f.period === v ? " selected" : ""}>${v}</option>`).join("") + `</select></label>` +
      `<label class="mt-f"><span class="muted">Metric</span><select data-fc="metric">` +
      FCT_METRICS.map(([v, l]) => `<option value="${v}"${f.metric === v ? " selected" : ""}>${l}</option>`).join("") + `</select></label>` +
      `</div></div>`;
  }
  function message(text) { return `<section class="block"><h2>Food Cost</h2><p class="muted">${esc(text)}</p></section>`; }

  function view() {
    load();
    MEMO.clear();
    if (!FCT.loaded) return message("Loading the food cost data.");
    if (FCT.error || !FCT.data) return message(`The food cost data is not in this site yet (${FCT.error || "no file"}). It is built from the monthly food cost files in the Drive folder by the food cost step of the pipeline, and copied into the site with the other data.`);
    if (typeof STORE_ROWS === "undefined" || !STORE_ROWS || STORE_ROWS.size === 0) return message("Loading the store sales.");
    const keys = windowKeys();
    if (!keys.length) return message("No food cost months in the data yet.");
    return bar() +
      `<section class="block"><h2>Food cost: ${esc(FCT.f.period)}, ${esc(monLabel(keys[0]))} to ${esc(monLabel(keys[keys.length - 1]))}</h2>` +
      `<p class="sub">Base food cost ${base()}% of net sales. Region, store name and COCO/FOFO follow the filters at the top of the page.</p>` +
      salesCheck(keys) + summary(keys) + `</section>` +
      `<section class="block"><h2>Region level</h2>${groupTable(keys, s => s.region, k => k || "Unmapped", "Region", false)}</section>` +
      `<section class="block"><h2>AM level, and AM + store level</h2><p class="sub">Click an area manager to see its stores.</p>` +
      `${groupTable(keys, s => s.a, k => (M.ams || [])[k] || "Unassigned", "Area manager", true)}</section>` +
      `<section class="block"><h2>Stores above the ${base()}% base in ${esc(monLabel(keys[keys.length - 1]))}</h2>` +
      `<p class="sub">Largest cost above the base first. The last columns compare with the month before.</p>${brokeTable(keys)}</section>`;
  }
  // The Monthly Presentation's summary: the latest month, under the page's filters and the AM filter it is given.
  function summaryHtml(f) {
    load();
    if (!FCT.loaded) return `<p class="muted">Loading the food cost data.</p>`;
    if (FCT.error || !FCT.data) return `<p class="muted">Food cost is not in this site yet. The Food Cost tab shows it once the monthly food cost data is added.</p>`;
    const keys = monthKeys().slice(-1);
    if (!keys.length) return `<p class="muted">No food cost months in the data yet.</p>`;
    const latest = keys[0];
    const rows = (monthRows(latest) || []).filter(x => passes(x.s, f && f.am !== undefined ? f.am : "all"));
    const t = agg(rows);
    const p = v => (t.sales ? (v / t.sales) * 100 : null);
    return `<p class="sub">Latest month: ${esc(monLabel(latest))}. Base ${base()}%. The Food Cost tab has the detail by region, AM and store.</p>` +
      table(["Month", "Net sales", "Ideal %", "Actual %", "Shrinkage %", "Variance %", "Stores above base"], [
        `<tr><td>${esc(monLabel(latest))}</td><td>${rs(t.sales)}</td><td>${pc(p(t.ideal))}</td>` +
        `<td style="color:${colour(p(t.actual) - base(), true)}">${pc(p(t.actual))}</td><td>${pc(p(t.shrink))}</td><td>${pc(p(t.variance))}</td>` +
        `<td>${t.above} of ${t.stores}</td></tr>`]);
  }

  // The filters: AM, period and metric. Each change redraws the tab.
  document.addEventListener("change", e => {
    const t = e.target;
    if (!t || !t.dataset || t.dataset.fc === undefined) return;
    const k = t.dataset.fc;
    if (k === "am") FCT.f.am = t.value;
    else if (k === "period") FCT.f.period = t.value;
    else if (k === "metric") FCT.f.metric = t.value;
    render();
  });
  document.addEventListener("click", e => {
    const b = e.target && e.target.closest ? e.target.closest("[data-fc-am]") : null;
    if (!b) return;
    const a = b.getAttribute("data-fc-am");
    if (FCT.amOpen.has(a)) FCT.amOpen.delete(a); else FCT.amOpen.add(a);
    render();
  });

  const fctBase = salesPeriodView;
  salesPeriodView = function (kind) {
    if (kind === "foodcost") return view();
    return fctBase(kind);
  };
  if (typeof SUBS !== "undefined" && SUBS.sales && !SUBS.sales.some(x => x[0] === "foodcost")) {
    let at = SUBS.sales.findIndex(x => x[0] === "monthlypres");
    at = at >= 0 ? at + 1 : SUBS.sales.length;
    SUBS.sales.splice(at, 0, ["foodcost", "Food Cost"]);
  }
  window.FB_FCT = { FCT, load, view, summaryHtml, monthRows, agg, windowKeys, FCT_METRICS, FCT_PERIODS };
})();
