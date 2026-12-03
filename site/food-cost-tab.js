/* Food Cost tab (Sales tab). Monthly food cost per store, from data/food_cost_monthly.json.gz (built from the monthly food
   cost files). Filters: region, AM, store name, and the period: LM (the latest month), L2M, L3M, L4M, L6M. Each table has
   its own metric: Ideal Food Cost, Actual Food Cost, Shrinkage Cost or Variance Cost, as a share of net sales.
   Base food cost is 35% of net sales. A store whose actual food cost is above the base has broken it; the list of those
   stores is sorted by the cost above the base. The Monthly Presentation shows the latest month as a summary. */
(function () {
  if (typeof salesPeriodView !== "function") return;
  const FCT_METRICS = [["ideal", "Ideal Food Cost"], ["actual", "Actual Food Cost"], ["shrink", "Shrinkage Cost"], ["variance", "Variance Cost"]];
  const FCT_PERIODS = [["LM", 1], ["L2M", 2], ["L3M", 3], ["L4M", 4], ["L6M", 6]];
  const FCT = {
    loaded: false, loading: false, error: null, data: null,
    f: { region: "all", am: "all", store: "all", period: "LM" },
    m: { region: "actual", am: "actual", broke: "actual" },
    amOpen: new Set()
  };
  const esc = s => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const rs = v => (v === null || v === undefined || !isFinite(v) ? "—" : "₹" + Math.round(v).toLocaleString("en-IN"));
  const pc = v => (v === null || v === undefined || !isFinite(v) ? "—" : v.toFixed(1) + "%");
  const pts = v => (v === null || v === undefined || !isFinite(v) ? "—" : (v >= 0 ? "+" : "−") + Math.abs(v).toFixed(1) + " pts");
  const colour = (v, bad) => (v === null || v === undefined ? "var(--ink-2)" : (bad ? v > 0 : v <= 0) ? "var(--down)" : "var(--up)");
  const table = (heads, rows) => `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead><tbody>${rows.join("")}</tbody></table></div>`;
  const keyOf = s => String(s).trim().toLowerCase();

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
  // The months of the data, oldest first, and the months of a period (ending with the latest month).
  const monthKeys = () => (FCT.data && FCT.data.months ? Object.keys(FCT.data.months).sort() : []);
  function periodKeys(period) {
    const n = (FCT_PERIODS.find(p => p[0] === period) || FCT_PERIODS[0])[1];
    const ks = monthKeys();
    return ks.slice(Math.max(0, ks.length - n));
  }
  const storeMap = () => new Map(M.stores.map(s => [keyOf(s.name), s]));
  // A store passes the filters: region (the region name), AM (the AM index), store (the store index), type (the type name).
  function passes(s, f) {
    if (f.region !== "all" && s.region !== M.regions[+f.region]) return false;
    if (f.am !== "all" && s.a !== +f.am) return false;
    if (f.store !== "all" && s.i !== +f.store) return false;
    if (f.type && f.type !== "all" && s.type !== (M.types || M.storeTypes || [])[+f.type]) return false;
    return true;
  }
  // The sums of each store over the months given. Only months with sales for the store count.
  function totals(keys, f) {
    const map = storeMap(), out = new Map();
    let unmatched = 0;
    for (const k of keys) {
      for (const r of (FCT.data.months[k].stores || [])) {
        const s = map.get(keyOf(r.name));
        if (!s) { unmatched++; continue; }
        if (!passes(s, f)) continue;
        if (!r.sales) continue;
        let t = out.get(s.i);
        if (!t) { t = { s, sales: 0, ideal: 0, audit: 0, shrink: 0, actual: 0, variance: 0 }; out.set(s.i, t); }
        t.sales += r.sales; t.ideal += r.ideal; t.audit += r.audit; t.shrink += r.shrink; t.actual += r.actual; t.variance += r.variance;
      }
    }
    return { rows: [...out.values()], unmatched };
  }
  const base = () => (FCT.data && FCT.data.base) || 35;
  // The value of a metric for a sum: the amount and the share of net sales.
  function metric(t, m) {
    const v = m === "ideal" ? t.ideal : m === "actual" ? t.actual : m === "shrink" ? t.shrink : t.variance;
    return { amount: v, pct: t.sales ? (v / t.sales) * 100 : null };
  }
  const aboveBy = t => (t.sales ? (t.actual / t.sales) * 100 - base() : null);
  const costAbove = t => (t.sales && t.actual > (base() / 100) * t.sales ? t.actual - (base() / 100) * t.sales : 0);
  // Groups of store sums, for the region and AM tables.
  function group(rows, keyFn) {
    const g = new Map();
    for (const t of rows) {
      const k = keyFn(t);
      let x = g.get(k);
      if (!x) { x = { k, sales: 0, ideal: 0, audit: 0, shrink: 0, actual: 0, variance: 0, stores: 0, above: 0, cost: 0, rows: [] }; g.set(k, x); }
      x.sales += t.sales; x.ideal += t.ideal; x.audit += t.audit; x.shrink += t.shrink; x.actual += t.actual; x.variance += t.variance;
      x.stores += 1; x.rows.push(t);
      if (aboveBy(t) > 0) { x.above += 1; x.cost += costAbove(t); }
    }
    return [...g.values()];
  }
  function metricSelect(tbl, cur) {
    return `<label class="mt-f"><span class="muted">Metric</span><select data-fc-m="${tbl}">` +
      FCT_METRICS.map(([v, l]) => `<option value="${v}"${cur === v ? " selected" : ""}>${l}</option>`).join("") + `</select></label>`;
  }
  function sel(key, label, opts, cur) {
    return `<label class="mt-f"><span class="muted">${label}</span><select data-fc="${key}">` +
      `<option value="all"${cur === "all" ? " selected" : ""}>All</option>` +
      opts.map(([v, l]) => `<option value="${v}"${String(cur) === String(v) ? " selected" : ""}>${esc(l)}</option>`).join("") + `</select></label>`;
  }
  function bar() {
    const f = FCT.f;
    const stores = M.stores.filter(s => (f.region === "all" || s.region === M.regions[+f.region]) && (f.am === "all" || s.a === +f.am))
      .map(s => [s.i, s.name]);
    return `<div class="smm-bar"><div class="smm-row">` +
      sel("region", "Region", M.regions.map((r, i) => [i, r]), f.region) +
      sel("am", "AM", (M.ams || []).map((a, i) => [i, a]), f.am) +
      sel("store", "Store name", stores, f.store) +
      `<label class="mt-f"><span class="muted">Period</span><select data-fc="period">` +
      FCT_PERIODS.map(([v]) => `<option value="${v}"${f.period === v ? " selected" : ""}>${v}</option>`).join("") + `</select></label>` +
      `</div></div>`;
  }

  function summaryCards(keys, all) {
    const t = all.rows.reduce((a, r) => ({ sales: a.sales + r.sales, actual: a.actual + r.actual }), { sales: 0, actual: 0 });
    const a = t.sales ? (t.actual / t.sales) * 100 : null;
    const above = all.rows.filter(r => aboveBy(r) > 0).length;
    const cost = all.rows.reduce((x, r) => x + costAbove(r), 0);
    const from = keys[0] || "—", to = keys[keys.length - 1] || "—";
    return `<p class="sub">Months ${esc(from)} to ${esc(to)}. Base food cost ${base()}% of net sales.</p>` +
      table(["Net sales", "Actual food cost", "Actual %", "Vs base", "Stores above base", "Cost above base"], [
        `<tr><td>${rs(t.sales)}</td><td>${rs(t.actual)}</td><td style="color:${colour(a - base(), true)}">${pc(a)}</td>` +
        `<td style="color:${colour(a === null ? null : a - base(), true)}">${pts(a === null ? null : a - base())}</td>` +
        `<td>${above} of ${all.rows.length}</td><td>${rs(cost)}</td></tr>`]);
  }
  function regionTable(all) {
    const rows = group(all.rows, t => t.s.region).sort((p, q) => q.sales - p.sales).map(g => {
      const m = metric({ sales: g.sales, ideal: g.ideal, audit: g.audit, shrink: g.shrink, actual: g.actual, variance: g.variance }, FCT.m.region);
      const a = g.sales ? (g.actual / g.sales) * 100 : null;
      return `<tr><td>${esc(g.k || "Unmapped")}</td><td>${g.stores}</td><td>${rs(g.sales)}</td><td>${pc(m.pct)}</td><td>${rs(m.amount)}</td>` +
        `<td style="color:${colour(a === null ? null : a - base(), true)}">${pts(a === null ? null : a - base())}</td><td>${g.above}</td></tr>`;
    });
    return `<h2>Region level</h2><div class="mt-bar">${metricSelect("region", FCT.m.region)}</div>` +
      table(["Region", "Stores", "Net sales", "Metric %", "Metric ₹", "Actual vs base", "Stores above base"], rows);
  }
  function amTable(all) {
    const ams = group(all.rows, t => t.s.a).sort((p, q) => q.sales - p.sales);
    const rows = [];
    for (const g of ams) {
      const open = FCT.amOpen.has(g.k);
      const name = (M.ams || [])[g.k] || "Unassigned";
      const m = metric({ sales: g.sales, ideal: g.ideal, audit: g.audit, shrink: g.shrink, actual: g.actual, variance: g.variance }, FCT.m.am);
      const a = g.sales ? (g.actual / g.sales) * 100 : null;
      rows.push(`<tr class="ins-am"><td><button data-fc-am="${g.k}">${open ? "▾" : "▸"} ${esc(name)}</button></td><td>${g.stores}</td><td>${rs(g.sales)}</td>` +
        `<td>${pc(m.pct)}</td><td>${rs(m.amount)}</td><td style="color:${colour(a === null ? null : a - base(), true)}">${pts(a === null ? null : a - base())}</td><td>${g.above}</td></tr>`);
      if (open) {
        for (const t of g.rows.slice().sort((p, q) => q.sales - p.sales)) {
          const mm = metric(t, FCT.m.am);
          const ab = aboveBy(t);
          rows.push(`<tr class="ins-st"><td>${esc(t.s.name)}</td><td>1</td><td>${rs(t.sales)}</td><td>${pc(mm.pct)}</td><td>${rs(mm.amount)}</td>` +
            `<td style="color:${colour(ab, true)}">${pts(ab)}</td><td>${ab > 0 ? "Yes" : "No"}</td></tr>`);
        }
      }
    }
    return `<h2>AM level, and AM + store level</h2><p class="sub">Click an area manager to see its stores.</p>` +
      `<div class="mt-bar">${metricSelect("am", FCT.m.am)}</div>` +
      table(["Area manager / store", "Stores", "Net sales", "Metric %", "Metric ₹", "Actual vs base", "Stores above base"], rows);
  }
  function brokeTable(all) {
    const broke = all.rows.filter(r => aboveBy(r) > 0).sort((p, q) => costAbove(q) - costAbove(p));
    const rows = broke.map(t => {
      const m = metric(t, FCT.m.broke);
      return `<tr><td>${esc(t.s.name)}</td><td>${esc((M.ams || [])[t.s.a] || "Unassigned")}</td><td>${esc(t.s.region || "")}</td><td>${rs(t.sales)}</td>` +
        `<td>${pc(m.pct)}</td><td>${rs(m.amount)}</td><td style="color:var(--down)">${pts(aboveBy(t))}</td><td>${rs(costAbove(t))}</td></tr>`;
    });
    return `<h2>Stores that broke the ${base()}% base</h2><p class="sub">Actual food cost above ${base()}% of net sales, largest cost above base first.</p>` +
      `<div class="mt-bar">${metricSelect("broke", FCT.m.broke)}</div>` +
      table(["Store", "AM", "Region", "Net sales", "Metric %", "Metric ₹", "Actual vs base", "Cost above base"],
        rows.length ? rows : [`<tr><td colspan="8" class="muted">No store is above the base in this period.</td></tr>`]);
  }

  function view() {
    load();
    if (!FCT.loaded) return `<section class="block"><p class="muted">Loading the food cost data.</p></section>`;
    if (FCT.error || !FCT.data) {
      return `<section class="block"><h2>Food Cost</h2><p class="muted">The food cost data is not in this site yet (${esc(FCT.error || "no file")}). ` +
        `It is built from the monthly food cost files in the Drive folder by the food cost step of the pipeline, and copied into the site with the other data.</p></section>`;
    }
    const keys = periodKeys(FCT.f.period);
    if (!keys.length) return `<section class="block"><h2>Food Cost</h2><p class="muted">No food cost months in the data yet.</p></section>`;
    const all = totals(keys, FCT.f);
    return bar() + `<section class="block"><h2>Food Cost: ${esc(FCT.f.period)}</h2>${summaryCards(keys, all)}</section>` +
      `<section class="block">${regionTable(all)}</section>` +
      `<section class="block">${amTable(all)}</section>` +
      `<section class="block">${brokeTable(all)}</section>` +
      (all.unmatched ? `<section class="block"><p class="muted">${all.unmatched} row(s) in the food cost file are for stores that are not on this dashboard, and are left out.</p></section>` : "");
  }

  // Summary for the Monthly Presentation: the latest month, under its filters (region, AM, store, store type).
  function summaryHtml(f) {
    load();
    if (!FCT.loaded) return `<p class="muted">Loading the food cost data.</p>`;
    if (FCT.error || !FCT.data) return `<p class="muted">Food cost is not in this site yet. The Food Cost tab shows it once the monthly food cost data is added.</p>`;
    const keys = periodKeys("LM");
    if (!keys.length) return `<p class="muted">No food cost months in the data yet.</p>`;
    const all = totals(keys, { region: f.region || "all", am: f.am || "all", store: f.store || "all", type: f.type || "all" });
    const t = all.rows.reduce((a, r) => ({ sales: a.sales + r.sales, ideal: a.ideal + r.ideal, actual: a.actual + r.actual, shrink: a.shrink + r.shrink, variance: a.variance + r.variance }), { sales: 0, ideal: 0, actual: 0, shrink: 0, variance: 0 });
    const p = v => (t.sales ? (v / t.sales) * 100 : null);
    const above = all.rows.filter(r => aboveBy(r) > 0).length;
    return `<p class="sub">Latest month: ${esc(keys[0])}. Base ${base()}%. The Food Cost tab has the detail by region, AM and store.</p>` +
      table(["Month", "Net sales", "Ideal %", "Actual %", "Shrinkage %", "Variance %", "Stores above base"], [
        `<tr><td>${esc(keys[0])}</td><td>${rs(t.sales)}</td><td>${pc(p(t.ideal))}</td><td style="color:${colour(p(t.actual) - base(), true)}">${pc(p(t.actual))}</td>` +
        `<td>${pc(p(t.shrink))}</td><td>${pc(p(t.variance))}</td><td>${above} of ${all.rows.length}</td></tr>`]);
  }

  // Every filter change redraws the tab.
  document.addEventListener("change", e => {
    const t = e.target;
    if (!t || !t.dataset) return;
    if (t.dataset.fc !== undefined) {
      const k = t.dataset.fc;
      if (k === "region" || k === "am" || k === "store") { FCT.f[k] = t.value; if (k !== "store") FCT.f.store = "all"; }
      else if (k === "period") FCT.f.period = t.value;
      render();
    } else if (t.dataset.fcM !== undefined) {
      FCT.m[t.dataset.fcM] = t.value;
      render();
    }
  });
  document.addEventListener("click", e => {
    const t = e.target;
    const b = t && t.closest ? t.closest("[data-fc-am]") : null;
    if (!b) return;
    const a = +b.getAttribute("data-fc-am");
    if (FCT.amOpen.has(a)) FCT.amOpen.delete(a); else FCT.amOpen.add(a);
    render();
  });

  // The tab: Sales tab, after the Monthly Presentation.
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
  window.FB_FCT = { FCT, load, summaryHtml, view, periodKeys, totals, metric, FCT_METRICS, FCT_PERIODS };
})();
