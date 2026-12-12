/* MD summary (Sales tab, last sub-tab). Two parts:
   1. The headline figures for the day selected on the page, under the page's filters (brand, region, store type, source, session,
      store), so they follow the filters and the date just like the rest of the page.
   2. The cause analysis (RCA), the actions and the driver tables, from the nightly report (data/exec-summary.json.gz, all-stores
      login). The report is for all India on its own day, so these are shown only when no filter is set and the date is that day.
   Ratings run one day behind sales. */
(function () {
  if (typeof salesPeriodView !== "function" || typeof SUBS === "undefined" || !SUBS.sales) return;
  const EXS = { loaded: false, loading: false, error: null, data: null };
  const esc3 = s => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const FILTERS = ["type", "brand", "region", "source", "session", "store"];
  const MON3 = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  // Rupees with Indian digit grouping, as the rest of the dashboard shows money.
  function money(v) {
    if (v === null || v === undefined || !isFinite(v)) return "—";
    let s = Math.round(Math.abs(v)).toString();
    if (s.length > 3) {
      let head = s.slice(0, -3); const tail = s.slice(-3); const parts = [];
      while (head.length > 2) { parts.unshift(head.slice(-2)); head = head.slice(0, -2); }
      if (head) parts.unshift(head);
      s = parts.join(",") + "," + tail;
    }
    return (v < 0 ? "−" : "") + "₹" + s;
  }
  const change = (a, b) => (b ? (a / b - 1) * 100 : null);
  const pct = v => (v === null || v === undefined || !isFinite(v) ? "—" : (v >= 0 ? "+" : "−") + Math.abs(v).toFixed(1) + "%");
  // A day index (from 1 Jan 2025) as "8 Dec 2026".
  const dayLabel = key => { const x = new Date(Date.UTC(2025, 0, 1) + key * 86400000); return `${x.getUTCDate()} ${MON3[x.getUTCMonth()]} ${x.getUTCFullYear()}`; };
  function load() {
    if (EXS.loaded || EXS.loading) return;
    EXS.loading = true;
    if (typeof loadGz !== "function") { EXS.error = "the data reader is not available"; EXS.loaded = true; EXS.loading = false; return; }
    loadGz("data/exec-summary.json.gz").then(d => {
      EXS.data = d; EXS.loaded = true; EXS.loading = false; render();
    }).catch(e => {
      EXS.error = String((e && e.message) || e); EXS.loaded = true; EXS.loading = false; render();
    });
  }
  // The headline figures for a day, under the page's filters: the same figures the rest of the page computes from the sales rows.
  function live(key) {
    const rows = baseSales();
    const m = (a, b) => metrics(aggFor(rows, a, b, salesPass));
    const figs = t => ({ net: t.net, orders: t.orders, aov: t.orders ? t.net / t.orders : null });
    const k = DAY_MON[key], start = monStart(k), n = key - start + 1;
    const lmStart = monStart(k - 1), lmEnd = Math.min(lmStart + n - 1, start - 1);
    return { now: figs(m(key, key)), lw: figs(m(key - 7, key - 7)), mtd: figs(m(start, key)), lm: figs(m(lmStart, lmEnd)), days: n };
  }
  function table(heads, rows) {
    return `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead>` +
      `<tbody>${rows.join("") || `<tr><td colspan="${heads.length}" class="muted">No rows.</td></tr>`}</tbody></table></div>`;
  }
  // The largest drops (the first five): last week, now, the change, and its share of the total change.
  function dropsTable(title, rows) {
    const list = (rows || []).slice(0, 5);
    return `<h3>${esc3(title)}</h3>` + table(["Name", "Last week", "Now", "Change", "Share of change"], list.map(x =>
      `<tr><td>${esc3(x.name)}</td><td>${money(x.base)}</td><td>${money(x.now)}</td><td>${money(x.delta)}</td>` +
      `<td>${x.share === null || x.share === undefined ? "—" : Math.round(x.share) + "%"}</td></tr>`));
  }
  function cards(L) {
    const c = [
      ["Net sales, " + dayLabel(PERIOD.key), money(L.now.net), pct(change(L.now.net, L.lw.net)) + " vs last week"],
      ["Orders", Math.round(L.now.orders).toLocaleString("en-IN"), pct(change(L.now.orders, L.lw.orders)) + " vs last week"],
      ["Average order", money(L.now.aov), pct(change(L.now.aov, L.lw.aov)) + " vs last week"],
      ["Net sales, month to date (" + L.days + " days)", money(L.mtd.net), pct(change(L.mtd.net, L.lm.net)) + " vs last month"]];
    return `<div style="display:flex;flex-wrap:wrap;gap:10px">${c.map(x =>
      `<div style="border:1px solid #d1d5db;border-radius:6px;padding:10px 14px;min-width:170px">` +
      `<div style="font-size:12px;color:#6b7280">${esc3(x[0])}</div><div style="font-size:20px;font-weight:bold">${esc3(x[1])}</div>` +
      `<div style="font-size:12px">${esc3(x[2])}</div></div>`).join("")}</div>`;
  }
  function view() {
    load();
    const key = PERIOD.key;
    const L = live(key);
    const head = `<section class="block"><h2>MD summary: ${esc3(dayLabel(key))} and month to date</h2>` +
      `<p class="sub">Headline figures follow the filters and the date you select.</p>${cards(L)}</section>`;
    // The headline is live, so it shows on every login. The cause analysis comes from the nightly file.
    const d = EXS.loaded && !EXS.error ? EXS.data : null;
    if (!d) {
      const why = !EXS.loaded ? "Loading the cause analysis." :
        "The cause analysis is built each night for the all-stores login, and is not available for this login yet.";
      return head + `<section class="block"><p class="muted">${why}</p></section>`;
    }
    const allIndia = key === d.Y && FILTERS.every(k => !S[k] || S[k] === "all");
    if (!allIndia) {
      return head + `<section class="block"><p class="muted">The cause analysis, the actions and the driver tables are for all India on ` +
        `${esc3(d.day_label)}. They are shown with no filter set and that date selected.</p></section>`;
    }
    const groups = [];
    for (const x of d.rca || []) {
      let g = groups.find(q => q.name === x.section);
      if (!g) { g = { name: x.section, items: [] }; groups.push(g); }
      g.items.push(x);
    }
    const rca = groups.map(g => `<h3>${esc3(g.name)}</h3><ul>` + g.items.map(x =>
      `<li${x.action ? ' style="color:#b91c1c"' : ""}>${esc3(x.text)}</li>`).join("") + `</ul>`).join("");
    const actions = (d.actions || []).length
      ? `<h3>Actions</h3><ul>${d.actions.map(a => `<li style="color:#b91c1c">${esc3(a)}</li>`).join("")}</ul>` : "";
    const chan = (d.day.channels || [[]])[0], brands = (d.day.brands || [[]])[0], regions = (d.day.regions || [[]])[0];
    return head +
      `<section class="block"><h2>How it went, and why</h2>${rca}${actions}</section>` +
      `<section class="block"><h2>Drivers</h2>` +
      dropsTable("Stores: largest drops, yesterday against last week", d.day.stores.drags) +
      dropsTable("Channels: largest drops, yesterday", chan) +
      dropsTable("Brands: largest drops, yesterday", brands) +
      dropsTable("Regions: largest drops, yesterday", regions) +
      dropsTable("Stores: largest drops, month to date against last month", d.mtd.stores.drags) + `</section>`;
  }
  // The last sub-tab of the Sales tab.
  const salesBase = salesPeriodView;
  salesPeriodView = function (kind) {
    if (kind === "mdsummary") return view();
    return salesBase(kind);
  };
  if (!SUBS.sales.some(x => x[0] === "mdsummary")) SUBS.sales.push(["mdsummary", "MD summary"]);
  window.FB_EXS = { EXS, load, view, live };
})();
