/* MD summary (Sales tab, last sub-tab): the daily executive report built by the nightly job (build_exec_report.py). Yesterday and
   month to date, the cause of each change, the actions, and the stores, channels, brands and regions behind them. Data:
   data/exec-summary.json.gz, in the all-stores login. Other logins see a message. Ratings run one day behind sales. */
(function () {
  if (typeof salesPeriodView !== "function" || typeof SUBS === "undefined" || !SUBS.sales) return;
  const EXS = { loaded: false, loading: false, error: null, data: null };
  const esc3 = s => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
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
  const pct = v => (v === null || v === undefined || !isFinite(v) ? "—" : (v >= 0 ? "+" : "−") + Math.abs(v).toFixed(1) + "%");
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
  function view() {
    load();
    if (!EXS.loaded) return `<section class="block"><p class="muted">Loading the MD summary.</p></section>`;
    if (EXS.error || !EXS.data) {
      return `<section class="block"><h2>MD summary</h2><p class="muted">The MD summary is not available for this login (${esc3(EXS.error || "no file")}). ` +
        `It is built each night for the all-stores view.</p></section>`;
    }
    const d = EXS.data, day = d.day, mtd = d.mtd;
    const cards = [
      ["Net sales, " + d.day_label, money(day.now.net), pct(day.vs_lw) + " vs last week"],
      ["Orders", Math.round(day.now.orders).toLocaleString("en-IN"), pct(day.orders_vs_lw) + " vs last week"],
      ["Average order", money(day.aov_now), pct(day.aov_vs_lw) + " vs last week"],
      ["Net sales, month to date (" + mtd.days + " days)", money(mtd.now.net), pct(mtd.vs_lm) + " vs last month"]];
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
    const chan = (day.channels || [[]])[0], brands = (day.brands || [[]])[0], regions = (day.regions || [[]])[0];
    return `<section class="block"><h2>MD summary: ${esc3(d.day_label)} and month to date</h2>` +
      `<p class="sub">Built each night by the executive report. Ratings run one day behind sales.</p>` +
      `<div style="display:flex;flex-wrap:wrap;gap:10px">${cards.map(c =>
        `<div style="border:1px solid #d1d5db;border-radius:6px;padding:10px 14px;min-width:170px">` +
        `<div style="font-size:12px;color:#6b7280">${esc3(c[0])}</div><div style="font-size:20px;font-weight:bold">${esc3(c[1])}</div>` +
        `<div style="font-size:12px">${esc3(c[2])}</div></div>`).join("")}</div></section>` +
      `<section class="block"><h2>How it went, and why</h2>${rca}${actions}</section>` +
      `<section class="block"><h2>Drivers</h2>` +
      dropsTable("Stores: largest drops, yesterday against last week", day.stores.drags) +
      dropsTable("Channels: largest drops, yesterday", chan) +
      dropsTable("Brands: largest drops, yesterday", brands) +
      dropsTable("Regions: largest drops, yesterday", regions) +
      dropsTable("Stores: largest drops, month to date against last month", mtd.stores.drags) + `</section>`;
  }
  // The last sub-tab of the Sales tab.
  const salesBase = salesPeriodView;
  salesPeriodView = function (kind) {
    if (kind === "mdsummary") return view();
    return salesBase(kind);
  };
  if (!SUBS.sales.some(x => x[0] === "mdsummary")) SUBS.sales.push(["mdsummary", "MD summary"]);
  window.FB_EXS = { EXS, load, view };
})();
