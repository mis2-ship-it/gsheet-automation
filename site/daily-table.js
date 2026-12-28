/* Daily tab: the hourly sales trend (with its own date filter), then the day-level performance table: the last 30 days to the
   selected day, latest first. The day and hour tables share one format: sales, WoW % (against the same weekday, or the same
   hour, last week), orders, discount, Dis %, offline and online with their WoW %. The hour table adds the number of stores
   selling in each hour, against last week, so stores that close early show up. Both follow the page filters.
   Offline is the In Store source. Wraps salesPeriodView() for the daily tab. The Live tab uses FB_DAYTABLE.hourTable(). */
(function () {
  if (typeof salesPeriodView !== "function" || window.FB_DAYTABLE) return;
  const DAYS = 30, DAY_MS = 86400000, BASE = Date.UTC(2025, 0, 1);
  const HR = { day: null, pageKey: null };
  const esc = s => String(s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;" }[c]));
  const weekday = d => new Date(BASE + d * DAY_MS).toLocaleDateString("en-IN", { weekday: "short", timeZone: "UTC" });
  const dateLabel = d => new Date(BASE + d * DAY_MS).toLocaleDateString("en-IN", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
  const dayIso = d => new Date(BASE + d * DAY_MS).toISOString().slice(0, 10);
  const dayOfIso = iso => { const d = Math.round((Date.parse(iso + "T00:00:00Z") - BASE) / DAY_MS); return isFinite(d) ? d : null; };
  const zero = () => ({ net: 0, gross: 0, disc: 0, orders: 0 });
  const sum = (list, pick) => list.reduce((t, x) => t + pick(x), 0);
  // Week-on-week: the change against the same weekday (or hour) a week earlier. A dash when there is nothing to compare.
  const wow = (c, p) => (p ? dlt(rel(c, p), "%", true) : "—");
  const dis = a => (a.gross ? ((a.disc / a.gross) * 100).toFixed(1) + "%" : "—");
  const agg = (list, ch) => list.reduce((t, x) => { const a = x[ch]; t.net += a.net; t.gross += a.gross; t.disc += a.disc; t.orders += a.orders; return t; }, zero());
  // Rollup rows: [day, store, brand, type, region, source, session, net, gross, disc, orders]; hourly rows add the hour at 7.
  const addDay = (a, r) => { a.net += r[7]; a.gross += r[8]; a.disc += r[9]; a.orders += r[10]; };
  const addHour = (a, r) => { a.net += r[8]; a.gross += r[9]; a.disc += r[10]; a.orders += r[11]; };
  const activeFilters = () => ["type", "brand", "region", "source", "session", "store"].some(k => S[k] !== "all");
  const filterNote = () => (activeFilters() ? "Filtered by the filters at the top of the page." : "All stores and all sources.");

  // A row of either table. cw: the figures the WoW is taken from (the complete hours, for the live total); default c.
  function totRow(label, date, c, p, cw, extra) {
    const w = cw || c;
    return `<tr class="tot"><td>${label}</td><td>${date}</td>` +
      `<td>${inr(c.all.net / 100)}</td><td>${wow(w.all.net, p.all.net)}</td><td>${num(c.all.orders)}</td>` +
      `<td>${inr(c.all.disc / 100)}</td><td>${dis(c.all)}</td>` +
      `<td>${inr(c.off.net / 100)}</td><td>${wow(w.off.net, p.off.net)}</td>` +
      `<td>${inr(c.on.net / 100)}</td><td>${wow(w.on.net, p.on.net)}</td>${extra || ""}</tr>`;
  }
  function dayRow(label, date, c, p) {
    return `<tr><td>${label}</td><td>${date}</td>` +
      `<td>${inr(c.all.net / 100)}</td><td>${wow(c.all.net, p.all.net)}</td><td>${num(c.all.orders)}</td>` +
      `<td>${inr(c.all.disc / 100)}</td><td>${dis(c.all)}</td>` +
      `<td>${inr(c.off.net / 100)}</td><td>${wow(c.off.net, p.off.net)}</td>` +
      `<td>${inr(c.on.net / 100)}</td><td>${wow(c.on.net, p.on.net)}</td></tr>`;
  }

  // ---- Day table ----
  function totalsByDay(lo, hi) {
    const off = (M.sources || []).indexOf("In Store"), out = new Map();
    for (const r of baseSales()) {
      if (r[0] < lo || r[0] > hi || !salesPass(r)) continue;
      let x = out.get(r[0]);
      if (!x) out.set(r[0], x = { all: zero(), off: zero(), on: zero() });
      addDay(x.all, r);
      addDay(r[5] === off ? x.off : x.on, r);
    }
    return out;
  }
  function dayTable() {
    const selected = typeof PERIOD !== "undefined" && PERIOD && PERIOD.key != null ? PERIOD.key : M.last_day;
    const end = Math.min(selected, M.last_day), lo = end - DAYS + 1;
    const t = totalsByDay(lo - 7, end);
    const blank = { all: zero(), off: zero(), on: zero() };
    const days = Array.from({ length: DAYS }, (_, i) => end - i);
    const cur = days.map(d => t.get(d) || blank), prev = days.map(d => t.get(d - 7) || blank);
    const tc = { all: agg(cur, "all"), off: agg(cur, "off"), on: agg(cur, "on") };
    const tp = { all: agg(prev, "all"), off: agg(prev, "off"), on: agg(prev, "on") };
    const body = days.map((d, i) => dayRow(weekday(d), dateLabel(d), cur[i], prev[i])).join("");
    const heads = ["Day", "Date", "Sales", "WoW %", "Orders", "Discount", "Dis %", "Offline", "Offline WoW %", "Online", "Online WoW %"];
    return `<section class="block"><h2>Day-level performance</h2>` +
      `<p class="sub">The last ${DAYS} days to ${dateLabel(end)}, latest first. WoW % is against the same weekday last week. ${filterNote()}</p>` +
      `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${esc(h)}</th>`).join("")}</tr></thead>` +
      `<tbody>${body}${totRow("Total", `${DAYS} days`, tc, tp)}</tbody></table></div></section>`;
  }

  // ---- Hour table ----
  // Hourly rows: [day, store, brand, type, region, source, session, hour, net, gross, disc, orders], money in paise.
  const hourCount = () => (typeof DAY_HOURS !== "undefined" ? DAY_HOURS : 20);
  const clock = c => { const h = c % 24; return `${h % 12 === 0 ? 12 : h % 12} ${h < 12 ? "AM" : "PM"}`; };
  const hhmm = c => `${String(c % 24).padStart(2, "0")}:00`;
  const hourLabel = h => clock(9 + h);                       // business hours: 0 = 9 AM ... 19 = 4 AM
  const hourTime = h => `${hhmm(9 + h)}–${hhmm(10 + h)}`;
  const HOUR_HEADS = ["Hour", "Time", "Sales", "WoW %", "Orders", "Discount", "Dis %", "Offline", "Offline WoW %", "Online", "Online WoW %", "Stores selling"];
  function hrPass(r) {
    return (S.type === "all" || r[3] === +S.type) && (S.brand === "all" || r[2] === +S.brand) &&
      (S.region === "all" || r[4] === +S.region) && (S.source === "all" || r[5] === +S.source) &&
      (S.session === "all" || r[6] === +S.session) && (S.store === "all" || r[1] === +S.store);
  }
  function hourlyTotals(day, hours) {
    const off = (M.sources || []).indexOf("In Store");
    const out = Array.from({ length: hours }, () => ({ all: zero(), off: zero(), on: zero(), stores: new Set() }));
    const rows = typeof HOURLY !== "undefined" && HOURLY ? HOURLY : [];
    for (const r of rows) {
      if (r[0] !== day || r[7] < 0 || r[7] >= hours || !hrPass(r)) continue;
      const h = out[r[7]];
      addHour(h.all, r);
      addHour(r[5] === off ? h.off : h.on, r);
      if (r[8] > 0) h.stores.add(r[1]);
    }
    return out;
  }
  function hourRow(h, c, p, inProg) {
    const w = (a, b) => (inProg ? "—" : wow(a, b));
    return `<tr class="hr-row" data-hour="${h}"><td>${hourLabel(h)}</td><td>${hourTime(h)}${inProg ? " (in progress)" : ""}</td>` +
      `<td>${inr(c.all.net / 100)}</td><td>${w(c.all.net, p.all.net)}</td><td>${num(c.all.orders)}</td>` +
      `<td>${inr(c.all.disc / 100)}</td><td>${dis(c.all)}</td>` +
      `<td>${inr(c.off.net / 100)}</td><td>${w(c.off.net, p.off.net)}</td>` +
      `<td>${inr(c.on.net / 100)}</td><td>${w(c.on.net, p.on.net)}</td>` +
      `<td>${c.stores.size} <span class="muted">(LW ${p.stores.size})</span></td></tr>`;
  }
  // The hours from 9 AM to the hour in progress (cut), or every hour of a complete day (cut undefined).
  function hourTableFrom(cur, prev, cut) {
    const n = cur.length, last = cut === undefined ? n - 1 : Math.min(cut, n - 1);
    const shown = Array.from({ length: last + 1 }, (_, h) => h);
    const done = shown.filter(h => cut === undefined || h < cut);
    const body = shown.map(h => hourRow(h, cur[h], prev[h], cut !== undefined && h === cut)).join("");
    const tc = { all: agg(shown.map(h => cur[h]), "all"), off: agg(shown.map(h => cur[h]), "off"), on: agg(shown.map(h => cur[h]), "on") };
    const dc = { all: agg(done.map(h => cur[h]), "all"), off: agg(done.map(h => cur[h]), "off"), on: agg(done.map(h => cur[h]), "on") };
    const dp = { all: agg(done.map(h => prev[h]), "all"), off: agg(done.map(h => prev[h]), "off"), on: agg(done.map(h => prev[h]), "on") };
    return `<p class="sub">Click an hour to see the stores that sold in it, and the stores with zero sales.</p>` +
      `<div class="scroll"><table class="tbl"><thead><tr>${HOUR_HEADS.map(h => `<th>${esc(h)}</th>`).join("")}</tr></thead>` +
      `<tbody>${body}${totRow("Total", `${shown.length} hours`, tc, dp, dc, "<td>—</td>")}</tbody></table></div>`;
  }
  // The hourly trend: this day (bars) against the same hours last week (dashed line).
  function hrChart(cur, prev) {
    const n = cur.length, W = 720, H = 220, P = 30;
    const vals = cur.map(x => x.all.net / 100), pv = prev.map(x => x.all.net / 100);
    const max = Math.max(1, ...vals, ...pv);
    const bw = (W - 2 * P) / n, y = v => H - P - (v / max) * (H - 2 * P);
    const bars = vals.map((v, i) => `<rect x="${(P + i * bw + bw * 0.15).toFixed(1)}" y="${y(v).toFixed(1)}" width="${(bw * 0.7).toFixed(1)}" ` +
      `height="${(H - P - y(v)).toFixed(1)}" fill="var(--brand)"><title>${hourLabel(i)}: ₹${Math.round(v).toLocaleString("en-IN")}</title></rect>`).join("");
    const line = pv.map((v, i) => `${(P + i * bw + bw / 2).toFixed(1)},${y(v).toFixed(1)}`).join(" ");
    const ticks = vals.map((_, i) => `<text x="${(P + i * bw + bw / 2).toFixed(1)}" y="${H - P + 14}" font-size="10" text-anchor="middle" ` +
      `fill="var(--ink-2)">${hourLabel(i).replace(" ", "")}</text>`).join("");
    return `<svg viewBox="0 0 ${W} ${H}" width="100%" role="img" aria-label="Hourly sales trend">${bars}` +
      `<polyline points="${line}" fill="none" stroke="var(--ink-2)" stroke-width="2" stroke-dasharray="4 3"></polyline>${ticks}</svg>` +
      `<p class="muted">Bars: this day. Dashed line: the same hours last week.</p>`;
  }
  // The hourly sales for the day picked in its own date filter. It follows the page date until that filter is changed.
  function hourlyBlock() {
    if (typeof ensureHourly !== "function") return "";
    const page = PERIOD.key;
    if (HR.pageKey !== page) { HR.pageKey = page; HR.day = null; }
    const day = HR.day != null ? HR.day : Math.min(page, M.last_day);
    const filter = `<div class="hr-filter"><label class="mt-f"><span class="muted">Date</span>` +
      `<input type="date" data-hr-day value="${dayIso(day)}" min="${dayIso(0)}" max="${dayIso(M.last_day)}"></label></div>`;
    const head = `<section class="block"><h2>Hourly sales trend</h2>${filter}`;
    if (typeof HOURLY === "undefined" || HOURLY === null) {
      ensureHourly().then(() => render());
      return head + `<p class="muted">Loading the hourly sales.</p></section>`;
    }
    if (!HOURLY.some(r => r[0] === day)) return head + `<p class="muted">There are no hourly sales for ${dateLabel(day)}.</p></section>`;
    const n = hourCount(), cur = hourlyTotals(day, n), prev = hourlyTotals(day - 7, n);
    return head + `<p class="sub">Sales by hour for ${dateLabel(day)}, against the same hour last week. Stores selling counts the stores ` +
      `with sales in each hour, so stores that close early show up. ${filterNote()}</p>` +
      hrChart(cur, prev) + hourTableFrom(cur, prev, undefined) + `</section>`;
  }

  document.addEventListener("change", e => {
    const el = e.target;
    if (!el || !el.dataset || el.dataset.hrDay === undefined) return;
    const d = dayOfIso(el.value);
    if (d === null || d < 0 || d > M.last_day) return;
    HR.day = d;
    render();
  });

  const salesPeriodViewDT = salesPeriodView;
  salesPeriodView = function (kind) {
    const base = salesPeriodViewDT(kind);
    if (kind !== "daily") return base;
    try {
      return base + hourlyBlock() + dayTable();
    } catch (err) {
      return base + `<section class="block"><h2>Daily tables</h2><p class="muted">These tables could not be built: ${esc(err.message)}</p></section>`;
    }
  };
  window.FB_DAYTABLE = {
    dayTable, totalsByDay, hourlyBlock, hourlyTotals, hourTableFrom, dayOfIso, HR,
    hourTable: (day, cut) => { const n = hourCount(); return hourTableFrom(hourlyTotals(day, n), hourlyTotals(day - 7, n), cut); }
  };
})();
