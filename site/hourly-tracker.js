/* Hourly tracker (Sales tab sub-tab): two dates compared hour by hour, with the top performers (hour, store, city, region,
   area manager, brand) and a breakdown by brand, city, region, store or area manager. The page's filters and the channel
   chosen in the Sales tab apply. Hourly data covers only the dates the pipeline keeps; other dates show a note. */
(function () {
  if (window.FB_HOURLY_TRACKER) return;
  const EPOCH = Date.UTC(2025, 0, 1), DAY = 864e5;
  const dayOfInput = s => {
    const p = String(s || "").split("-").map(Number);
    return p.length === 3 && p.every(Number.isFinite) ? Math.round((Date.UTC(p[0], p[1] - 1, p[2]) - EPOCH) / DAY) : null;
  };
  const inputOfDay = d => new Date(EPOCH + d * DAY).toISOString().slice(0, 10);
  const label = d => new Date(EPOCH + d * DAY).toLocaleDateString("en-GB", { day: "2-digit", month: "short", year: "numeric", timeZone: "UTC" });
  const clock = c => { const x = c % 24; return `${x % 12 === 0 ? 12 : x % 12} ${x < 12 ? "AM" : "PM"}`; };
  const esc = s => String(s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  const money = paise => "₹" + num(Math.round(paise / 100));
  const signed = paise => (paise < 0 ? "−" : "+") + money(Math.abs(paise));
  const growth = (now, base) => (base ? `${now >= base ? "▲" : "▼"} ${Math.abs((now / base - 1) * 100).toFixed(1)}%` : "—");
  const share = (part, whole) => (whole ? ((part / whole) * 100).toFixed(1) + "%" : "—");
  const T = { a: dayOfInput("2025-12-31"), b: dayOfInput("2026-12-31"), level: "total" };
  const hours = typeof DAY_HOURS !== "undefined" ? DAY_HOURS : 20;
  const LEVELS = [["total", "No breakdown"], ["brand", "Brand"], ["city", "City"], ["region", "Region"], ["store", "Store"], ["am", "Area manager"]];
  // The Sales tab's filters, and the channel (In Store is source 0).
  const chanOk = r => { const c = typeof FB_SALES_CH !== "undefined" ? FB_SALES_CH.value : "all"; return c === "all" || (c === "offline" ? r[5] === 0 : r[5] !== 0); };
  const pass = r => (S.type === "all" || r[3] === +S.type) && (S.brand === "all" || r[2] === +S.brand) &&
    (S.region === "all" || r[4] === +S.region) && (S.session === "all" || r[6] === +S.session) &&
    (S.source === "all" || r[5] === +S.source) && (S.store === "all" || r[1] === +S.store) && chanOk(r);
  // Hourly rows: [day, store, brand, type, region, source, session, hour, net (paise), gross, disc, orders].
  const hourlyRows = () => (typeof HOURLY !== "undefined" && HOURLY ? HOURLY : []);
  const rowsFor = day => hourlyRows().filter(r => r[0] === day && r[7] < hours && pass(r));
  function dayBuckets(day) {
    const b = Array.from({ length: hours }, () => ({ net: 0, orders: 0 }));
    for (const r of rowsFor(day)) { b[r[7]].net += r[8]; b[r[7]].orders += r[11]; }
    return b;
  }
  const covered = day => hourlyRows().some(r => r[0] === day);
  // Names: the store list, brand and region names from the page, the city from the city file, the manager from the store.
  const storeOf = i => ((typeof M !== "undefined" && M && M.stores) || []).find(s => s.i === i);
  const storeName = i => { const s = storeOf(i); return s ? s.name : "Store " + i; };
  const cityOf = i => (typeof FB_CITY !== "undefined" && FB_CITY.cityOf ? FB_CITY.cityOf(storeName(i)) : "Unmapped");
  const amOf = i => {
    const s = storeOf(i);
    const a = s ? (typeof s.a === "number" ? ((M && M.ams) || [])[s.a] : s.a) : null;
    return a || "No area manager";
  };
  const nameN = (dim, k) => (typeof nameOf === "function" && nameOf(dim, k)) || null;
  const labelOf = (level, r) => {
    if (level === "store") return storeName(r[1]);
    if (level === "brand") return nameN(2, r[2]) || "Brand " + r[2];
    if (level === "region") return nameN(4, r[4]) || "Region " + r[4];
    if (level === "city") return cityOf(r[1]);
    if (level === "am") return amOf(r[1]);
    return "All";
  };
  // Net, orders and net by hour for each name at one level, for one day.
  function groups(day, level) {
    const m = new Map();
    for (const r of rowsFor(day)) {
      const k = labelOf(level, r);
      let g = m.get(k);
      if (!g) { g = { net: 0, orders: 0, hours: new Array(hours).fill(0) }; m.set(k, g); }
      g.net += r[8]; g.orders += r[11]; g.hours[r[7]] += r[8];
    }
    return m;
  }
  const peakHour = hrs => { let best = 0, at = -1; hrs.forEach((v, h) => { if (v > best) { best = v; at = h; } }); return at < 0 ? "—" : clock(9 + at); };
  const topOf = m => { let best = null; for (const [name, g] of m) if (!best || g.net > best[1].net) best = [name, g]; return best; };
  function topBlock(day) {
    if (day === null) return `<p class="sub">Choose Date B to see its top performers.</p>`;
    const hr = dayBuckets(day), total = hr.reduce((t, x) => t + x.net, 0);
    const rows = [];
    let hBest = null;
    hr.forEach((x, h) => { if (x.net > 0 && (!hBest || x.net > hBest.net)) hBest = { h, net: x.net }; });
    if (hBest) rows.push(["Top hour", clock(9 + hBest.h), hBest.net]);
    for (const [title, level] of [["Top store", "store"], ["Top city", "city"], ["Top region", "region"], ["Top area manager", "am"], ["Top brand", "brand"]]) {
      const t = topOf(groups(day, level));
      if (t) rows.push([title, t[0], t[1].net]);
    }
    if (!rows.length) return `<p class="sub">No sales on this date under the filters.</p>`;
    return `<div class="scroll"><table class="tbl"><thead><tr><th>Top performer</th><th>Name</th><th>Net</th><th>Share of the day</th></tr></thead><tbody>` +
      rows.map(([t, n, v]) => `<tr><td>${esc(t)}</td><td>${esc(n)}</td><td>${money(v)}</td><td>${share(v, total)}</td></tr>`).join("") +
      `</tbody></table></div>`;
  }
  function breakdownBlock(level) {
    if (level === "total") return "";
    const a = T.a === null ? new Map() : groups(T.a, level), b = T.b === null ? new Map() : groups(T.b, level);
    const names = [...new Set([...a.keys(), ...b.keys()])].sort((x, y) => ((b.get(y) || { net: 0 }).net - (b.get(x) || { net: 0 }).net));
    const what = (LEVELS.find(x => x[0] === level) || [level, level])[1];
    const body = names.map(n => {
      const x = a.get(n) || { net: 0, orders: 0, hours: [] }, y = b.get(n) || { net: 0, orders: 0, hours: [] };
      return `<tr><td>${esc(n)}</td><td>${money(x.net)}</td><td>${money(y.net)}</td><td>${signed(y.net - x.net)}</td>` +
        `<td>${growth(y.net, x.net)}</td><td>${peakHour(y.hours)}</td><td>${y.orders}</td></tr>`;
    }).join("");
    return `<h3>${esc(what)} breakdown</h3><div class="scroll"><table class="tbl"><thead><tr><th>${esc(what)}</th>` +
      `<th>${T.a === null ? "Date A" : esc(label(T.a))}</th><th>${T.b === null ? "Date B" : esc(label(T.b))}</th>` +
      `<th>Change (B against A)</th><th>Growth</th><th>Peak hour (B)</th><th>B orders</th></tr></thead><tbody>` +
      `${body || '<tr><td colspan="7">No sales under the filters.</td></tr>'}</tbody></table></div>`;
  }
  function availability() {
    const days = [...new Set(hourlyRows().map(r => r[0]))].sort((x, y) => x - y);
    if (!days.length) return "No hourly data is loaded.";
    return `Hourly data is available from ${label(days[0])} to ${label(days[days.length - 1])}. Other dates show a note.`;
  }
  function view() {
    const a = T.a, b = T.b;
    const notes = [];
    for (const [name, d] of [["Date A", a], ["Date B", b]]) {
      if (d === null) notes.push(`${name}: choose a date.`);
      else if (!covered(d)) notes.push(`${name} (${label(d)}): no hourly data. The page keeps hourly sales for the last 14 business days and today.`);
    }
    const A = a === null ? null : dayBuckets(a), B = b === null ? null : dayBuckets(b);
    let body = "", totA = 0, totB = 0, ordA = 0, ordB = 0;
    for (let h = 0; h < hours; h++) {
      const x = A ? A[h] : { net: 0, orders: 0 }, y = B ? B[h] : { net: 0, orders: 0 };
      if (!x.net && !y.net) continue;
      totA += x.net; totB += y.net; ordA += x.orders; ordB += y.orders;
      body += `<tr><td>${clock(9 + h)}</td><td>${money(x.net)}</td><td>${money(y.net)}</td><td>${signed(y.net - x.net)}</td>` +
        `<td>${growth(y.net, x.net)}</td><td>${x.orders}</td><td>${y.orders}</td></tr>`;
    }
    const colA = a === null ? "Date A" : label(a), colB = b === null ? "Date B" : label(b);
    const total = `<tr class="tot"><td>Total</td><td>${money(totA)}</td><td>${money(totB)}</td><td>${signed(totB - totA)}</td>` +
      `<td>${growth(totB, totA)}</td><td>${ordA}</td><td>${ordB}</td></tr>`;
    const levelSelect = `<label>Break down by <select id="ht-level">` +
      LEVELS.map(([v, l]) => `<option value="${v}"${T.level === v ? " selected" : ""}>${esc(l)}</option>`).join("") + `</select></label>`;
    return `<section class="block"><h2>Hourly tracker</h2>` +
      `<p class="sub">Choose two dates to compare their sales hour by hour. The Sales tab's filters and channel apply.</p>` +
      `<div class="ht-dates"><label>Date A <input type="date" id="ht-a" value="${a === null ? "" : inputOfDay(a)}"></label> ` +
      `<label>Date B <input type="date" id="ht-b" value="${b === null ? "" : inputOfDay(b)}"></label> ${levelSelect}</div>` +
      `<p class="sub">${esc(availability())}</p>` +
      notes.map(n => `<p class="sub">${esc(n)}</p>`).join("") +
      `<h3>Top performers${b === null ? "" : ", " + esc(label(b))}</h3>${topBlock(b)}` +
      `<h3>Hour by hour</h3><div class="scroll"><table class="tbl"><thead><tr><th>Hour</th><th>${esc(colA)}</th><th>${esc(colB)}</th>` +
      `<th>Change (B against A)</th><th>Growth</th><th>A orders</th><th>B orders</th></tr></thead><tbody>` +
      `${body || '<tr><td colspan="7">No hourly sales for these dates under the filters.</td></tr>'}${body ? total : ""}` +
      `</tbody></table></div>${breakdownBlock(T.level)}</section>`;
  }
  if (typeof document !== "undefined" && document.addEventListener) {
    document.addEventListener("change", e => {
      if (!e.target) return;
      if (e.target.id === "ht-a") T.a = dayOfInput(e.target.value);
      else if (e.target.id === "ht-b") T.b = dayOfInput(e.target.value);
      else if (e.target.id === "ht-level") T.level = e.target.value;
      else return;
      if (typeof render === "function") render();
    });
  }
  if (typeof SUBS !== "undefined" && SUBS.sales && !SUBS.sales.some(x => x[0] === "hourly")) SUBS.sales.push(["hourly", "Hourly tracker"]);
  if (typeof salesPeriodView === "function") {
    const basePeriodHT = salesPeriodView;
    salesPeriodView = function (kind) { return kind === "hourly" ? view() : basePeriodHT.apply(this, arguments); };
  }
  window.FB_HOURLY_TRACKER = { view, dayOfInput, T };
})();
