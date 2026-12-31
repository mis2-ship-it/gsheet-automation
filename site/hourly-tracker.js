/* Hourly tracker (Sales tab sub-tab): pick two dates and compare their sales hour by hour. The page's filters and the
   channel chosen in the Sales tab apply. Hourly data covers the last 14 business days and today, so a date outside that
   shows a note. Loaded after the page scripts. */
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
  const T = { a: dayOfInput("2025-12-31"), b: dayOfInput("2026-12-31") };
  const hours = typeof DAY_HOURS !== "undefined" ? DAY_HOURS : 20;
  // The Sales tab's filters, and the channel (In Store is source 0).
  const chanOk = r => { const c = typeof FB_SALES_CH !== "undefined" ? FB_SALES_CH.value : "all"; return c === "all" || (c === "offline" ? r[5] === 0 : r[5] !== 0); };
  const pass = r => (S.type === "all" || r[3] === +S.type) && (S.brand === "all" || r[2] === +S.brand) &&
    (S.region === "all" || r[4] === +S.region) && (S.session === "all" || r[6] === +S.session) &&
    (S.source === "all" || r[5] === +S.source) && (S.store === "all" || r[1] === +S.store) && chanOk(r);
  // Hourly rows: [day, store, brand, type, region, source, session, hour, net (paise), gross, disc, orders].
  function dayBuckets(day) {
    const b = Array.from({ length: hours }, () => ({ net: 0, orders: 0 }));
    for (const r of typeof HOURLY !== "undefined" && HOURLY ? HOURLY : []) {
      if (r[0] !== day || !pass(r) || !b[r[7]]) continue;
      b[r[7]].net += r[8]; b[r[7]].orders += r[11];
    }
    return b;
  }
  const covered = day => (typeof HOURLY !== "undefined" && HOURLY ? HOURLY : []).some(r => r[0] === day);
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
    return `<section class="block"><h2>Hourly tracker</h2>` +
      `<p class="sub">Choose two dates to compare their sales hour by hour. The Sales tab's filters and channel apply.</p>` +
      `<div class="ht-dates"><label>Date A <input type="date" id="ht-a" value="${a === null ? "" : inputOfDay(a)}"></label> ` +
      `<label>Date B <input type="date" id="ht-b" value="${b === null ? "" : inputOfDay(b)}"></label></div>` +
      notes.map(n => `<p class="sub">${esc(n)}</p>`).join("") +
      `<div class="scroll"><table class="tbl"><thead><tr><th>Hour</th><th>${esc(colA)}</th><th>${esc(colB)}</th>` +
      `<th>Change (B against A)</th><th>Growth</th><th>A orders</th><th>B orders</th></tr></thead><tbody>` +
      `${body || '<tr><td colspan="7">No hourly sales for these dates under the filters.</td></tr>'}${body ? total : ""}` +
      `</tbody></table></div></section>`;
  }
  if (typeof document !== "undefined" && document.addEventListener) {
    document.addEventListener("change", e => {
      if (!e.target) return;
      if (e.target.id === "ht-a") T.a = dayOfInput(e.target.value);
      else if (e.target.id === "ht-b") T.b = dayOfInput(e.target.value);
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
