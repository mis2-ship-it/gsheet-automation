/* Daily tab, sales by city: the selected day against last week's same weekday, by city, with the total. Uses the store
   sales rows under the page filters, and the store city file (FB_CITY). Money in paise in the rows; shown in rupees. */
(function () {
  if (typeof salesPeriodView !== "function" || window.FB_CITY_SALES) return;
  const esc = s => String(s == null ? "" : s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;" }[c]));
  const newAgg = () => ({ net: 0, gross: 0, disc: 0, orders: 0, prev: 0, stores: new Set() });
  const pct = (a, b) => (b ? (a / b) * 100 : null);

  function block() {
    if (!window.FB_CITY) return "";
    if (FB_CITY.state().error) return `<section class="block"><h2>Sales by city</h2><p class="muted">${esc(FB_CITY.state().error)}</p></section>`;
    const day = typeof PERIOD !== "undefined" && PERIOD && PERIOD.key != null ? PERIOD.key : M.last_day;
    const end = Math.min(day, M.last_day), lastWeek = end - 7;
    const nameOf = new Map((M.stores || []).map(s => [s.i, s.name]));
    const agg = new Map();
    const get = c => { let a = agg.get(c); if (!a) agg.set(c, a = newAgg()); return a; };
    for (const [i, rows] of STORE_ROWS) {
      const city = FB_CITY.cityOf(nameOf.get(i) || ("Store " + i));
      for (const r of rows) {
        if (!salesPass(r)) continue;
        if (r[0] === end) {
          const a = get(city);
          a.net += r[7]; a.gross += r[8]; a.disc += r[9]; a.orders += r[10];
          if (r[7] > 0) a.stores.add(i);
        } else if (r[0] === lastWeek) {
          get(city).prev += r[7];
        }
      }
    }
    const cities = [...agg.entries()].filter(([, a]) => a.net > 0 || a.prev > 0)
      .sort((p, q) => q[1].net - p[1].net);
    const tot = newAgg();
    for (const [, a] of cities) {
      tot.net += a.net; tot.gross += a.gross; tot.disc += a.disc; tot.orders += a.orders; tot.prev += a.prev;
      a.stores.forEach(s => tot.stores.add(s));
    }
    const cells = a => {
      const net = a.net / 100, prev = a.prev / 100;
      const wow = a.prev ? dlt(rel(net, prev), "%", true) : "—";
      return `<td>${a.stores.size}</td><td>${inr(net)}</td><td>${wow}</td><td>${num(a.orders)}</td>` +
        `<td>${inr(a.disc / 100)}</td><td>${a.gross ? (pct(a.disc, a.gross)).toFixed(1) + "%" : "—"}</td>` +
        `<td>${a.orders ? inr(net / a.orders) : "—"}</td>`;
    };
    const rowsHtml = cities.map(([c, a]) => `<tr><td>${esc(c)}</td>${cells(a)}</tr>`).join("");
    const totalRow = `<tr class="tot"><td>Total</td>${cells(tot)}</tr>`;
    const dayLabel = d => new Date(Date.UTC(2025, 0, 1) + d * 86400000).toLocaleDateString("en-IN", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
    const heads = ["City", "Stores selling", "Net sales", "WoW %", "Orders", "Discount", "Dis %", "AOV"];
    return `<section class="block"><h2>Sales by city</h2>` +
      `<p class="sub">${esc(dayLabel(end))}, against the same weekday last week. ${FB_CITY.cities().length ? "" : "The city file is not loaded yet, so the stores show as Unmapped."}</p>` +
      `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead>` +
      `<tbody>${rowsHtml || `<tr><td colspan="8" class="muted">No sales on this day under the filters.</td></tr>`}${totalRow}</tbody></table></div></section>`;
  }

  const salesPeriodViewCs = salesPeriodView;
  salesPeriodView = function (kind) {
    const out = salesPeriodViewCs(kind);
    if (kind !== "daily") return out;
    try {
      return FB_CITY.placeAfterRegion(out, block());
    } catch (err) {
      return out + `<section class="block"><h2>Sales by city</h2><p class="muted">This table could not be built: ${esc(err.message)}</p></section>`;
    }
  };
  window.FB_CITY_SALES = { block };
})();
