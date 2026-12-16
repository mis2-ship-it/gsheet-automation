/* Product Level, day-wise by city: pick a category, and see its sales (or orders) by city, with the dates across the top,
   oldest to latest. Rows are the cities from the store city file. Uses the product rows Product Level already loads
   (FB_PRODUCT.PL), so it follows the product tab's own data. Wraps salesPeriodView() for the product tab. */
(function () {
  if (typeof salesPeriodView !== "function" || window.FB_PRODUCT_CITY) return;
  const PC = { cat: "all", metric: "net", days: 14 };
  const MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const esc = s => String(s == null ? "" : s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;" }[c]));
  const BASE = Date.UTC(2025, 0, 1), DAY = 86400000;
  const dayLabel = d => { const x = new Date(BASE + d * DAY); return `${x.getUTCDate()} ${MON[x.getUTCMonth()]}`; };
  const fmt = v => (v ? Math.round(v).toLocaleString("en-IN") : "–");

  function block() {
    const P = window.FB_PRODUCT;
    if (!P || !window.FB_CITY) return "";
    const PL = P.PL;
    if (!PL.rows) {
      if (P.plLoad) P.plLoad();
      return `<section class="block"><h2>Day-wise by city</h2><p class="muted">Loading the product sales.</p></section>`;
    }
    if (!PL.rows.length) return "";
    const rows = PL.rows;
    const cats = [...new Set(rows.map(r => r.cat))].filter(Boolean).sort();
    const maxDay = rows.reduce((mx, r) => Math.max(mx, r.day), -Infinity);
    const last = Math.min(typeof PERIOD !== "undefined" && PERIOD && PERIOD.key != null ? PERIOD.key : maxDay, maxDay);
    const days = Array.from({ length: PC.days }, (_, i) => last - PC.days + 1 + i);
    const first = days[0];
    const cell = new Map(), cityTotal = new Map();
    for (const r of rows) {
      if (PC.cat !== "all" && r.cat !== PC.cat) continue;
      if (r.day < first || r.day > last) continue;
      const v = PC.metric === "orders" ? r.orders : r.net;
      const city = FB_CITY.cityOf(r.branch);
      const key = city + "|" + r.day;
      cell.set(key, (cell.get(key) || 0) + v);
      cityTotal.set(city, (cityTotal.get(city) || 0) + v);
    }
    const cities = [...cityTotal.keys()].sort((a, b) => cityTotal.get(b) - cityTotal.get(a));
    const colTotal = days.map(d => cities.reduce((t, c) => t + (cell.get(c + "|" + d) || 0), 0));
    const grand = colTotal.reduce((t, v) => t + v, 0);
    const body = cities.map(c => `<tr><td>${esc(c)}</td>` + days.map(d => `<td>${fmt(cell.get(c + "|" + d))}</td>`).join("") +
      `<td><b>${fmt(cityTotal.get(c))}</b></td></tr>`).join("");
    const total = `<tr class="tot"><td>Total</td>` + colTotal.map(v => `<td>${fmt(v)}</td>`).join("") + `<td><b>${fmt(grand)}</b></td></tr>`;
    const unit = PC.metric === "orders" ? "Orders" : "Net sales, ₹";
    const sel = (attr, opts) => `<select ${attr}>${opts.map(([v, l, on]) => `<option value="${esc(v)}"${on ? " selected" : ""}>${esc(l)}</option>`).join("")}</select>`;
    const controls = `<div class="pc-controls">` +
      `<label class="mt-f"><span class="muted">Category</span>${sel("data-pc-cat", [["all", "All categories", PC.cat === "all"], ...cats.map(c => [c, c, PC.cat === c])])}</label> ` +
      `<label class="mt-f"><span class="muted">Measure</span>${sel("data-pc-metric", [["net", "Net sales", PC.metric === "net"], ["orders", "Orders", PC.metric === "orders"]])}</label> ` +
      `<label class="mt-f"><span class="muted">Days</span>${sel("data-pc-days", [["7", "7", PC.days === 7], ["14", "14", PC.days === 14], ["31", "31", PC.days === 31]])}</label></div>`;
    const head = `<th>City</th>` + days.map(d => `<th>${dayLabel(d)}</th>`).join("") + `<th>Total</th>`;
    return `<section class="block"><h2>Day-wise by city</h2>` +
      `<p class="sub">${esc(unit)} of ${PC.cat === "all" ? "all categories" : esc(PC.cat)}, by city, for the last ${PC.days} days to ${dayLabel(last)}. ` +
      `Orders count an order once for each item line of the category. Dates run oldest to latest.</p>${controls}` +
      (cities.length ? `<div class="scroll"><table class="tbl"><thead><tr>${head}</tr></thead><tbody>${body}${total}</tbody></table></div>`
                     : `<p class="muted">No sales for this category in these days.</p>`) + `</section>`;
  }

  document.addEventListener("change", e => {
    const el = e.target;
    if (!el || !el.dataset) return;
    if (el.dataset.pcCat !== undefined) PC.cat = el.value;
    else if (el.dataset.pcMetric !== undefined) PC.metric = el.value;
    else if (el.dataset.pcDays !== undefined) PC.days = +el.value;
    else return;
    render();
  });

  const salesPeriodViewPc = salesPeriodView;
  salesPeriodView = function (kind) {
    const out = salesPeriodViewPc(kind);
    if (kind !== "product") return out;
    try {
      return out + block();
    } catch (err) {
      return out + `<section class="block"><h2>Day-wise by city</h2><p class="muted">This view could not be built: ${esc(err.message)}</p></section>`;
    }
  };
  window.FB_PRODUCT_CITY = { block, PC };
})();
