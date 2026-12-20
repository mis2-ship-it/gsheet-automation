/* Product Level, day-wise by city: pick a category and a measure. Cities run down the side, the dates across the top,
   oldest to latest. Measures: Net sales, Orders, Qty, Discount, Dis % (discount over gross sales). Rows are the cities
   from the store city file. Uses the product rows Product Level already loads (FB_PRODUCT.PL). The block goes after the
   region section. Wraps salesPeriodView() for the product tab. */
(function () {
  if (typeof salesPeriodView !== "function" || window.FB_PRODUCT_CITY) return;
  const PC = { cat: "all", metric: "net", days: 14 };
  const MEASURES = [["net", "Net sales (₹)"], ["orders", "Orders"], ["qty", "Qty"], ["disc", "Discount (₹)"], ["discpct", "Dis %"]];
  const MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const esc = s => String(s == null ? "" : s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;" }[c]));
  const BASE = Date.UTC(2025, 0, 1), DAY = 86400000;
  const dayLabel = d => { const x = new Date(BASE + d * DAY); return `${x.getUTCDate()} ${MON[x.getUTCMonth()]}`; };
  const acc = () => ({ net: 0, orders: 0, qty: 0, disc: 0, gross: 0 });
  const addTo = (a, r) => { a.net += r.net || 0; a.orders += r.orders || 0; a.qty += r.qty || 0; a.disc += r.disc || 0; a.gross += r.gross || 0; };
  const value = (a, m) => (m === "orders" ? a.orders : m === "qty" ? a.qty : m === "disc" ? a.disc :
    m === "discpct" ? (a.gross ? (a.disc / a.gross) * 100 : null) : a.net);
  const show = (v, m) => {
    if (v === null || v === undefined || !isFinite(v)) return "–";
    if (m === "discpct") return v.toFixed(1) + "%";
    return v ? Math.round(v).toLocaleString("en-IN") : "–";
  };

  function block() {
    const P = window.FB_PRODUCT;
    if (!P || !window.FB_CITY) return "";
    const PL = P.PL;
    if (!PL.rows) {
      if (P.plLoad) P.plLoad();
      return `<section class="block"><h2>Day-wise by city</h2><p class="muted">Loading the product sales.</p></section>`;
    }
    if (!PL.rows.length) return "";
    const rows = PL.rows, m = PC.metric;
    // product.js exports plPass; an older product.js without it gets the same rules here.
    const any = (v, all) => v === undefined || v === "all" || v === all;
    const pass = P.plPass || ((r, s, from, to) => r.day >= from && r.day <= to &&
      any(s.brand, r.brand) && any(s.region, r.region) && any(s.type, r.type) && any(s.store, r.branch) && any(s.am, r.am));
    const cats = [...new Set(rows.map(r => r.cat))].filter(Boolean).sort();
    const maxDay = rows.reduce((mx, r) => Math.max(mx, r.day), -Infinity);
    const last = Math.min(typeof PERIOD !== "undefined" && PERIOD && PERIOD.key != null ? PERIOD.key : maxDay, maxDay);
    const days = Array.from({ length: PC.days }, (_, i) => last - PC.days + 1 + i);
    const first = days[0];
    const cell = new Map(), byCity = new Map(), byDay = new Map(), grand = acc();
    for (const r of rows) {
      if (PC.cat !== "all" && r.cat !== PC.cat) continue;
      // The Product Level filters (brand, region, store type, store name, area manager) and the day window.
      if (!pass(r, PL, first, last)) continue;
      const city = FB_CITY.cityOf(r.branch), key = city + "|" + r.day;
      if (!cell.has(key)) cell.set(key, acc());
      addTo(cell.get(key), r);
      if (!byCity.has(city)) byCity.set(city, acc());
      addTo(byCity.get(city), r);
      if (!byDay.has(r.day)) byDay.set(r.day, acc());
      addTo(byDay.get(r.day), r);
      addTo(grand, r);
    }
    const cities = [...byCity.keys()].sort((a, b) => byCity.get(b).net - byCity.get(a).net);
    const unit = (MEASURES.find(x => x[0] === m) || MEASURES[0])[1];
    const sel = (attr, opts) => `<select ${attr}>${opts.map(([v, l, on]) => `<option value="${esc(v)}"${on ? " selected" : ""}>${esc(l)}</option>`).join("")}</select>`;
    const controls = `<div class="pc-controls">` +
      `<label class="mt-f"><span class="muted">Category</span>${sel("data-pc-cat", [["all", "All categories", PC.cat === "all"], ...cats.map(c => [c, c, PC.cat === c])])}</label> ` +
      `<label class="mt-f"><span class="muted">Measure</span>${sel("data-pc-metric", MEASURES.map(([v, l]) => [v, l, m === v]))}</label> ` +
      `<label class="mt-f"><span class="muted">Days</span>${sel("data-pc-days", [["7", "7", PC.days === 7], ["14", "14", PC.days === 14], ["31", "31", PC.days === 31]])}</label></div>`;
    const head = `<th>City</th>` + days.map(d => `<th>${dayLabel(d)}</th>`).join("") + `<th>Total</th>`;
    const body = cities.map(c => `<tr><td>${esc(c)}</td>` +
      days.map(d => `<td>${show(value(cell.get(c + "|" + d) || acc(), m), m)}</td>`).join("") +
      `<td><b>${show(value(byCity.get(c), m), m)}</b></td></tr>`).join("");
    const total = `<tr class="tot"><td>Total</td>` +
      days.map(d => `<td>${show(value(byDay.get(d) || acc(), m), m)}</td>`).join("") + `<td><b>${show(value(grand, m), m)}</b></td></tr>`;
    return `<section class="block"><h2>Day-wise by city</h2>` +
      `<p class="sub">${esc(unit)} of ${PC.cat === "all" ? "all categories" : esc(PC.cat)}, by city, for the last ${PC.days} days to ${dayLabel(last)}. ` +
      `Orders count an order once for each item line of the category. Dis % is discount over gross sales. Dates run oldest to latest. ` +
      `Follows the Product Level filters (brand, region, store type, store name, area manager).</p>${controls}` +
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
      return FB_CITY.placeAfterRegion(out, block());
    } catch (err) {
      return out + `<section class="block"><h2>Day-wise by city</h2><p class="muted">This view could not be built: ${esc(err.message)}</p></section>`;
    }
  };
  window.FB_PRODUCT_CITY = { block, PC, MEASURES };
})();
