/* Overall rating: its own top tab (Swiggy and Zomato, combined and each), with a monthly table and chart, and a monthly table
   and chart on each rating tab (Swiggy, Zomato, Google). A month shows its rated orders, average rating, BT (1 and 2 stars) and
   Awesome (5 stars). The page's filters apply (brand, region, store type, store). Loaded after the rating scripts. */
(function () {
  if (typeof ratingView !== "function") return;
  const MON3 = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const mLabel = k => `${MON3[k % 12]} ${2025 + Math.floor(k / 12)}`;
  const esc2 = s => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const plat = name => M.platforms.indexOf(name);
  const ovMonths = () => [...new Set(RAT.rows.map(r => DAY_MON[r[0]]))].sort((a, b) => a - b);
  // A rating row: [day, store, brand, type, region, platform, rated, rating sum x100, orders, s1..s5, issues, c0..c5]
  const ovRows = (ps, k) => RAT.rows.filter(r => ps.some(p => ratingPass(r, p)) && (k === null || DAY_MON[r[0]] === k));
  function ovAgg(rows) {
    const t = { rated: 0, rsum: 0, orders: 0, s1: 0, s2: 0, s5: 0 };
    for (const r of rows) { t.rated += r[6]; t.rsum += r[7]; t.orders += r[8]; t.s1 += r[9]; t.s2 += r[10]; t.s5 += r[13]; }
    return t;
  }
  const ovMetrics = t => (t.rated ? { rated: t.rated, orders: t.orders, avg: t.rsum / 100 / t.rated,
    bt: (t.s1 + t.s2) / t.rated * 100, awe: t.s5 / t.rated * 100 } : null);
  const f2 = v => (v === null || v === undefined ? "—" : v.toFixed(2));
  const p1 = v => (v === null || v === undefined ? "—" : v.toFixed(1) + "%");
  const n0 = v => (v === null || v === undefined ? "—" : Math.round(v).toLocaleString("en-IN"));
  const tableOf = (heads, rows) => `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead>` +
    `<tbody>${rows.join("") || `<tr><td colspan="${heads.length}" class="muted">No ratings for these filters.</td></tr>`}</tbody></table></div>`;

  // The average rating by month, one line for each series (the scale is 1 to 5).
  function lineChart(months, series) {
    const W = 720, H = 200, L = 40, R = 12, T = 16, B = 28;
    const x = i => (months.length <= 1 ? L + (W - L - R) / 2 : L + i * (W - L - R) / (months.length - 1));
    const y = v => T + (5 - v) / 4 * (H - T - B);
    let svg = `<svg viewBox="0 0 ${W} ${H}" width="100%" role="img" aria-label="Average rating by month">`;
    for (let v = 1; v <= 5; v++) svg += `<text x="${L - 6}" y="${y(v) + 4}" text-anchor="end" font-size="10" style="fill:var(--ink-2)">${v}</text>`;
    months.forEach((k, i) => { svg += `<text x="${x(i).toFixed(1)}" y="${H - 8}" text-anchor="middle" font-size="10" style="fill:var(--ink-2)">${esc2(mLabel(k))}</text>`; });
    for (const s of series) {
      const pts = s.values.map((v, i) => (v === null ? null : `${x(i).toFixed(1)},${y(v).toFixed(1)}`)).filter(Boolean);
      if (pts.length) svg += `<polyline points="${pts.join(" ")}" fill="none" stroke="${s.color}" stroke-width="2"/>`;
      s.values.forEach((v, i) => { if (v !== null) svg += `<circle cx="${x(i).toFixed(1)}" cy="${y(v).toFixed(1)}" r="3" fill="${s.color}"/>`; });
    }
    return svg + `</svg><p class="muted">` + series.map(s => `<span style="color:${s.color};margin-right:14px">● ${esc2(s.label)}</span>`).join("") + `</p>`;
  }

  // The Overall rating tab: the whole period for Swiggy, Zomato and both together, then the months.
  function overallView() {
    if (!M.has_ratings || !RAT) return `<section class="empty"><h2>Overall rating</h2><p>Ratings are not connected yet.</p></section>`;
    const sw = plat("Swiggy"), zo = plat("Zomato");
    const groups = [["Swiggy", [sw]], ["Zomato", [zo]], ["Swiggy + Zomato", [sw, zo]]];
    const summary = groups.map(([name, ps]) => {
      const m = ovMetrics(ovAgg(ovRows(ps, null)));
      return `<tr><td>${esc2(name)}</td><td>${n0(m && m.rated)}</td><td>${f2(m && m.avg)}</td><td>${p1(m && m.bt)}</td><td>${p1(m && m.awe)}</td></tr>`;
    });
    const months = ovMonths();
    const monthRows = months.map(k => {
      const cells = groups.map(([, ps]) => { const m = ovMetrics(ovAgg(ovRows(ps, k))); return [m && m.rated, m && m.avg, m && m.bt, m && m.awe]; });
      return `<tr><td>${esc2(mLabel(k))}</td>` + cells.map(c => `<td>${n0(c[0])}</td><td>${f2(c[1])}</td><td>${p1(c[2])}</td><td>${p1(c[3])}</td>`).join("") + `</tr>`;
    });
    const series = [["Swiggy", sw, "#f97316"], ["Zomato", zo, "#e11d48"]].map(([label, p, color]) => ({
      label, color, values: months.map(k => { const m = ovMetrics(ovAgg(ovRows([p], k))); return m ? m.avg : null; }) }));
    return `<section class="block"><h2>Overall rating performance</h2>` +
      `<p class="sub">Swiggy and Zomato over the whole period in the file, under the filters at the top.</p>` +
      tableOf(["Platform", "Rated orders", "Average rating", "BT (1 and 2 stars) %", "Awesome (5 stars) %"], summary) + `</section>` +
      `<section class="block"><h2>Monthly performance</h2><p class="sub">Each month: rated orders, average rating, BT and Awesome, for Swiggy, Zomato and both together.</p>` +
      tableOf(["Month", "Swiggy rated", "Swiggy average", "Swiggy BT %", "Swiggy Awesome %", "Zomato rated", "Zomato average", "Zomato BT %", "Zomato Awesome %",
               "Both rated", "Both average", "Both BT %", "Both Awesome %"], monthRows) + `</section>` +
      `<section class="block"><h2>Average rating by month</h2>${lineChart(months, series)}</section>`;
  }

  // The monthly table and chart of one platform, for its rating tab.
  function platformMonthly(name) {
    const p = plat(name);
    if (p < 0) return "";
    const months = ovMonths();
    const items = months.map(k => ({ k, m: ovMetrics(ovAgg(ovRows([p], k))) }));
    const shown = items.filter(x => x.m);
    const rows = shown.map((x, i) => {
      const prev = i > 0 ? shown[i - 1].m : null;
      const chg = prev && x.m ? x.m.avg - prev.avg : null;
      return `<tr><td>${esc2(mLabel(x.k))}</td><td>${n0(x.m.rated)}</td><td>${f2(x.m.avg)}</td><td>${p1(x.m.bt)}</td><td>${p1(x.m.awe)}</td>` +
        `<td>${chg === null ? "—" : (chg >= 0 ? "+" : "−") + Math.abs(chg).toFixed(2)}</td></tr>`;
    });
    return `<section class="block"><h2>Monthly performance: ${esc2(name)}</h2>` +
      `<p class="sub">Each month with ratings, under the filters at the top.</p>` +
      tableOf(["Month", "Rated orders", "Average rating", "BT (1 and 2 stars) %", "Awesome (5 stars) %", "Change vs previous month"], rows) +
      `<div style="margin-top:12px">${lineChart(months, [{ label: name, color: "#2563eb", values: items.map(x => (x.m ? x.m.avg : null)) }])}</div></section>`;
  }

  // The top tab, and the rating tabs.
  const renderHeaderBase = renderHeader;
  renderHeader = function () {
    renderHeaderBase();
    const l1 = document.getElementById("l1");
    if (l1 && !l1.querySelector('[data-top="overall"]')) {
      l1.insertAdjacentHTML("beforeend", `<button data-top="overall" aria-pressed="${S.top === "overall"}">Overall rating</button>`);
    }
  };
  const renderBaseOverall = render;
  render = function () {
    if (S.top !== "overall") return renderBaseOverall();
    if (!M) return;
    renderHeader();
    renderFilters();
    setPeriodBar("month", null, null, false);
    renderPeriodBar();
    document.getElementById("view").innerHTML = overallView();
    renderNote();
  };
  document.addEventListener("click", e => {
    if (!e.target.closest('[data-top="overall"]')) return;
    S.top = "overall";
    render();
  });
  const ratingViewBase = ratingView;
  ratingView = function (platformName) {
    const base = ratingViewBase(platformName);
    if (!M.has_ratings || !RAT) return base;
    return base + platformMonthly(platformName);
  };
  window.FB_OV = { overallView, platformMonthly, ovMonths, ovAgg, ovMetrics, ovRows };
})();
