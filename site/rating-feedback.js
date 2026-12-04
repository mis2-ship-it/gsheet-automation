/* Rating feedback, company level (Swiggy and Zomato combined): the categories with the most and the fewest rated orders, each
   with its share of the month's rated orders; the products with the most positive feedback (with the category underneath);
   and the complaint types. Data: data/ratings_items.json.gz (build_ratings_items.py). Used by the Monthly Presentation's
   rating section and by the Rating tab. A category named "0" in the ratings sheet is shown as "Unassigned". */
(function () {
  const RF = { loaded: false, loading: false, error: null, data: null };
  const esc = s => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const num = v => (v === null || v === undefined || !isFinite(v) ? "—" : Math.round(v).toLocaleString("en-IN"));
  const pct = v => (v === null || v === undefined || !isFinite(v) ? "—" : v.toFixed(1) + "%");
  const clean = name => { const s = String(name === undefined || name === null ? "" : name).trim(); return s === "" || s === "0" ? "Unassigned" : s; };
  const keyOf = mi => (2025 + Math.floor(mi / 12)) + "-" + String((mi % 12) + 1).padStart(2, "0");
  const said = list => (list || []).slice(0, 2).map(x => String(x)).join(" | ").slice(0, 160) || "—";
  const table = (heads, rows) => `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead>` +
    `<tbody>${rows.length ? rows.join("") : `<tr><td colspan="${heads.length}" class="muted">No rows for this month.</td></tr>`}</tbody></table></div>`;

  function load() {
    if (RF.loaded || RF.loading) return;
    RF.loading = true;
    if (typeof loadGz !== "function") { RF.error = "the data reader is not available"; RF.loaded = true; RF.loading = false; return; }
    loadGz("data/ratings_items.json.gz").then(d => {
      RF.data = d; RF.loaded = true; RF.loading = false; render();
    }).catch(e => {
      RF.error = String((e && e.message) || e); RF.loaded = true; RF.loading = false; render();
    });
  }
  // The categories of a month, with the same name merged: rated orders, average, positive and negative counts, and the
  // share of the month's rated orders.
  function categories(m) {
    const byName = new Map();
    for (const c of m.categories || []) {
      const name = clean(c.name);
      const x = byName.get(name) || { name, rated: 0, sum: 0, pos: 0, neg: 0 };
      x.rated += c.rated; x.sum += (c.avg || 0) * c.rated; x.pos += c.pos; x.neg += c.neg;
      byName.set(name, x);
    }
    const list = [...byName.values()];
    const total = list.reduce((a, c) => a + c.rated, 0);
    return list.map(c => ({ name: c.name, rated: c.rated, avg: c.rated ? c.sum / c.rated : null, pos: c.pos, neg: c.neg,
                            share: total ? (c.rated / total) * 100 : null }));
  }
  // The section for one month (mi: the month index, January 2025 is 0).
  function section(mi) {
    if (!RF.loaded) { load(); return `<p class="muted">Loading the rating feedback.</p>`; }
    if (RF.error || !RF.data) return `<p class="muted">Rating feedback is not in this site yet (${esc(RF.error || "no file")}).</p>`;
    const m = (RF.data.months || {})[keyOf(mi)];
    if (!m) return `<p class="muted">No rating feedback for ${esc(keyOf(mi))}.</p>`;
    const cats = categories(m);
    const top = cats.slice().sort((p, q) => q.rated - p.rated).slice(0, 5);
    const bottom = cats.slice().sort((p, q) => p.rated - q.rated).slice(0, 5);
    const catRow = (c, cls) => `<tr class="${cls}"><td>${esc(c.name)}</td><td>${num(c.rated)}</td><td>${pct(c.share)}</td>` +
      `<td>${c.avg === null ? "—" : c.avg.toFixed(2)}</td><td>${pct(c.rated ? (c.pos / c.rated) * 100 : null)}</td></tr>`;
    const catHeads = ["Category", "Rated orders", "Contribution to rated orders", "Average rating", "Positive %"];
    const pos = (m.items || []).filter(x => x.rated >= 5).sort((p, q) => q.pos / q.rated - p.pos / p.rated).slice(0, 5);
    const posRows = pos.map(x => `<tr><td>${esc(x.name)}<div class="muted" style="font-size:12px">${esc(clean(x.category))}</div></td>` +
      `<td>${num(x.rated)}</td><td>${x.avg.toFixed(2)}</td><td style="color:var(--up)">${pct((x.pos / x.rated) * 100)}</td>` +
      `<td>${esc(said(x.positive))}</td></tr>`);
    const neg = (m.complaints || []).slice().sort((p, q) => q.count - p.count).slice(0, 5);
    const negRows = neg.map(x => `<tr><td>${esc(x.name)}</td><td>${num(x.count)}</td><td>${esc(said(x.sample))}</td></tr>`);
    return `<h3>Top 5 categories by rated orders</h3>${table(catHeads, top.map(c => catRow(c, "rf-top")))}` +
      `<h3>Bottom 5 categories by rated orders</h3>${table(catHeads, bottom.map(c => catRow(c, "rf-bottom")))}` +
      `<h3>Top positive feedback by product</h3>${table(["Product", "Rated orders", "Average rating", "Positive %", "What customers said"], posRows)}` +
      `<h3>Bottom negative feedback by complaint</h3>${table(["Complaint", "Orders", "What customers said"], negRows)}`;
  }
  // The Rating tab's block for one platform. Google reviews have no product columns.
  function tabSection(platform, mi) {
    if (platform === "Google") {
      return `<section class="block"><h2>Product and category feedback</h2><p class="muted">Google reviews have no product columns, so product feedback is not shown for Google.</p></section>`;
    }
    return `<section class="block"><h2>Product and category feedback</h2><p class="sub">Swiggy and Zomato combined: the feedback file is not split by platform.</p>${section(mi)}</section>`;
  }

  window.FB_RF = { RF, load, section, tabSection, categories, clean, keyOf };

  // The Rating tab: the feedback block is added under the tab's own content.
  if (typeof ratingView === "function") {
    const rfBase = ratingView;
    ratingView = function (platformName) {
      const base = rfBase(platformName);
      if (typeof M === "undefined" || !M || !M.has_ratings || typeof RM === "undefined" || !RM) return base;
      return base + tabSection(platformName, RM.a);
    };
  }
})();
