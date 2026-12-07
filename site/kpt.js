/* ============ KPT and O2D tab ============
   A third top tab with two views: Day (the latest day in the order file) and Month to date.
   Tables by brand, region, source and session, then the stores over a limit, ranked by orders over a limit.
   KPT limit 12 min (order to ready). O2D limit 30 min (order to delivery). P80 is the time 80% of orders beat.
   Data: data/kpt.json.gz, built from sync_kpt.py. If the data cannot be loaded (usually an expired sign-in),
   the tab says so and offers a retry. Loaded after the main page script and the other tab scripts. */

SUBS.kpt = [["mtd", "Month to date"], ["ftd", "Day"], ["monthly", "Monthly"]];
const KPT_METRICS = [["kpt80", "KPT P80"], ["o2d80", "O2D P80"], ["kptOver", "KPT over 12"], ["o2dOver", "O2D over 30"], ["orders", "Orders"]];
const KPT_VIEW = { metric: "kpt80" };
// The value of the chosen metric for a group of orders (m from kptMetrics); null when there is nothing to measure.
function kptMetricValue(m, metric) {
  if (!m || !m.n) return null;
  if (metric === "kpt80") return m.kptP80;
  if (metric === "o2d80") return m.o2dP80;
  if (metric === "kptOver") return m.kOver / m.n * 100;
  if (metric === "o2dOver") return m.o2dN ? m.oOver / m.o2dN * 100 : null;
  return m.n;
}
const KPT_METRIC_NAME = Object.fromEntries(KPT_METRICS);
function kptMetricText(v, metric) {
  if (v === null || v === undefined) return "—";
  if (metric === "kptOver" || metric === "o2dOver") return v.toFixed(1) + "%";
  if (metric === "orders") return num(v);
  return v.toFixed(1) + " min";
}
// The change from the period before: points for the percentages, minutes for the times, orders for the counts.
function kptMetricChange(now, before, metric) {
  if (now === null || before === null) return "—";
  const d = now - before, sign = d >= 0 ? "+" : "−", a = Math.abs(d);
  if (metric === "kptOver" || metric === "o2dOver") return sign + a.toFixed(1) + " pts";
  if (metric === "orders") return sign + num(a);
  return sign + a.toFixed(1) + " min";
}
function kptMetricBar() {
  return `<div class="kpt-metrics" role="group" aria-label="Metric">` + KPT_METRICS.map(([id, l]) =>
    `<button data-kpt-metric="${id}" aria-pressed="${KPT_VIEW.metric === id}">${l}</button>`).join("") + `</div>`;
}
function kptBars(points, metric) {
  const vals = points.map(p => p.v).filter(v => v !== null);
  if (!vals.length) return `<p class="muted">No values for this metric in this period.</p>`;
  const W = 720, H = 180, TOP = 20, BOT = 26, max = Math.max(...vals) * 1.1 || 1, bw = W / points.length;
  let svg = `<svg viewBox="0 0 ${W} ${H}" width="100%" role="img" aria-label="${esc(KPT_METRIC_NAME[metric])}">`;
  points.forEach((p, i) => {
    const x = i * bw + bw * 0.2, w = bw * 0.6, cx = (x + w / 2).toFixed(1);
    if (p.v !== null) {
      const h = (p.v / max) * (H - TOP - BOT), y = H - BOT - h;
      svg += `<rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${w.toFixed(1)}" height="${h.toFixed(1)}" fill="#3B82F6"/>` +
        `<text x="${cx}" y="${(y - 4).toFixed(1)}" text-anchor="middle" font-size="10" style="fill:var(--ink)">${kptMetricText(p.v, metric)}</text>`;
    }
    svg += `<text x="${cx}" y="${H - 8}" text-anchor="middle" font-size="10" style="fill:var(--ink-2)">${esc(p.label)}</text>`;
  });
  return svg + `</svg>`;
}
// The orders of one group, for the daily and monthly tables: the table rows, latest first, each with its change.
function kptPeriodTable(heads, items) {
  const rows = items.slice().reverse().map((x, i, arr) => {
    const before = i + 1 < arr.length ? arr[i + 1].v : null;
    return `<tr><td>${esc(x.label)}</td><td>${num(x.m.n)}</td><td>${kptMetricText(x.v, KPT_VIEW.metric)}</td>` +
      `<td>${kptMetricChange(x.v, before, KPT_VIEW.metric)}</td></tr>`;
  }).join("");
  return `<div class="scroll"><table class="tbl"><thead><tr><th>${heads[0]}</th><th>Orders</th><th>${esc(KPT_METRIC_NAME[KPT_VIEW.metric])}</th>` +
    `<th>${heads[1]}</th></tr></thead><tbody>${rows}</tbody></table></div>`;
}
function kptMonthKey(day) { const dt = toDate(day); return (dt.getUTCFullYear() - 2025) * 12 + dt.getUTCMonth(); }
const KPT_MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const kptMonthLabel = k => `${KPT_MON[k % 12]} ${2025 + Math.floor(k / 12)}`;
// The days of a range, one item each (under the filters): the metric and the orders of the day.
function kptDailySection(lo, hi) {
  const byDay = new Map();
  for (const r of KPT.rows.filter(kptFilter(lo, hi))) { if (!byDay.has(r[0])) byDay.set(r[0], []); byDay.get(r[0]).push(r); }
  const items = [...byDay.keys()].sort((a, b) => a - b).map(d => { const m = kptMetrics(byDay.get(d));
    return { label: fmtDay(d), m: m, v: kptMetricValue(m, KPT_VIEW.metric) }; });
  return `<section class="block"><h2>Daily performance</h2>` +
    `<p class="sub">Each day of the month to date, under the filters at the top. Choose the metric.</p>${kptMetricBar()}` +
    (items.length ? kptBars(items, KPT_VIEW.metric) + kptPeriodTable(["Day", "Change vs previous day"], items)
      : `<p class="muted">No orders in this period.</p>`) + `</section>`;
}
// The months of the file, one item each (under the filters): the metric and the orders of the month.
function kptMonthlySection() {
  const byM = new Map();
  for (const r of KPT.rows.filter(kptFilter(0, KPT.lastDay))) { const k = kptMonthKey(r[0]); if (!byM.has(k)) byM.set(k, []); byM.get(k).push(r); }
  const items = [...byM.keys()].sort((a, b) => a - b).map(k => { const m = kptMetrics(byM.get(k));
    return { label: kptMonthLabel(k), m: m, v: kptMetricValue(m, KPT_VIEW.metric) }; });
  return `<section class="block"><h2>Monthly performance</h2>` +
    `<p class="sub">Each month in the file, under the filters at the top. Choose the metric.</p>` +
    (items.length ? kptBars(items, KPT_VIEW.metric) + kptPeriodTable(["Month", "Change vs previous month"], items)
      : `<p class="muted">No orders in the file for this login.</p>`) + `</section>`;
}

const KPT_LIMIT = { kpt: 12, o2d: 30 };
let KPT = null, KPT_LOADING = null, KPT_ERROR = null;

function ensureKpt() {
  if (KPT) return Promise.resolve();
  if (!KPT_LOADING) {
    KPT_ERROR = null;
    KPT_LOADING = loadGz("data/kpt.json.gz")
      .then(d => { KPT = d; KPT_LOADING = null; })
      .catch(err => { KPT_ERROR = (err && err.message) || "network error"; KPT_LOADING = null; });
  }
  return KPT_LOADING;
}

function p80(arr) {
  if (!arr.length) return null;
  const s = arr.slice().sort((a, b) => a - b);
  const pos = (s.length - 1) * 0.8, lo = Math.floor(pos), hi = Math.ceil(pos);
  return s[lo] + (s[hi] - s[lo]) * (pos - lo);
}

// Row: [day, store, brand, region, source, session, kpt_x10, o2d_x10 (-1 = missing)]
function kptMetrics(rows) {
  const kpt = [], o2d = [];
  let kOver = 0, oOver = 0, either = 0;
  for (const r of rows) {
    const k = r[6] / 10;
    const o = r[7] < 0 ? null : r[7] / 10;
    kpt.push(k);
    const kb = k > KPT_LIMIT.kpt;
    const ob = o !== null && o > KPT_LIMIT.o2d;
    if (kb) kOver++;
    if (o !== null) { o2d.push(o); if (ob) oOver++; }
    if (kb || ob) either++;
  }
  return { n: rows.length, kptP80: p80(kpt), o2dP80: p80(o2d), kOver, oOver, either, o2dN: o2d.length };
}

function kptFilter(lo, hi) {
  const brand = S.brand === "all" ? null : M.brands[+S.brand];
  const region = S.region === "all" ? null : M.regions[+S.region];
  const store = S.store === "all" ? null : (M.stores.find(x => x.i === +S.store) || {}).name;
  return r => r[0] >= lo && r[0] <= hi &&
    (!brand || KPT.brands[r[2]] === brand) &&
    (!region || KPT.regions[r[3]] === region) &&
    (!store || KPT.stores[r[1]] === store);
}

function kptRange(sub) {
  const last = KPT.lastDay;
  if (sub === "ftd") return [last, last];
  const dt = toDate(last);
  return [monStart((dt.getUTCFullYear() - 2025) * 12 + dt.getUTCMonth()), last];
}

const mins = v => (v === null ? "—" : v.toFixed(1));
const share = (c, n) => (n ? `${num(c)} (${Math.round((c / n) * 100)}%)` : "—");

function kptDimTable(title, rows, keyPos, names) {
  const groups = names.map(() => []);
  for (const r of rows) groups[r[keyPos]].push(r);
  const line = (name, m, cls) => `<tr class="${cls || ""}"><td>${esc(name)}</td><td>${num(m.n)}</td>` +
    `<td>${mins(m.kptP80)}</td><td>${share(m.kOver, m.n)}</td><td>${mins(m.o2dP80)}</td><td>${share(m.oOver, m.o2dN)}</td></tr>`;
  const body = line("Total", kptMetrics(rows), "tot") +
    names.map((name, i) => (groups[i].length ? line(name, kptMetrics(groups[i])) : "")).join("");
  return `<section class="block"><h2>By ${title}</h2>
    <div class="scroll"><table class="tbl"><thead><tr><th></th><th>Orders</th><th>KPT P80</th><th>KPT over 12</th>
    <th>O2D P80</th><th>O2D over 30</th></tr></thead><tbody>${body}</tbody></table></div></section>`;
}

function kptStoreTable(rows) {
  const groups = KPT.stores.map(() => []);
  for (const r of rows) groups[r[1]].push(r);
  const list = groups.map((g, i) => ({
    name: KPT.stores[i], m: kptMetrics(g), region: g.length ? KPT.regions[g[0][3]] : ""
  })).filter(x => x.m.n > 0 && ((x.m.kptP80 !== null && x.m.kptP80 > KPT_LIMIT.kpt) ||
    (x.m.o2dP80 !== null && x.m.o2dP80 > KPT_LIMIT.o2d)))
    .sort((a, b) => b.m.either - a.m.either);
  const body = list.map(x => `<tr><td>${esc(x.name)}</td><td>${esc(x.region)}</td><td>${num(x.m.n)}</td>
    <td>${mins(x.m.kptP80)}</td><td>${mins(x.m.o2dP80)}</td><td>${share(x.m.either, x.m.n)}</td></tr>`).join("") ||
    `<tr><td colspan="6" class="muted">No store is over a limit at P80 for this period.</td></tr>`;
  return `<section class="block"><h2>Stores over a limit at P80</h2>
    <p class="sub">KPT P80 over 12 min or O2D P80 over 30 min, ranked by orders over either limit.</p>
    <div class="scroll"><table class="tbl"><thead><tr><th>Store</th><th>Region</th><th>Orders</th><th>KPT P80</th>
    <th>O2D P80</th><th>Over a limit</th></tr></thead><tbody>${body}</tbody></table></div></section>`;
}

function kptView() {
  if (!M.has_kpt) {
    return `<section class="empty"><h2>KPT and O2D</h2>
      <p>KPT and O2D are not connected yet. The order-timing file is built each night and appears here once it is in the site.</p>
      <p class="muted">KPT is the time from order to ready. O2D is the time from order to delivery. The limits are 12 minutes for KPT and 30 minutes for O2D.</p></section>`;
  }
  if (!KPT) {
    if (KPT_ERROR) {
      return `<section class="empty"><h2>KPT and O2D</h2>
        <p>The KPT and O2D data could not be loaded.</p>
        <p class="muted">Usually the sign-in has expired. Refresh the page to sign in again, or try again below.</p>
        <p><button class="refresh" type="button" data-kpt-retry="1">Try again</button></p></section>`;
    }
    if (!KPT_LOADING) ensureKpt().then(() => render());
    return `<p class="muted" style="margin-top:16px">Loading KPT and O2D data…</p>`;
  }
  if (KPT.lastDay === null || !KPT.rows.length) {
    return `<section class="empty"><h2>KPT and O2D</h2><p>No online orders in the file for this login.</p></section>`;
  }
  const sub = S.sub === "ftd" || S.sub === "monthly" ? S.sub : "mtd";
  if (sub === "monthly") {
    return `<p class="sub" style="margin-top:14px">Monthly performance: every month in the file, under the filters at the top. KPT is order to ready, O2D is order to delivery.</p>` +
      kptMetricBar() + kptMonthlySection();
  }
  const [lo, hi] = kptRange(sub);
  const rows = KPT.rows.filter(kptFilter(lo, hi));
  const label = sub === "ftd" ? `Day: ${fmtLong(hi)}` : `Month to date: ${fmtDay(lo)} to ${fmtDay(hi)}`;
  const [mlo, mhi] = kptRange("mtd");
  const daily = sub === "ftd" ? kptDailySection(mlo, mhi) : "";
  return `<p class="sub" style="margin-top:14px">${label}. KPT is order to ready, O2D is order to delivery. ` +
    `P80 is the time that 80% of orders beat. "Over" counts the orders past the limit.</p>` +
    daily +
    kptDimTable("brand", rows, 2, KPT.brands) +
    kptDimTable("region", rows, 3, KPT.regions) +
    kptDimTable("source", rows, 4, KPT.sources) +
    kptDimTable("session", rows, 5, KPT.sessions) +
    kptStoreTable(rows);
}

const renderBase = render;
render = function () {
  if (S.top !== "kpt") return renderBase();
  if (!M) return;
  renderHeader();
  renderFilters();
  setPeriodBar("month", null, null, false);
  renderPeriodBar();
  document.getElementById("view").innerHTML = kptView();
  renderNote();
};

const renderHeaderBase = renderHeader;
renderHeader = function () {
  renderHeaderBase();
  const l1 = document.getElementById("l1");
  if (l1 && !l1.querySelector('[data-top="kpt"]')) {
    l1.insertAdjacentHTML("beforeend", `<button data-top="kpt" aria-pressed="${S.top === "kpt"}">KPT and O2D</button>`);
  }
};

document.addEventListener("click", e => {
  const mb = e.target.closest("[data-kpt-metric]");
  if (mb) { KPT_VIEW.metric = mb.getAttribute("data-kpt-metric"); render(); return; }
  if (e.target.closest("[data-kpt-retry]")) { KPT_ERROR = null; render(); return; }
  if (!e.target.closest('[data-top="kpt"]')) return;
  S.sub = "mtd";
  S.sel = null;
  render();
});
