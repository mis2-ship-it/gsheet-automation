// MD summary: the drivers show on every login, under the filters and the date, and the nightly analysis is always shown
// with its day. Hand-worked figures: Koramangala 13 L against 16 L last week (a drop of 3 L, 120% of the net change of
// -2.5 L); Virar 5 L against 4.5 L (a gain). Run from the repo root: node tests/test_md_summary.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 160) + ']' : '')); };
const DAYMS = 864e5, BASE = Date.UTC(2025, 0, 1);
const toDate = d => new Date(BASE + d * DAYMS);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAYMS);
const monthKey = d => (toDate(d).getUTCFullYear() - 2025) * 12 + toDate(d).getUTCMonth();
const monStart = mk => Math.round((Date.UTC(2025 + Math.floor(mk / 12), ((mk % 12) + 12) % 12, 1) - BASE) / DAYMS);
const D = dayOf(2026, 12, 10);
const DAY_MON = Array.from({ length: 800 }, (_, d) => monthKey(d));
// row: [day, store, brand, type, region, source, session, net (paise), gross, disc, orders]
const rows = [];
const row = (day, store, brand, region, source, lakh) => rows.push([day, store, brand, 0, region, source, 0, Math.round(lakh * 1e7), Math.round(lakh * 1e7), 0, 1]);
row(D, 1, 1, 1, 1, 10); row(D, 1, 1, 1, 2, 3); row(D, 2, 2, 2, 1, 5);
row(D - 7, 1, 1, 1, 1, 14); row(D - 7, 1, 1, 1, 2, 2); row(D - 7, 2, 2, 2, 1, 4.5);
const names = { 2: { 1: 'Frozen Bottle', 2: 'Madno' }, 4: { 1: 'KA', 2: 'MH' }, 5: { 1: 'Swiggy', 2: 'Zomato' } };
const M = { stores: [{ i: 1, name: 'Koramangala', a: 0, region: 'KA' }, { i: 2, name: 'Virar', a: 1, region: 'MH' }], ams: ['Reazul', 'Jitendra'] };
const STORE_ROWS = new Map([[1, rows.filter(r => r[1] === 1)], [2, rows.filter(r => r[1] === 2)]]);
const REPORT = { Y: D, day_label: '10 Dec 2026',
  rca: [{ section: 'Stores', text: 'Koramangala fell 3.00 L against last week', action: false }],
  actions: ['Review Koramangala staffing'] };
const sumOver = (rs, a, b, pass) => rs.reduce((t, r) => (r[0] >= a && r[0] <= b && pass(r) ? { net: t.net + r[7], orders: t.orders + r[10] } : t), { net: 0, orders: 0 });
function make(report) {
  const ctx = {
    console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, Promise, isFinite, Symbol,
    SUBS: { sales: [] }, salesPeriodView: () => '', render: () => {}, S: {}, PERIOD: { key: D }, M, STORE_ROWS, DAY_MON, monStart,
    loadGz: () => (report ? Promise.resolve(REPORT) : Promise.reject(new Error('not found'))),
    baseSales: () => rows,
    salesPass: r => !ctx.S.region || ctx.S.region === 'all' || r[4] === Number(ctx.S.region),
    aggFor: (rs, a, b, pass) => sumOver(rs, a, b, pass),
    aggByDim: (rs, a, b, pos, pass) => {
      const m = new Map();
      for (const r of rs) { if (r[0] < a || r[0] > b || !pass(r)) continue; const x = m.get(r[pos]) || { net: 0, orders: 0 }; x.net += r[7]; x.orders += r[10]; m.set(r[pos], x); }
      return m;
    },
    metrics: a => ({ net: a.net / 100, txn: a.orders, discPct: 0 }),
    nameOf: (pos, k) => (names[pos] || {})[k] || '?'
  };
  ctx.window = ctx;
  vm.createContext(ctx);
  vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'exec-summary.js'), 'utf8'), ctx);
  return ctx;
}
async function view(report, key, region) {
  const ctx = make(report);
  ctx.FB_EXS.load();
  await new Promise(r => setImmediate(r)); await new Promise(r => setImmediate(r));
  ctx.PERIOD.key = key; ctx.S.region = region;
  return ctx.FB_EXS.view();
}
(async () => {
  const KOR = '<td>Koramangala</td><td>₹16,00,000</td><td>₹13,00,000</td><td>−₹3,00,000</td><td>120%</td>';
  const noReport = await view(false, D);
  check('no report for this login: the headline cards still show', noReport.includes('Net sales') && noReport.includes('Average order'));
  check('no report for this login: the drivers still show, with the Koramangala drop and its share', noReport.includes('<h2>Drivers</h2>') && noReport.includes(KOR), noReport.slice(0, 80));
  check('no report for this login: the note says the analysis is not available for this login yet', noReport.includes('not available for this login yet'));

  const exact = await view(true, D);
  check('report, selected day, no filter: the analysis is shown with its day', exact.includes('Cause analysis for all India, 10 Dec 2026.') && exact.includes('Koramangala fell 3.00 L against last week'));
  check('report, selected day, no filter: the actions show, and the drivers too', exact.includes('Review Koramangala staffing') && exact.includes(KOR));
  check('report, selected day, no filter: no "not available" note', !exact.includes('not available for this login yet'));

  const filtered = await view(true, D, 1);
  check('report, with a region filter: the analysis is still shown, labelled for reference', filtered.includes('Latest cause analysis: all India, 10 Dec 2026.') && filtered.includes('Koramangala fell 3.00 L'));
  check('report, with a region filter: the drivers follow the filter (Virar is not in them)', filtered.includes('Koramangala') && !filtered.includes('Virar'));

  const earlier = await view(true, D - 3);
  check('report, an earlier day: the analysis is still shown, labelled for reference', earlier.includes('Latest cause analysis') && earlier.includes('Koramangala fell 3.00 L'));
  check('every case has the headline cards and the drivers', [noReport, exact, filtered, earlier].every(h => h.includes('Net sales') && h.includes('<h2>Drivers</h2>')));
  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
