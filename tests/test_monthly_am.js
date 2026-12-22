// Monthly, By area manager: one table for the channel chosen above, with a chart of the same numbers on top.
// Area manager is the index into M.ams, as on the page. Store rows are paise. Run: node tests/test_monthly_am.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 160) + ']' : '')); };
const DAYMS = 864e5, BASE = Date.UTC(2025, 0, 1);
const toDate = d => new Date(BASE + d * DAYMS);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAYMS);
const monthKey = d => (toDate(d).getUTCFullYear() - 2025) * 12 + toDate(d).getUTCMonth();
const monStart = mk => Math.round((Date.UTC(2025 + Math.floor(mk / 12), ((mk % 12) + 12) % 12, 1) - BASE) / DAYMS);
const monEnd = mk => monStart(mk + 1) - 1;
const shiftMonths = (d, n) => { const t = toDate(d); return Math.round((Date.UTC(t.getUTCFullYear(), t.getUTCMonth() + n, t.getUTCDate()) - BASE) / DAYMS); };
const NOV = dayOf(2026, 11, 15);
const M = { stores: [{ i: 1, name: 'Koramangala', a: 0, region: 'KA' }, { i: 2, name: 'Virar', a: 1, region: 'MH' }],
  ams: ['Reazul', 'Jitendra'], sources: ['Swiggy', 'In Store'], last_day: dayOf(2026, 12, 19) };
// row: [day, store, brand, type, region, source, session, net (paise), gross, disc, orders]; source 0 Swiggy, 1 In Store
const r = (day, src, paise) => [day, 0, 0, 0, 0, src, 0, paise, paise, 0, 1];
const STORE_ROWS = new Map([
  [1, [r(dayOf(2026, 11, 5), 0, 100000), r(dayOf(2026, 11, 6), 1, 50000)]],   // Reazul: Swiggy ₹1,000, In Store ₹500
  [2, [r(dayOf(2026, 11, 7), 0, 30000), r(dayOf(2026, 11, 8), 1, 20000)]]    // Jitendra: Swiggy ₹300, In Store ₹200
]);
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, isFinite,
  M, STORE_ROWS, PERIOD: { key: NOV }, render: () => {}, salesPeriodView: () => '', summaryTable: () => '',
  salesPass: () => true, toDate, monStart, monEnd, shiftMonths,
  windowOf: (kind, k) => kind === 'monthly' ? [monStart(monthKey(k)), monEnd(monthKey(k))] : [k, k],
  num: x => Math.round(x).toLocaleString('en-IN'),
  setTimeout: () => 0, clearTimeout: () => {}, fetch: () => new Promise(() => {}),
  document: { addEventListener() {}, getElementById() { return null; }, createElement() { return { textContent: '', id: '' }; }, head: { appendChild() {} } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'insights.js'), 'utf8'), ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'dimension-charts.js'), 'utf8'), ctx);
const FB = ctx.FB_INS;
FB.INS.loaded = true;
const ids = ['mom', 'yoy', 'lm', 'l2m', 'l4m', 'l6m'];

ctx.FB_SALES_CH.value = 'all';
let h = FB.insAmTable('monthly', NOV, ids);
check('one table: a single group header, for All sales', (h.match(/<th colspan=/g) || []).length === 1 && h.includes('<th colspan="7">All sales</th>'), h.slice(0, 200));
check('no second copy of the table (no Offline or Online block)', !h.includes('Offline (In Store)</th>') && !h.includes('Online (other sources)</th>'));
check('the chart is on top of the table', h.startsWith('<section') && h.indexOf('<section') < h.indexOf('<table'));
check('the chart and the table name both managers', h.includes('Reazul') && h.includes('Jitendra'));
check('the chart title says which channel it shows', h.includes('<h2>Net by area manager, All sales</h2>'));

ctx.FB_SALES_CH.value = 'offline';
h = FB.insAmTable('monthly', NOV, ids);
check('Offline chosen: the one table is for Offline (In Store)', h.includes('<th colspan="7">Offline (In Store)</th>') && !h.includes('<th colspan="7">All sales</th>'));
check('Offline chosen: the chart title follows the channel', h.includes('<h2>Net by area manager, Offline (In Store)</h2>'));
ctx.FB_SALES_CH.value = 'all';
check('manager names come from the page list, not as numbers', !/<td>\s*\d+\s*<\/td>/.test(h.replace(/<table[\s\S]*/, '')));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
