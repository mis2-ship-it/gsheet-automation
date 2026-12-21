// Region and store performance: the channel slicer reaches the table (Monthly and Daily), and Daily shows L3W.
// Hand-worked figures. Store rows are in paise; the table shows rupees.
// Run from the repo root: node tests/test_insights_region.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAYMS = 864e5, BASE = Date.UTC(2025, 0, 1);
const toDate = d => new Date(BASE + d * DAYMS);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAYMS);
const monthKey = d => (toDate(d).getUTCFullYear() - 2025) * 12 + toDate(d).getUTCMonth();
const monStart = mk => Math.round((Date.UTC(2025 + Math.floor(mk / 12), ((mk % 12) + 12) % 12, 1) - BASE) / DAYMS);
const monEnd = mk => monStart(mk + 1) - 1;
const shiftMonths = (d, n) => { const t = toDate(d); return Math.round((Date.UTC(t.getUTCFullYear(), t.getUTCMonth() + n, t.getUTCDate()) - BASE) / DAYMS); };
const windowOf = (kind, k) => kind === 'monthly' ? [monStart(monthKey(k)), monEnd(monthKey(k))] : kind === 'weekly' ? [k, k + 6] : [k, k];
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, isFinite,
  setTimeout: () => 0, clearTimeout: () => {}, fetch: () => new Promise(() => {}),   // the store prefetch is off in the test
  M: { stores: [{ i: 1, name: 'Koramangala', a: 'Reazul', region: 'KA' }, { i: 2, name: 'Virar', a: 'Jitendra', region: 'MH' }],
       sources: ['Swiggy', 'In Store'], last_day: dayOf(2026, 12, 19) },
  STORE_ROWS: new Map(), PERIOD: { key: null }, render: () => {}, salesPeriodView: () => '', salesPass: () => true,
  toDate, monStart, monEnd, shiftMonths, windowOf,
  num: x => Math.round(x).toLocaleString('en-IN'),
  document: { addEventListener() {}, getElementById() { return null; }, createElement() { return { textContent: '', id: '' }; }, head: { appendChild() {} } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'insights.js'), 'utf8'), ctx);
const FB = ctx.FB_INS;
FB.INS.loaded = true;
// row: [day, store, brand, type, region, source, session, net (paise), gross, disc, orders, lines]; source 0 Swiggy, 1 In Store
const r = (day, src, paise) => [day, 0, 0, 0, 0, src, 0, paise, 0, 0, 0, 1];
ctx.STORE_ROWS.set(1, [r(dayOf(2026, 11, 5), 0, 100000), r(dayOf(2026, 11, 6), 1, 50000), r(dayOf(2026, 9, 10), 0, 200000),
  r(dayOf(2026, 10, 10), 0, 200000), r(dayOf(2026, 12, 10), 0, 60000), r(dayOf(2026, 11, 19), 0, 100000)]);
ctx.STORE_ROWS.set(2, [r(dayOf(2026, 11, 7), 0, 30000), r(dayOf(2026, 11, 8), 1, 20000), r(dayOf(2026, 10, 3), 0, 100000)]);
const NOV = dayOf(2026, 11, 15), DEC = dayOf(2026, 12, 10);
const allRow = html => html.match(/All regions<\/td><td>([^<]*)<\/td>(?:<td>([^<]*)<\/td>)?/);
const setChannel = v => { ctx.FB_SALES_CH.value = v; };

setChannel('all');
let h = FB.regBlock('monthly', NOV);
// November includes the 19 Nov row used by the Daily check: store 1 ₹1,000 + ₹500 + ₹1,000, store 2 ₹300 + ₹200.
check('Monthly region table, all sources: November is ₹3,000', allRow(h) && allRow(h)[1] === '₹3,000', allRow(h) && allRow(h)[1]);
setChannel('offline');
h = FB.regBlock('monthly', NOV);
check('Monthly region table, Offline (In Store): November is ₹700 (the slicer now reaches the table)', allRow(h) && allRow(h)[1] === '₹700', allRow(h) && allRow(h)[1]);
setChannel('online');
h = FB.regBlock('monthly', NOV);
check('Monthly region table, Online: November is ₹2,300', allRow(h) && allRow(h)[1] === '₹2,300', allRow(h) && allRow(h)[1]);
setChannel('all');

FB.REG.metric = 'l2m';
h = FB.regBlock('monthly', NOV);
check('Monthly region table, L2M: September and October total ₹5,000 (the comparison months have no data here)', allRow(h) && allRow(h)[2] === '₹5,000', allRow(h) && allRow(h)[2]);
const korL2m = h.match(/<tr><td>Koramangala<\/td>([\s\S]*?)<\/tr>/);
check('Monthly region table, L2M: Koramangala shows its ₹4,000 for September and October', !!korL2m && korL2m[1].includes('₹4,000'), korL2m ? korL2m[1].slice(0, 120) : 'no row');
FB.REG.metric = 'all';

FB.REG.metric = 'all';
h = FB.regBlock('daily', DEC);
const kor = h.match(/<tr><td>Koramangala<\/td>([\s\S]*?)<\/tr>/);
check('Daily region table has an L3W column', h.includes('L3W sales'));
check('Daily region table: Koramangala L3W is the same weekday three weeks back (₹1,000)', !!kor && kor[1].includes('₹1,000'), kor ? kor[1].slice(0, 160) : 'no row');
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
