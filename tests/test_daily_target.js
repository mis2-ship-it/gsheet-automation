// The daily target under TGT vs ACHD: each day's target against the net sales of the day, offline and online, and the
// month to date. Hand-worked figures. Run from the repo root: node tests/test_daily_target.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const idx = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const K1 = idx(2026, 5, 1), K2 = idx(2026, 5, 2);
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, RegExp, Error, isFinite, Promise, Infinity,
  Response: function () {}, DecompressionStream: function () {},
  fetch: () => Promise.reject(new Error('no network in the test')),
  SUBS: { sales: [['daily', 'Daily']] }, salesPeriodView: () => 'BASE', render: () => {}, setPeriodBar: () => {},
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  M: { sources: ['In Store', 'Swiggy'], last_day: K2, stores: [], brands: [], regions: [], sessions: [], ams: [] },
  STORE_ROWS: new Map(), PERIOD: { kind: 'daily', key: K2 },
  document: { addEventListener: () => {} }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, 'fixtures', 'page_helpers.js'), 'utf8'), ctx);   // the page's sales filter (salesPass)
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'target.js'), 'utf8'), ctx);
const FB = ctx.window.FB_TARGET;
const run = s => vm.runInContext(s, ctx);

// Sales of 1 May: In Store ₹5,00,000, Swiggy ₹10,00,000 (rows are [day, store, brand, type, region, source, session, net paise, gross, disc, orders])
ctx.STORE_ROWS.set(0, [[K1, 0, 0, 0, 0, 0, 0, 50000000, 50000000, 0, 10], [K1, 0, 0, 0, 0, 1, 0, 100000000, 100000000, 0, 20]]);
FB.DT.rows = [
  { date: '2026-05-01', total: 1996000, off: 485000, on: 1511000 },
  { date: '2026-05-02', total: 2218000, off: 603000, on: 1615000 },
  { date: '2026-05-03', total: 2107000, off: 508000, on: 1599000 }   // after the last closed day: not shown
];
FB.DT.month = '2026-05';
const ach = FB.dtAchieved();
check('achieved of 1 May: total ₹15,00,000, offline ₹5,00,000, online ₹10,00,000',
  ach.get(K1) && ach.get(K1).net === 1500000 && ach.get(K1).off === 500000 && ach.get(K1).on === 1000000, JSON.stringify(ach.get(K1)));
check('a day with no sales is achieved 0 (not missing)', !ach.get(K2));

const html = FB.dtSection();
check('the section is titled for the month', html.includes('Daily target: May 2026'));
check('1 May: total achieved ₹15,00,000 is 75.2% of ₹19,96,000', html.includes('₹19,96,000') && html.includes('₹15,00,000') && html.includes('75.2%'));
check('1 May: offline 103.1% of ₹4,85,000, online 66.2% of ₹15,11,000', html.includes('103.1%') && html.includes('66.2%') && html.includes('₹4,85,000') && html.includes('₹15,11,000'));
check('2 May: no sales, so 0.0% against ₹22,18,000', html.includes('₹22,18,000') && html.includes('0.0%'));
check('the day after the last closed day is not shown', !html.includes('3 May'));
check('month to date: targets ₹42,14,000, achieved ₹15,00,000, 35.6%', html.includes('Month to date') && html.includes('₹42,14,000') && html.includes('35.6%'));
check('the month can be chosen (the month control is there)', html.includes('data-dt="month"'));

// the filters: the target is for all stores, so with a filter set the table is not shown
ctx.S.brand = '1';
const filtered = FB.dtSection();
check('with a filter set, the table still shows, targets are a dash and achieved follows the filter', filtered.includes('Daily target: May 2026') && filtered.includes('Targets are for all stores') && !filtered.includes('₹19,96,000') && filtered.includes('₹0'), filtered.slice(0, 200));
ctx.S.brand = '0';
const kept = FB.dtSection();
check('with brand 0 (Frozen Bottle), achieved is 1 May ₹15,00,000 and the target column is still a dash', kept.includes('₹15,00,000') && !kept.includes('₹19,96,000'));
ctx.S.brand = 'all';

// a future month in the sheet is not offered (it has no closed day), and a choice of it falls back to the last month shown
FB.DT.rows = [{ date: '2026-05-01', total: 1996000, off: 485000, on: 1511000 }, { date: '2026-05-02', total: 2218000, off: 603000, on: 1615000 },
  { date: '2026-06-01', total: 1900000, off: 400000, on: 1500000 }];
FB.DT.month = '2026-06';
const future = FB.dtSection();
check('a month with no closed day is not offered; the last month with closed days is shown', future.includes('Daily target: May 2026') && !future.includes('June') && !future.includes('Jun 2026'));
FB.DT.rows = [{ date: '2026-06-01', total: 1900000, off: 400000, on: 1500000 }];
check('a sheet with no closed day yet says so', FB.dtSection().includes('no closed day yet'));
FB.DT.rows = [{ date: '2026-05-01', total: 1996000, off: 485000, on: 1511000 }, { date: '2026-05-02', total: 2218000, off: 603000, on: 1615000 }];
FB.DT.month = '2026-05';

// the file could not be read: the reason is shown
FB.DT.rows = null; FB.DT.error = 'The daily target is not in this login\'s data (404).';
check('a missing file says why', FB.dtSection().includes('not in this login'));

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
