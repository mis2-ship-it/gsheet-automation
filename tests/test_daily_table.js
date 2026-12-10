// The Daily tab's day-level table: the last 30 days to the selected day, latest first, with week-on-week against the same
// weekday last week, offline and online, and the page filters. Hand-worked figures (paise in the rows).
// Run from the repo root: node tests/test_daily_table.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const idx = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const E = idx(2026, 12, 9), E7 = E - 7;               // Wed 9 Dec 2026 and the Wednesday before it
const page = fs.readFileSync(path.join(__dirname, 'fixtures', 'page_helpers.js'), 'utf8');
const src = fs.readFileSync(path.join(__dirname, '..', 'site', 'daily-table.js'), 'utf8');
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, RegExp, Error, isFinite, Promise, Infinity,
  salesPeriodView: kind => 'BASE:' + kind, render: () => {},
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  M: { sources: ['In Store', 'Swiggy'], regions: ['KA', 'TN'], sessions: ['Lunch', 'Dinner'], stores: [], last_day: E, brands: ['Frozen Bottle'] },
  PERIOD: { kind: 'daily', key: E },
  // rollup rows: [day, AM, brand, type, region, source, session, net, gross, disc, orders], paise
  ROLL: { rows: [
    [E, 0, 0, 0, 0, 0, 0, 8500000, 10000000, 1500000, 10],   // Wed: In Store ₹85,000 net, ₹1,00,000 gross, ₹15,000 discount, 10 orders
    [E, 0, 0, 0, 0, 1, 0, 4500000, 5000000, 500000, 5],      // Wed: Swiggy ₹45,000 net, ₹50,000 gross, ₹5,000 discount, 5 orders
    [E7, 0, 0, 0, 0, 0, 0, 7000000, 8000000, 1000000, 8],    // last Wed: In Store ₹70,000
    [E7, 0, 0, 0, 0, 1, 0, 3500000, 4000000, 500000, 4]      // last Wed: Swiggy ₹35,000
  ] },
  STORE_ROWS: new Map(),
  document: { addEventListener: () => {} }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(page, ctx);
vm.runInContext(src, ctx);
const run = s => vm.runInContext(s, ctx);
const html = run(`salesPeriodView('daily')`);
const table = html.slice(html.indexOf('Day-level performance'));
const rowOf = label => { const a = table.indexOf('<td>' + label + '</td>'); return a < 0 ? '' : table.slice(a, table.indexOf('</tr>', a)); };
const wed = table.slice(table.indexOf('<td>Wed</td>'), table.indexOf('</tr>', table.indexOf('<td>Wed</td>')));

check('the Daily tab still shows its own content, then the table', html.startsWith('BASE:daily') && html.includes('Day-level performance'));
check('other tabs are untouched', run(`salesPeriodView('weekly')`) === 'BASE:weekly');
check('the table has the 11 columns in the order asked', ['Day', 'Date', 'Sales', 'WoW %', 'Orders', 'Discount', 'Dis %', 'Offline', 'Offline WoW %', 'Online', 'Online WoW %']
  .every((h, i, a) => table.indexOf('<th>' + h + '</th>') >= 0 && (i === 0 || table.indexOf('<th>' + a[i - 1] + '</th>') < table.indexOf('<th>' + h + '</th>'))));
check('the latest day is first: Wed 9 Dec 2026', table.indexOf('9 Dec 2026') > -1 && table.indexOf('9 Dec 2026') < table.indexOf('8 Dec 2026'));
check('9 Dec: sales ₹1.30 L (₹1,30,000), orders 15, discount ₹20,000', wed.includes('₹1.30 L') && wed.includes('<td>15</td>') && wed.includes('₹20,000'), wed);
check('9 Dec: Dis % is 13.3% (₹20,000 of ₹1,50,000 gross)', wed.includes('13.3%'));
check('9 Dec: WoW +23.8% against last Wednesday (₹1.05 L)', wed.includes('23.8%') && table.includes('₹1.05 L'));
check('9 Dec: offline ₹85,000, +21.4% week on week', wed.includes('₹85,000') && wed.includes('21.4%'));
check('9 Dec: online ₹45,000, +28.6% week on week', wed.includes('₹45,000') && wed.includes('28.6%'));
const lastWed = rowOf('Wed');
check('last Wednesday shows its own sales ₹1.05 L', table.includes('₹1.05 L'));
check('thirty days, then a total row', (table.match(/<tbody>[\s\S]*<\/tbody>/)[0].match(/<tr/g) || []).length === 31);
const total = table.slice(table.indexOf('<tr class="tot">'));
check('the total: sales ₹2.35 L and discount ₹35,000 over the 30 days, orders 27', total.includes('₹2.35 L') && total.includes('₹35,000') && total.includes('<td>27</td>'), total.slice(0, 260));
check('the total Dis % is 13.0% (₹35,000 of ₹2,70,000 gross)', total.includes('13.0%'));
check('the total WoW: ₹2.35 L against ₹1.05 L the same days last week (+123.8%)', total.includes('123.8%'));

// the page filters: source = Swiggy, so the offline figures are nothing and the table says it is filtered
ctx.S.source = '1';
const sw = run(`salesPeriodView('daily')`);
check('with source Swiggy: the day shows ₹45,000 and no offline sales', sw.includes('₹45,000') && sw.includes('₹0'));
check('with a filter set, the table says it is filtered', sw.includes('Filtered by the filters at the top of the page'));
ctx.S.source = 'all';
const plain = run(`salesPeriodView('daily')`);
check('with no filter, the table says all stores and all sources', plain.includes('All stores and all sources'));

// a day with nothing sold shows zero and no week-on-week change
ctx.PERIOD.key = E - 3;
const quiet = run(`salesPeriodView('daily')`);
check('a day with no sales shows ₹0 and no change', quiet.includes('₹0') && quiet.includes('—'));
ctx.PERIOD.key = E;

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
