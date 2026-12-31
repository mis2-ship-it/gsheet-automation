// Hourly tracker: two dates compared hour by hour, under the Sales filters and the channel. Hand-worked rows; money in
// paise. Run from the repo root: node tests/test_hourly_tracker.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 180) + ']' : '')); };
const A = 364, B = 729;   // 31 Dec 2025 and 31 Dec 2026, as day numbers from 1 Jan 2025
// [day, store, brand, type, region, source, session, hour, net, gross, disc, orders]; source 0 is In Store, 1 online
const HOURLY = [
  [A, 1, 1, 0, 1, 1, 0, 1, 800000, 800000, 0, 2],     // 31 Dec 2025, 10 AM: ₹8,000, 2 orders
  [A, 1, 1, 0, 1, 1, 0, 2, 100000, 100000, 0, 1],     // 31 Dec 2025, 11 AM: ₹1,000
  [B, 1, 1, 0, 1, 1, 0, 1, 1000000, 1000000, 0, 3],   // 31 Dec 2026, 10 AM: ₹10,000, 3 orders
  [B, 2, 2, 0, 2, 1, 0, 3, 500000, 500000, 0, 1],     // 31 Dec 2026, 12 PM: brand 2, ₹5,000
  [B, 1, 1, 0, 1, 0, 0, 4, 200000, 200000, 0, 1]      // 31 Dec 2026, 1 PM: In Store, ₹2,000
];
const handlers = [];
let renders = 0;
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, isFinite, Symbol,
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  FB_SALES_CH: { value: 'all' }, DAY_HOURS: 20, HOURLY, SUBS: { sales: [] },
  num: x => Math.round(x).toLocaleString('en-IN'),
  salesPeriodView: kind => 'BASE:' + kind, render: () => { renders++; },
  document: { addEventListener: (t, fn) => handlers.push(fn), getElementById: () => null, createElement: () => ({}), head: { appendChild() {} } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'hourly-tracker.js'), 'utf8'), ctx);
const X = ctx.FB_HOURLY_TRACKER;
check('the Sales tab gets an Hourly tracker sub-tab', ctx.SUBS.sales.some(x => x[0] === 'hourly' && x[1] === 'Hourly tracker'));
check('31 Dec 2025 and 31 Dec 2026 are the default dates', X.T.a === A && X.T.b === B);
let v = ctx.salesPeriodView('hourly');
check('the view shows both dates in the date boxes', v.includes('value="2025-12-31"') && v.includes('value="2026-12-31"'));
check('10 AM: ₹8,000 against ₹10,000, up 25.0%', v.includes('₹8,000') && v.includes('₹10,000') && v.includes('+₹2,000') && v.includes('▲ 25.0%'));
check('11 AM: ₹1,000 against nothing, down 100.0%', v.includes('−₹1,000') && v.includes('▼ 100.0%'));
check('12 PM: no sales on 31 Dec 2025, so growth is a dash', /12 PM<\/td>[\s\S]*?—/.test(v));
check('total: ₹9,000 against ₹17,000, up 88.9%', v.includes('<td>Total</td><td>₹9,000</td><td>₹17,000</td><td>+₹8,000</td><td>▲ 88.9%</td>'));
check('the notes are empty when both dates have hourly data', !v.includes('no hourly data'));
ctx.S.brand = 1;
v = ctx.salesPeriodView('hourly');
check('Sales filter brand 1: brand 2 is left out (total ₹12,000)', v.includes('<td>Total</td><td>₹9,000</td><td>₹12,000</td>') && !v.includes('₹17,000'));
ctx.S.brand = 'all';
ctx.FB_SALES_CH.value = 'offline';
v = ctx.salesPeriodView('hourly');
check('channel In Store: only In Store sales count (B total ₹2,000, A total zero)', v.includes('<td>Total</td><td>₹0</td><td>₹2,000</td>'));
ctx.FB_SALES_CH.value = 'all';
X.T.b = X.dayOfInput('2026-12-30');
v = ctx.salesPeriodView('hourly');
check('a date with no hourly data shows a note with its date', v.includes('Date B (30 Dec 2026): no hourly data'));
const change = handlers[0];
change({ target: { id: 'ht-a', value: '2025-12-30' } });
check('changing date A updates the choice and re-draws', X.T.a === 363 && renders === 1, 'a=' + X.T.a + ' renders=' + renders);
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
