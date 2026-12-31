// Hourly tracker: top performers (hour, store, city, region, area manager, brand) and the breakdown by level, with
// hand-worked rows. Run from the repo root: node tests/test_hourly_breakdown.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 200) + ']' : '')); };
const A = 364, B = 729;   // 31 Dec 2025 and 31 Dec 2026
// [day, store, brand, type, region, source, session, hour, net (paise), gross, disc, orders]
const HOURLY = [
  [A, 1, 1, 0, 1, 1, 0, 1, 800000, 800000, 0, 2],     // Koramangala 10 AM ₹8,000
  [A, 1, 1, 0, 1, 1, 0, 2, 100000, 100000, 0, 1],     // Koramangala 11 AM ₹1,000
  [B, 1, 1, 0, 1, 1, 0, 1, 1000000, 1000000, 0, 3],   // Koramangala 10 AM ₹10,000
  [B, 2, 2, 0, 2, 1, 0, 3, 500000, 500000, 0, 1],     // Virar 12 PM ₹5,000
  [B, 1, 1, 0, 1, 0, 0, 4, 200000, 200000, 0, 1]      // Koramangala 1 PM In Store ₹2,000
];
const handlers = [];
let renders = 0;
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, isFinite, Symbol,
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  FB_SALES_CH: { value: 'all' }, DAY_HOURS: 20, HOURLY, SUBS: { sales: [] },
  M: { stores: [{ i: 1, name: 'Koramangala', a: 0 }, { i: 2, name: 'Virar', a: 1 }], ams: ['Reazul', 'Jitendra'] },
  FB_CITY: { cityOf: n => ({ Koramangala: 'Bengaluru', Virar: 'Mumbai' })[n] || 'Unmapped' },
  nameOf: (dim, k) => ({ 2: { 1: 'Frozen Bottle', 2: 'Madno' }, 4: { 1: 'KA', 2: 'MH' } })[dim] ? (({ 2: { 1: 'Frozen Bottle', 2: 'Madno' }, 4: { 1: 'KA', 2: 'MH' } })[dim][k] || null) : null,
  num: x => Math.round(x).toLocaleString('en-IN'),
  salesPeriodView: kind => 'BASE:' + kind, render: () => { renders++; },
  document: { addEventListener: (t, fn) => handlers.push(fn), getElementById: () => null, createElement: () => ({}), head: { appendChild() {} } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'hourly-tracker.js'), 'utf8'), ctx);
let v = ctx.salesPeriodView('hourly');
check('the availability line states the range of hourly data', v.includes('from 31 Dec 2025 to 31 Dec 2026'));
check('top hour: 10 AM, ₹10,000, 58.8% of the day', v.includes('<td>Top hour</td><td>10 AM</td><td>₹10,000</td><td>58.8%</td>'));
check('top store: Koramangala, ₹12,000, 70.6%', v.includes('<td>Top store</td><td>Koramangala</td><td>₹12,000</td><td>70.6%</td>'));
check('top city: Bengaluru', v.includes('<td>Top city</td><td>Bengaluru</td>'));
check('top region: KA', v.includes('<td>Top region</td><td>KA</td>'));
check('top area manager: Reazul', v.includes('<td>Top area manager</td><td>Reazul</td>'));
check('top brand: Frozen Bottle', v.includes('<td>Top brand</td><td>Frozen Bottle</td>'));
check('no breakdown table at the default level', !v.includes('breakdown</h3>'));
const change = handlers[0];
change({ target: { id: 'ht-level', value: 'store' } });
v = ctx.salesPeriodView('hourly');
check('store breakdown: Koramangala ₹9,000 to ₹12,000 (+₹3,000, ▲ 33.3%), peak 10 AM, 4 orders',
  v.includes('<td>Koramangala</td><td>₹9,000</td><td>₹12,000</td><td>+₹3,000</td><td>▲ 33.3%</td><td>10 AM</td><td>4</td>'));
check('store breakdown: Virar has no Date A sales (growth is a dash), peak 12 PM', v.includes('<td>Virar</td><td>₹0</td><td>₹5,000</td><td>+₹5,000</td><td>—</td><td>12 PM</td><td>1</td>'));
change({ target: { id: 'ht-level', value: 'city' } });
v = ctx.salesPeriodView('hourly');
check('city breakdown: Bengaluru ₹12,000 for Date B', v.includes('<td>Bengaluru</td><td>₹9,000</td><td>₹12,000</td>'));
change({ target: { id: 'ht-level', value: 'am' } });
v = ctx.salesPeriodView('hourly');
check('area manager breakdown: Reazul ₹12,000 for Date B', v.includes('<td>Reazul</td><td>₹9,000</td><td>₹12,000</td>'));
change({ target: { id: 'ht-level', value: 'brand' } });
v = ctx.salesPeriodView('hourly');
check('brand breakdown: Frozen Bottle ₹12,000 for Date B', v.includes('<td>Frozen Bottle</td><td>₹9,000</td><td>₹12,000</td>'));
check('the level change re-draws the tab', renders === 4, 'renders ' + renders);
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
