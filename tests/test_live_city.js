// Live tab: city performance. Stores grouped by city with FB_CITY, for all hours or one hour. Hand-worked rows, paise.
// Run from the repo root: node tests/test_live_city.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 180) + ']' : '')); };
const D = 800, LW = 793, CUT = 6;
// [day, store, brand, type, region, source, session, hour, net, gross, disc, orders]; source 1 Swiggy, 3 Ownly
const HOURLY = [
  [D, 1, 1, 0, 1, 1, 0, 1, 1000000, 1000000, 0, 1],   // Koramangala, Swiggy, 10 AM ₹10,000
  [D, 1, 1, 0, 1, 2, 0, 2, 300000, 300000, 0, 1],     // Koramangala, Zomato, 11 AM ₹3,000
  [D, 2, 1, 0, 2, 1, 0, 1, 500000, 500000, 0, 1],     // Virar, Swiggy, 10 AM ₹5,000
  [D, 2, 1, 0, 2, 1, 0, 4, 999999, 999999, 0, 1],     // Virar, Swiggy, 2 PM ₹9,999.99
  [LW, 1, 1, 0, 1, 1, 0, 1, 1400000, 1400000, 0, 1],  // last week: Koramangala Swiggy 10 AM ₹14,000
  [LW, 1, 1, 0, 1, 3, 0, 1, 200000, 200000, 0, 1],    // last week: Koramangala Ownly 10 AM ₹2,000
  [LW, 2, 1, 0, 2, 1, 0, 1, 450000, 450000, 0, 1],    // last week: Virar Swiggy 10 AM ₹4,500
  [LW, 3, 1, 0, 3, 3, 0, 1, 300000, 300000, 0, 1]     // last week: Mulund Ownly 10 AM ₹3,000, nothing today
];
const CITY = { Koramangala: 'Bengaluru', Virar: 'Mumbai', Mulund: 'Mumbai' };
let loaded = true;
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, isFinite,
  salesLiveView: () => '', S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  M: { stores: [{ i: 1, name: 'Koramangala', a: 0 }, { i: 2, name: 'Virar', a: 1 }, { i: 3, name: 'Mulund', a: 0 }], ams: ['Reazul', 'Jitendra'], has_live: true },
  HOURLY, DAY_HOURS: 16,
  FB_CITY: { cityOf: n => CITY[n] || 'Unmapped', state: () => ({ map: loaded ? new Map() : null }) },
  nameOf: (pos, k) => (pos === 5 ? { 1: 'Swiggy', 2: 'Zomato', 3: 'Ownly' } : {})[k] || '?',
  escA: s => String(s), num: x => Math.round(x).toLocaleString('en-IN'),
  dlt: (g, unit, br) => `${br ? '(' : ''}${g < 0 ? '▼' : '▲'} ${Math.abs(g).toFixed(1)}${unit}${br ? ')' : ''}`,
  render: () => {},
  document: { addEventListener: () => {}, getElementById: () => null, createElement: () => ({}), head: { appendChild() {} } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'live-insights.js'), 'utf8'), ctx);
const X = ctx.FB_LIVE_RCA;

const all = X.cityBlock(D, CUT, null);
check('all hours: Bengaluru and Mumbai are listed, with their heading', all.includes('<h2>City performance, all hours so far</h2>') && all.includes('Bengaluru') && all.includes('Mumbai'));
check('all hours: Mumbai (₹15,000 today) is listed before Bengaluru (₹13,000)', all.indexOf('Mumbai') < all.indexOf('Bengaluru'));
check('all hours: Bengaluru today ₹13,000 against ₹16,000 last week', all.includes('₹13,000') && all.includes('₹16,000'));
check('all hours: Mumbai last week is ₹7,500 (Virar ₹4,500 and Mulund ₹3,000)', all.includes('₹7,500'));
const h1 = X.cityBlock(D, CUT, 1);
check('10 AM: Bengaluru ₹10,000 against ₹16,000, down 37.5%', h1.includes('₹10,000') && h1.includes('(▼ 37.5%)'), h1.slice(0, 200));
check('10 AM: Mumbai ₹5,000 against ₹7,500, down 33.3%', h1.includes('₹5,000') && h1.includes('(▼ 33.3%)'));
check('10 AM: Bengaluru is listed before Mumbai (biggest first)', h1.indexOf('Bengaluru') < h1.indexOf('Mumbai'));
check('10 AM: Mumbai has 1 of 2 stores selling (Mulund did not sell)', h1.includes('1 of 2'));
check('10 AM heading names the hour', h1.includes('<h2>City performance, 10 AM</h2>'));
check('the city file is loaded, so there is no not-loaded note', !all.includes('has not loaded yet'));
loaded = false;
const off = X.cityBlock(D, CUT, 1);
check('city file not loaded: the note says so', off.includes('has not loaded yet'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
