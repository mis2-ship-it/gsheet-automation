// AOV (average order) in the Live tables: net per order, with its change against last week. Hand-worked rows; net in paise.
// Run from the repo root: node tests/test_live_aov.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 180) + ']' : '')); };
const D = 800, LW = 793, CUT = 6;
// [day, store, brand, type, region, source, session, hour, net, gross, disc, orders]; source 1 Swiggy, 3 Ownly
const HOURLY = [
  [D, 1, 1, 0, 1, 1, 0, 1, 1000000, 1000000, 0, 1],   // Koramangala Swiggy 10 AM ₹10,000, 1 order
  [D, 1, 1, 0, 1, 2, 0, 2, 300000, 300000, 0, 1],     // Koramangala Zomato 11 AM ₹3,000, 1 order
  [D, 2, 1, 0, 2, 1, 0, 1, 500000, 500000, 0, 1],     // Virar Swiggy 10 AM ₹5,000, 1 order
  [LW, 1, 1, 0, 1, 1, 0, 1, 1400000, 1400000, 0, 1],  // last week Koramangala Swiggy ₹14,000, 1 order
  [LW, 1, 1, 0, 1, 3, 0, 1, 200000, 200000, 0, 1],    // last week Koramangala Ownly ₹2,000, 1 order
  [LW, 2, 1, 0, 2, 1, 0, 1, 450000, 450000, 0, 1]     // last week Virar Swiggy ₹4,500, 1 order
];
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, isFinite,
  salesLiveView: () => '', S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  M: { stores: [{ i: 1, name: 'Koramangala', a: 0 }, { i: 2, name: 'Virar', a: 1 }], ams: ['Reazul', 'Jitendra'], has_live: true },
  HOURLY, DAY_HOURS: 16, FB_CITY: { cityOf: n => ({ Koramangala: 'Bengaluru', Virar: 'Mumbai' })[n] || 'Unmapped', state: () => ({ map: new Map() }) },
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
// Koramangala, all hours: today ₹13,000 over 2 orders = ₹6,500; last week ₹16,000 over 2 orders = ₹8,000: down 18.8%
const st = X.storeBlock(D, CUT, null);
check('store table has an AOV column in its header', st.includes('<th>AOV</th>'));
check('store table: Koramangala AOV ₹6,500, down 18.8% on last week', st.includes('₹6,500') && st.includes('(▼ 18.8%)'), st.slice(0, 200));
const ch = X.channelBlock(D, CUT, null);
check('channel table has an AOV column in its header', ch.includes('<th>AOV</th>'));
// Swiggy, all hours: today ₹15,000 + ₹5,000 hmm, Swiggy today ₹10,000 + ₹5,000 = ₹15,000 over 2 orders = ₹7,500
check('channel table: Swiggy AOV ₹7,500 (two orders today)', /Swiggy[\s\S]*?₹7,500/.test(ch), ch.slice(0, 160));
const ci = X.cityBlock(D, CUT, null);
check('city table has an AOV column in its header', ci.includes('<th>AOV</th>'));
// Bengaluru = Koramangala only: ₹6,500 as well
check('city table: Bengaluru AOV ₹6,500', ci.includes('Bengaluru') && ci.includes('₹6,500'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
