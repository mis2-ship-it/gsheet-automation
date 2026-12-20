// Live, stores doing less: the RCA column names the channel that fell (or had no sales). Hand-worked figures, in paise.
// Run from the repo root: node tests/test_live_rca.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const D = 100, LW = 93, CUT = 6;
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error,
  salesLiveView: () => '',
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  blankA: () => ({ net: 0, gross: 0, disc: 0, orders: 0, netIn: 0 }),
  addRow: (a, r) => { a.net += r[8]; a.gross += r[9]; a.disc += r[10]; a.orders += r[11]; if (r[5] === 0) a.netIn += r[8]; },
  nameOf: (pos, k) => (pos === 5 ? { 2: 'Swiggy', 3: 'Zomato', 4: 'Ownly' } : {})[k],
  escA: s => String(s),
  // the page's own dlt: with the third argument set it puts the growth in brackets
  dlt: (g, unit, brackets) => `${brackets ? '(' : ''}${g < 0 ? '▼' : '▲'} ${Math.abs(g).toFixed(1)}${unit}${brackets ? ')' : ''}`,
  num: x => Math.round(x).toLocaleString('en-IN'),
  M: { stores: [] }, STORE_ROWS: new Map(), HOURLY: []
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'live-insights.js'), 'utf8'), ctx);
// row: [day, store, brand, type, region, source, session, hour, net, gross, disc, orders]
const row = (day, store, src, hour, net) => [day, store, 1, 0, 0, src, 0, hour, net, net, 0, 1];
ctx.HOURLY = [
  row(D, 1, 3, 2, 40000),                     // Ananth Nagar, Zomato today ₹400
  row(LW, 1, 2, 2, 300000),                   // Ananth Nagar, Swiggy last week ₹3,000
  row(LW, 1, 0, 3, 100000),                   // Ananth Nagar, In store last week ₹1,000
  row(LW, 1, 3, 2, 60000),                    // Ananth Nagar, Zomato last week ₹600
  row(D, 2, 2, 2, 120000),                    // Virar, Swiggy today ₹1,200
  row(LW, 2, 2, 2, 150000),                   // Virar, Swiggy last week ₹1,500
  row(LW, 2, 3, 2, 50000), row(D, 2, 3, 2, 50000),   // Virar, Zomato flat
  row(D, 2, 2, 8, 999999),                    // Virar, after the cut: must be ignored
  row(D, 4, 2, 2, 200000), row(LW, 4, 2, 2, 100000)  // Kalyan, up: no drop
];
const { rcaText, storeSourceNet } = ctx.FB_LIVE_RCA;
const maps = () => [storeSourceNet(D, CUT), storeSourceNet(LW, CUT)];
let [today, last] = maps();
const ANANTH = 'Swiggy no sales (last week ₹3,000); In store no sales (last week ₹1,000); Zomato −₹200 (▼ 33.3%)';
check('Ananth Nagar: Swiggy and In store had no sales, Zomato fell 33.3%, worst first',
  rcaText(1, today, last) === ANANTH, rcaText(1, today, last));
check('Virar: Swiggy fell 20%, Zomato flat so not named, the row after the cut is ignored',
  rcaText(2, today, last) === 'Swiggy −₹300 (▼ 20.0%)', rcaText(2, today, last));
check('Kalyan: up, so no channel is named', rcaText(4, today, last) === '—', rcaText(4, today, last));

ctx.S.source = '3';                                // a source filter must not hide the other channels
[today, last] = maps();
check('a source filter does not hide the other channels of a store', rcaText(1, today, last) === ANANTH, rcaText(1, today, last));
ctx.S.source = 'all';

ctx.S.type = '1';                                  // the store type filter does apply
[today, last] = maps();
check('store type filter: a store of another type is not named', rcaText(1, today, last) === '—', rcaText(1, today, last));
ctx.S.type = 'all';

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
