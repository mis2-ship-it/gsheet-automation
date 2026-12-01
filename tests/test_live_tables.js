// The Live tab's hour table and dimension tables: the L2W and L2W % columns, and their values. Run from the repo root.
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const SITE = path.join(__dirname, '..', 'site');
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error,
  M: { has_live: true, live_day: 1000, brands: ['Frozen Bottle', 'Boba Bar'], regions: ['KA'], sources: ['Swiggy', 'In Store'],
       sessions: ['Breakfast'], stores: [{ i: 0, name: 'Yelahanka', a: 1 }, { i: 1, name: 'Nagavara', a: 1 }], ams: { 1: 'Reazul' } },
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  EMPTY_A: { net: 0, gross: 0, disc: 0, orders: 0, netIn: 0 },
  num: v => Math.round(v).toLocaleString('en-IN'),
  inr: v => '₹' + Math.round(v).toLocaleString('en-IN'),
  metrics: a => ({ net: a.net / 100, txn: a.orders, discPct: a.gross ? (a.disc / a.gross) * 100 : 0 }),
  rel: (x, y) => (y ? (x / y - 1) * 100 : 0),
  dlt: (v, s) => `${v.toFixed(1)}${s}`,
  pts: (a, b) => a - b,
  fmtLong: () => 'Mon, 30 Nov, 2026',
  setPeriodBar() {}, render() {}, salesPeriodView: () => '', spikeBlock: () => '', ratingView: () => '', kptView: () => '',
  document: { addEventListener() {}, getElementById: () => null, createElement: () => ({}), getElementsByTagName: () => [],
              head: { appendChild() {} }, body: { appendChild() {} } }
};
ctx.nameOf = (pos, k) => ({ 2: ctx.M.brands, 4: ctx.M.regions, 5: ctx.M.sources, 6: ctx.M.sessions })[pos][k];
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'live.js'), 'utf8'), ctx);
vm.runInContext("liveClock = () => ({ active: true, cut: 3, frac: 0.5, label: '2:30 PM' })", ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'am.js'), 'utf8'), ctx);
// rows: [day, store, brand, type, region, source, session, hour, net_paise, gross_paise, disc_paise, orders]
const HOURLY = [
  [1000, 0, 0, 0, 0, 0, 0, 0, 10000, 11000, 1000, 10], [1000, 0, 0, 0, 0, 0, 0, 1, 5000, 5500, 500, 5],
  [1000, 0, 1, 0, 0, 1, 0, 2, 3000, 3300, 300, 3], [1000, 1, 0, 0, 0, 0, 0, 0, 8000, 8800, 800, 8],
  [993, 0, 0, 0, 0, 0, 0, 0, 8000, 8800, 800, 8], [993, 0, 0, 0, 0, 0, 0, 1, 4000, 4400, 400, 4],
  [986, 0, 0, 0, 0, 0, 0, 0, 6000, 6600, 600, 6], [986, 0, 0, 0, 0, 0, 0, 1, 4000, 4400, 400, 4]
];
vm.runInContext(`HOURLY = ${JSON.stringify(HOURLY)}`, ctx);
const html = vm.runInContext('salesLiveView()', ctx);
check('the hour table has the L2W and L2W % columns', html.includes('<th>L2W</th>') && html.includes('<th>L2W %</th>'));
check('the brand, region, source and session tables have the L2W Rev and L2W % columns', html.includes('<th>L2W Rev</th>') && (html.match(/<th>L2W %<\/th>/g) || []).length >= 5);
// the hour table total: last week 120; the L2W day is 100 (6,000 + 4,000 on 986), in the total row after last week's blank
check('the hour table total shows the L2W day (100)', html.includes('<td>120</td><td></td><td>100</td><td></td>'));
// the brand table: Frozen Bottle today 230 (cut hours), L2W 100, so +130.0%
check('the Frozen Bottle row shows L2W Rev 100 and L2W % +130.0%', html.includes('<td>100</td>') && html.includes('130.0%'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
