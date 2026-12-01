// The Live tab's insights, on top: how the day went, the good and bad places, the zero-sales stores, the stores doing less,
// the sources and sessions doing less. Run from the repo root: node tests/test_live_insights.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const SITE = path.join(__dirname, '..', 'site');
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error,
  M: { has_live: true, live_day: 1000, brands: ['Frozen Bottle', 'Boba Bar'], regions: ['KA', 'TN'], storeTypes: ['COCO', 'FOFO'], sources: ['Swiggy', 'In Store'],
       sessions: ['Breakfast', 'Lunch'],
       stores: [{ i: 0, name: 'Yelahanka', a: 1 }, { i: 1, name: 'Nagavara', a: 1 }, { i: 2, name: 'Vellore', a: 2 }, { i: 3, name: 'Old Closed', a: 2 }, { i: 4, name: 'Hosur', a: 1 }],
       ams: { 1: 'Reazul', 2: 'Akash' } },
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  num: v => Math.round(v).toLocaleString('en-IN'),
  metrics: a => ({ net: a.net / 100, txn: a.orders, discPct: a.gross ? (a.disc / a.gross) * 100 : 0 }),
  rel: (x, y) => (y ? (x / y - 1) * 100 : 0),
  dlt: (v, s) => `${v.toFixed(1)}${s}`,
  pts: (a, b) => a - b,
  inr: v => '₹' + Math.round(v).toLocaleString('en-IN'),
  EMPTY_A: { net: 0, gross: 0, disc: 0, orders: 0, netIn: 0 },
  card: (title, value, sub) => `<div class="card">${title} ${value} ${sub}</div>`,
  fmtLong: k => { const WD = ['Sun','Mon','Tue','Wed','Thu','Fri','Sat'], MO = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']; const d = new Date(Date.UTC(2026, 11, 1) + (k - 1000) * 86400000); return `${WD[d.getUTCDay()]}, ${d.getUTCDate()} ${MO[d.getUTCMonth()]}, ${d.getUTCFullYear()}`; },
  setPeriodBar() {}, render() {}, salesPeriodView: () => '', spikeBlock: () => '', ratingView: () => '', kptView: () => '',
  document: { addEventListener() {}, getElementById: () => null, createElement: () => ({}), getElementsByTagName: () => [],
              head: { appendChild() {} }, body: { appendChild() {} } }
};
ctx.nameOf = (pos, k) => ({ 2: ctx.M.brands, 4: ctx.M.regions, 5: ctx.M.sources, 6: ctx.M.sessions })[pos][k];
ctx.window = ctx;
// store history (all days, all hours): Old Closed had its last sale on 22 Oct, before the 1st of last month, so it is closed;
// Hosur sold on 6 Nov, so it is live, and has no sales today.
ctx.STORE_ROWS = new Map([[0, [[993, 0, 0, 0, 0, 0, 0, 8000, 8800, 800, 8]]], [1, [[993, 1, 0, 0, 0, 0, 1, 9000, 9900, 900, 9]]],
  [2, [[990, 2, 1, 1, 1, 0, 0, 4000, 4400, 400, 4]]], [3, [[950, 3, 0, 0, 0, 0, 0, 500, 550, 50, 1]]], [4, [[975, 4, 0, 1, 0, 0, 0, 700, 770, 70, 2]]]]);
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'live.js'), 'utf8'), ctx);
vm.runInContext("liveClock = () => ({ active: true, cut: 3, frac: 0.5, label: '2:30 PM' })", ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'am.js'), 'utf8'), ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'live-insights.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
// rows: [day, store, brand, type, region, source, session, hour, net_paise, gross_paise, disc_paise, orders]
// today (day 1000) = 26,000 net, 26 orders; last week (day 993) = 28,000 net, 28 orders. Vellore has no sales today.
run(`HOURLY = ${JSON.stringify([
  [1000, 0, 0, 0, 0, 0, 0, 0, 10000, 11000, 1000, 10], [1000, 0, 0, 0, 0, 0, 0, 1, 5000, 5500, 500, 5],
  [1000, 0, 1, 0, 0, 1, 0, 2, 3000, 3300, 300, 3], [1000, 1, 0, 0, 0, 0, 1, 0, 8000, 8800, 800, 8],
  [993, 0, 0, 0, 0, 0, 0, 0, 8000, 8800, 800, 8], [993, 0, 0, 0, 0, 0, 0, 1, 4000, 4400, 400, 4],
  [993, 0, 1, 0, 0, 1, 0, 2, 3000, 3300, 300, 3], [993, 1, 0, 0, 0, 0, 1, 0, 9000, 9900, 900, 9],
  [993, 2, 1, 1, 1, 0, 0, 1, 4000, 4400, 400, 4]])}`);
const html = run('salesLiveView()');
check('the insights are on top, before the hour table', html.indexOf('How the day went') > -1 && html.indexOf('How the day went') < html.indexOf('<th>Hour</th>'));
check('the headline: net ₹260, down 7.1% on last week, orders 26 against 28', html.includes('Net ₹260') && html.includes('down 7.1% on last week') && html.includes('Orders 26 against 28'));
check('zero sales: Vellore (Akash), with ₹40 last week', html.includes('Zero sales stores: 2') && html.includes('Vellore') && html.includes('Akash') && html.includes('₹40'));
check('stores doing less: Nagavara, −11.1%', html.includes('Stores doing less: 1') && html.includes('Nagavara') && html.includes('11.1%'));
check('good and bad: Frozen Bottle well (+9.5%), Boba Bar badly (−57.1%)', html.includes('Frozen Bottle') && html.includes('9.5%') && html.includes('Boba Bar') && html.includes('57.1%'));
check('sources and sessions are listed, with their growth', html.includes('Swiggy') && html.includes('In Store') && html.includes('Breakfast') && html.includes('Lunch'));
check('where to focus names the biggest drop and the zero-sales store', html.includes('Biggest store drop: Nagavara') && html.includes('live stores with no sales in these hours: Vellore'));
check('closed stores are left out: Old Closed (no sales since October) is not a zero-sales store', !html.includes('Old Closed'));
check('a live store with no sales today is a zero-sales store: Hosur, since 1 Nov', html.includes('Hosur') && html.includes('Live stores (sales since Sun, 1 Nov, 2026)'));
check('the existing tables are still there, after the insights', html.includes('<th>L2W</th>') && html.indexOf('How the day went') < html.indexOf('By area manager'));
run("S.type = 0");
const coco = run('salesLiveView()');
check('COCO: the zero-sales list has no FOFO store (Vellore and Hosur are FOFO)', coco.includes('Zero sales stores: 0') && !coco.includes('Hosur') && !coco.includes('<td>Vellore</td>'));
run("S.type = 1");
const fofo = run('salesLiveView()');
check('FOFO: the zero-sales list has the FOFO stores (Vellore, Hosur), and no COCO store', fofo.includes('Zero sales stores: 2') && fofo.includes('Hosur') && fofo.includes('Vellore') && !fofo.includes('<td>Yelahanka</td>') && fofo.includes('Live FOFO stores'));
run("S.type = 'all'; S.region = 1");
const tn = run('salesLiveView()');
check('region TN: the zero-sales list has only the TN store (Vellore)', tn.includes('Zero sales stores: 1') && tn.includes('Vellore') && !tn.includes('Hosur'));
run("S.region = 'all'");
run("S.store = 0");
check('with a store chosen, the insights are not shown (the store view is)', !run('salesLiveView()').includes('How the day went'));
run("S.store = 'all'");
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
