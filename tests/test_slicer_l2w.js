// The Daily summary tables (By brand, region, source, session), with the L2W columns: today, last week, two weeks back, the change
// and the L2W change, on each measure. The page's own helper functions are loaded from tests/fixtures/page_helpers.js (copied
// unchanged from index.html), and slicer.js is the file the page loads. Hand-worked figures. Run: node tests/test_slicer_l2w.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const helpers = fs.readFileSync(path.join(__dirname, 'fixtures', 'page_helpers.js'), 'utf8');
const slicer = fs.readFileSync(path.join(__dirname, '..', 'site', 'slicer.js'), 'utf8');

const TODAY = 20, LW = 13, L2W = 6;       // day indices: yesterday-type day, a week before, two weeks before
// rows in the rollup layout: [day, AM, brand, type, region, source, session, net, gross, disc, orders], money in paise
const row = (d, b, r, s, ses, netRs, discRs, orders) => [d, 0, b, 0, r, s, ses, netRs * 100, (netRs + discRs) * 100, discRs * 100, orders];
const ROWS = [
  row(TODAY, 0, 0, 0, 0, 9000, 900, 10), row(TODAY, 1, 1, 1, 1, 4000, 400, 4),
  row(LW, 0, 0, 0, 0, 12000, 1000, 12), row(LW, 1, 1, 1, 1, 6000, 600, 6),
  row(L2W, 0, 0, 0, 0, 15000, 1200, 15), row(L2W, 1, 1, 1, 1, 8000, 800, 8)];
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, isFinite, Infinity, Date, Boolean,
  document: { addEventListener() {} }, render() {},
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  M: { brands: ['Frozen Bottle', 'Madno'], regions: ['KA', 'TN'], sources: ['In Store', 'Swiggy'], sessions: ['Lunch', 'Dinner'],
       types: ['COCO', 'FOFO'], stores: [], last_day: TODAY },
  ROLL: { rows: ROWS }, STORE_ROWS: new Map()
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(helpers, ctx);
vm.runInContext(slicer, ctx);
const run = s => vm.runInContext(s, ctx);
const daily = pos => run(`summaryTable('daily', ${TODAY}, ${pos})`);

// 1. By brand, net revenue: today, last week, two weeks back
let html = daily(2);
check('By brand: the L2W columns come after Growth %', html.includes('<th>L2W Net Rev</th><th>L2W %</th>') && html.indexOf('Growth %') < html.indexOf('L2W Net Rev'));
check('Frozen Bottle: today 9,000, last week 12,000, two weeks back 15,000', html.includes('<td>9,000</td>') && html.includes('<td>12,000</td>') && html.includes('<td>15,000</td>'));
check('Frozen Bottle: L2W % is ▼ 40.0% (9,000 against 15,000)', html.includes('▼ 40.0%'));
check('Madno: L2W % is ▼ 50.0% (4,000 against 8,000)', html.includes('▼ 50.0%'));
check('the Total row: L2W % is ▼ 43.5% (13,000 against 23,000)', html.includes('▼ 43.5%') && html.includes('<td>23,000</td>'));
check('the rows keep their order by today: Frozen Bottle, then Madno', html.indexOf('Frozen Bottle') < html.indexOf('Madno'));
check('the Growth % column is unchanged: ▼ 25.0% for Frozen Bottle against last week', html.includes('▼ 25.0%'));

// 2. the other measures
run("SLICER.metric = 'aov'");
html = daily(2);
check('By brand, average order: the L2W columns say L2W AOV and L2W %', html.includes('<th>L2W AOV</th><th>L2W %</th>'));
check('average order: Frozen Bottle is ₹900 today and ₹1,000 two weeks back, ▼ 10.0%', html.includes('₹900') && html.includes('₹1,000') && html.includes('▼ 10.0%'));
run("SLICER.metric = 'dis'");
html = daily(2);
check('By brand, discount %: the L2W columns say L2W change', html.includes('<th>L2W Dis %</th><th>L2W change</th>'));
check('discount %: Frozen Bottle is up 1.7 pts against two weeks back (9.1% against 7.4%)', html.includes('▲ 1.7 pts'));
run("SLICER.metric = 'orders'");
html = daily(2);
check('By brand, orders: the L2W columns say L2W Orders', html.includes('<th>L2W Orders</th>') && html.includes('▼ 33.3%'));
run("SLICER.metric = 'net'");

// 3. region, source and session: the same columns
const region = daily(4);
check('By region: KA (Frozen Bottle) is ▼ 40.0% against two weeks back, TN (Madno) ▼ 50.0%', region.includes('L2W Net Rev') && region.includes('▼ 40.0%') && region.includes('▼ 50.0%'));
const source = daily(5);
check('By source: Offline (in store) and Swiggy carry their L2W %', source.includes('Offline (in store)') && source.includes('Swiggy') && source.includes('L2W Net Rev') && source.includes('▼ 40.0%'));
const session = daily(6);
check('By session: Lunch and Dinner carry their L2W %', session.includes('Lunch') && session.includes('Dinner') && session.includes('L2W Net Rev') && session.includes('▼ 50.0%'));

// 4. the other tabs keep their two columns: no L2W on Weekly
const weekly = run(`summaryTable('weekly', ${LW}, 2)`);
check('the Weekly tab keeps its two columns (no L2W)', !weekly.includes('L2W'));

// 5. the page still draws what it drew before: the measure buttons and the Growth % column
check('the measure buttons are drawn for each table', html.includes('data-metric="net"') && html.includes('data-metric="dis"'));
check('the Growth % column is kept on every Daily table', region.includes('<th>Growth %</th>') && source.includes('<th>Growth %</th>') && session.includes('<th>Growth %</th>'));

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
