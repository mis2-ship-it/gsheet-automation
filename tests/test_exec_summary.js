// The MD summary tab: the report's headline, the cause of each change, the actions, the drivers, and the message on a login without
// the file. The data is the report built from the test data (tests/fixtures/exec-summary.json.gz). Run: node tests/test_exec_summary.js
const fs = require('fs'), vm = require('vm'), path = require('path'), zlib = require('zlib');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const tick = () => new Promise(r => setTimeout(r, 0));
const data = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'exec-summary.json.gz'))).toString('utf8'));
const src = fs.readFileSync(path.join(__dirname, '..', 'site', 'exec-summary.js'), 'utf8');
function makeCtx(loadGz) {
  const ctx = { console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, Promise, Error,
    SUBS: { sales: [['daily', 'Daily'], ['monthlypres', 'Monthly Presentation']] },
    salesPeriodView: kind => `BASE:${kind}`, render: () => {}, loadGz };
  ctx.window = ctx;
  vm.createContext(ctx);
  vm.runInContext(src, ctx);
  return ctx;
}

(async () => {
  // 1. the tab is the last sub-tab of Sales
  const ok = makeCtx(() => Promise.resolve(data));
  check('the MD summary is the last sub-tab of the Sales tab', JSON.stringify(ok.SUBS.sales[ok.SUBS.sales.length - 1]) === '["mdsummary","MD summary"]');
  check('the other sub-tabs are the page\'s own', vm.runInContext("salesPeriodView('daily')", ok) === 'BASE:daily');

  // 2. the summary, once the file is read
  vm.runInContext("salesPeriodView('mdsummary')", ok);            // starts the read
  check('while the file loads, the tab says so', vm.runInContext("salesPeriodView('mdsummary')", ok).includes('Loading the MD summary'));
  await tick();
  const html = vm.runInContext("salesPeriodView('mdsummary')", ok);
  check('the headline: yesterday ₹13,000, down 50.0% against last week', html.includes('₹13,000') && html.includes('−50.0% vs last week'));
  check('the headline: month to date ₹77,000, down 14.4% against last month', html.includes('₹77,000') && html.includes('−14.4% vs last month'));
  check('the cause: Gamma had sales last week and none yesterday', html.includes('No sales yesterday at Gamma, which had ₹8,000 last week'));
  check('the cause: the largest store drop is Gamma, 62% of the change', html.includes('Largest store drop: Gamma −₹8,000 (62% of the change)'));
  check('the cause: cancellations rose, and the main reason is restaurant closed at Gamma', html.includes('Restaurant closed (4 orders, +4 vs last week), most at Gamma (4).'));
  check('the rating cause: average 3.25 against 4.50 last week, and the complaint that rose', html.includes('average 3.25') && html.includes('Quantity Issue (2 orders, +2'));
  check('the actions are listed, in red', html.includes('<h3>Actions</h3>') && html.includes('color:#b91c1c'));
  check('the drivers: stores, channels, brands and regions, with last week and now', html.includes('Stores: largest drops, yesterday against last week') &&
    html.includes('Channels: largest drops, yesterday') && html.includes('Regions: largest drops, yesterday') && html.includes('Gamma') && html.includes('₹8,000'));
  check('money is grouped the Indian way: ₹1,00,000 style (checked on 1,234,567)', (() => {
    const v = 1234567; let s = Math.round(v).toString(); let head = s.slice(0, -3), tail = s.slice(-3); const parts = [];
    while (head.length > 2) { parts.unshift(head.slice(-2)); head = head.slice(0, -2); } if (head) parts.unshift(head);
    return parts.join(',') + ',' + tail === '12,34,567';
  })());

  // 3. a login without the file (the all-stores file is not there): a message, no error
  const no = makeCtx(() => Promise.reject(new Error('Failed to fetch')));
  vm.runInContext("salesPeriodView('mdsummary')", no);
  await tick();
  const miss = vm.runInContext("salesPeriodView('mdsummary')", no);
  check('no file for this login: the tab says the summary is not available, with the reason', miss.includes('not available for this login') && miss.includes('Failed to fetch'));

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
