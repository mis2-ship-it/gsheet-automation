// The MD summary tab. Headline figures follow the page's filters and the selected date (computed with the page's own helper
// functions). The cause analysis and driver tables show only for all India on the report's own day. Figures are the same as the
// report fixture (tests/fixtures/exec-summary.json.gz). Run from the repo root: node tests/test_exec_summary.js
const fs = require('fs'), vm = require('vm'), path = require('path'), zlib = require('zlib');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const tick = () => new Promise(r => setTimeout(r, 0));
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const Y = dayOf(2026, 11, 20);
const data = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'exec-summary.json.gz'))).toString('utf8'));
const helpers = fs.readFileSync(path.join(__dirname, 'fixtures', 'page_helpers.js'), 'utf8');
const src = fs.readFileSync(path.join(__dirname, '..', 'site', 'exec-summary.js'), 'utf8');
// sales rows in the rollup layout: [day, AM, brand, type, region, source, session, net, gross, disc, orders], money in paise
const row = (d, b, r, s, ses, netRs, discRs, orders) => [d, 0, b, 0, r, s, ses, netRs * 100, (netRs + discRs) * 100, discRs * 100, orders];
const ROWS = [
  row(Y, 0, 0, 0, 0, 9000, 900, 10), row(Y, 1, 0, 1, 1, 4000, 400, 4),                  // yesterday: Alpha, Beta
  row(Y - 7, 0, 0, 0, 0, 12000, 1000, 12), row(Y - 7, 1, 0, 1, 1, 6000, 600, 6),         // last week: Alpha, Beta
  row(Y - 7, 0, 1, 1, 0, 8000, 800, 8),                                                   // last week: Gamma
  row(Y - 1, 0, 0, 0, 0, 9000, 900, 9), row(Y - 1, 1, 0, 1, 1, 4000, 400, 4), row(Y - 1, 0, 1, 1, 0, 5000, 500, 5),
  row(dayOf(2026, 11, 2), 0, 0, 0, 0, 20000, 2000, 20), row(dayOf(2026, 10, 5), 0, 0, 0, 0, 90000, 9000, 90)];
const DAY_MON = (() => { const a = new Int32Array(800); for (let d = 0; d < 800; d++) { const x = new Date(BASE + d * DAY); a[d] = (x.getUTCFullYear() - 2025) * 12 + x.getUTCMonth(); } return a; })();
const monStart = k => Math.round((Date.UTC(2025 + Math.floor(k / 12), k % 12, 1) - BASE) / DAY);

function makeCtx(loadGz) {
  const ctx = { console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, Promise, Error, RegExp, Int32Array,
    SUBS: { sales: [['daily', 'Daily'], ['monthlypres', 'Monthly Presentation']] },
    salesPeriodView: kind => `BASE:${kind}`, render: () => {}, loadGz,
    S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
    PERIOD: { kind: 'daily', key: Y }, ROLL: { rows: ROWS }, STORE_ROWS: new Map(),
    M: { brands: ['Frozen Bottle', 'Madno'], regions: ['KA', 'TN'], sources: ['In Store', 'Swiggy'], sessions: ['Lunch', 'Dinner'],
         types: ['COCO', 'FOFO'], stores: [], last_day: Y },
    DAY_MON, monStart };
  ctx.window = ctx;
  vm.createContext(ctx);
  vm.runInContext(helpers, ctx);
  vm.runInContext(src, ctx);
  return ctx;
}
const view = ctx => vm.runInContext("salesPeriodView('mdsummary')", ctx);
const NOTE = 'The cause analysis, the actions and the driver tables are for all India';

(async () => {
  // 1. the tab is the last sub-tab of Sales
  const ctx = makeCtx(() => Promise.resolve(data));
  check('the MD summary is the last sub-tab of the Sales tab', JSON.stringify(ctx.SUBS.sales[ctx.SUBS.sales.length - 1]) === '["mdsummary","MD summary"]');
  check('the other sub-tabs are the page\'s own', vm.runInContext("salesPeriodView('daily')", ctx) === 'BASE:daily');

  // orders and average order come from the same rows: 14 orders, ₹1,30,000 net in the test data for 20 Nov is ₹13,000 over 14 orders = ₹929
  ctx.PERIOD.key = Y;
  const headline = view(ctx);
  check('orders on the headline: 14 (no NaN)', headline.includes('>14</div>') && !headline.includes('NaN'), headline.slice(0, 200));
  check('average order on the headline: ₹929 (₹13,000 over 14 orders)', headline.includes('₹929'));
  // 2. all India, the report's own day: the headline, the cause analysis and the drivers
  view(ctx);
  await tick();
  let html = view(ctx);
  check('all India: the headline is ₹13,000, down 50.0% against last week', html.includes('₹13,000') && html.includes('−50.0% vs last week'));
  check('all India: month to date ₹77,000, down 14.4% against last month', html.includes('₹77,000') && html.includes('−14.4% vs last month'));
  check('all India: the cause analysis and the actions are shown', html.includes('How it went, and why') && html.includes('Largest store drop: Gamma'));
  check('all India: the drivers are shown', html.includes('Stores: largest drops, yesterday against last week'));
  check('all India: no note about filters', !html.includes(NOTE));

  // 3. a brand filter (Madno): the headline follows it; the cause analysis is hidden, with a note
  ctx.S.brand = '1';
  html = view(ctx);
  check('Madno: yesterday is ₹4,000, down 33.3% against last week', html.includes('₹4,000') && html.includes('−33.3% vs last week'));
  check('Madno: month to date is ₹14,000', html.includes('₹14,000'));
  check('Madno: the cause analysis is hidden, with the note that it is for all India', !html.includes('How it went, and why') && html.includes(NOTE));
  ctx.S.brand = 'all';

  // 4. a region filter (KA): Alpha and Beta only
  ctx.S.region = '0';
  html = view(ctx);
  check('region KA: yesterday is ₹13,000 (Alpha and Beta, Gamma is in TN)', html.includes('₹13,000') && !html.includes('How it went, and why'));
  ctx.S.region = 'all';

  // 5. a store filter: Alpha only (its own store rows)
  ctx.S.store = '0';
  html = view(ctx);
  check('a store filter hides the cause analysis too', !html.includes('How it went, and why') && html.includes(NOTE));
  ctx.S.store = 'all';

  // 6. another date selected: the headline follows the date; the cause analysis is hidden
  ctx.PERIOD.key = Y - 1;
  html = view(ctx);
  check('the day before: the headline is ₹18,000 (the day before the report day)', html.includes('₹18,000'));
  check('another date: no cause analysis, with the note', !html.includes('How it went, and why') && html.includes(NOTE));
  ctx.PERIOD.key = Y;

  // 7. back to all India on the report's day: the cause analysis is back
  html = view(ctx);
  check('back to all India on the report day: the cause analysis is shown again', html.includes('How it went, and why'));

  // 8. a login without the file: a message, no error
  const no = makeCtx(() => Promise.reject(new Error('Failed to fetch')));
  view(no);
  await tick();
  check('no file for this login: the headline still shows, and the cause analysis says it is not available yet',
    view(no).includes('₹13,000') && view(no).includes('not available for this login yet') && !view(no).includes('Failed to fetch'));

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
