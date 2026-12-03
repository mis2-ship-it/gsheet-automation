// The Food Cost tab: the periods, the region, AM and store filters, the metric on each table, the 35% base, the stores that
// broke it, the AM drill-down, the summary for the Monthly Presentation, and the missing-data message. Hand-worked figures.
// Run from the repo root: node tests/test_food_cost_tab.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const tick = () => new Promise(r => setTimeout(r, 0));

const M = {
  stores: [{ i: 0, name: 'Alpha', a: 0, region: 'KA', type: 'COCO' }, { i: 1, name: 'Beta', a: 0, region: 'KA', type: 'FOFO' },
           { i: 2, name: 'Gamma', a: 1, region: 'TN', type: 'COCO' }],
  ams: ['Reazul', 'Akash'], regions: ['KA', 'TN'], types: ['COCO', 'FOFO'], sources: ['In Store'], last_day: 0
};
// The food cost file: months, and each store's sales and costs (rupees). "Ghost" is not on the dashboard.
const FC = { base: 35, built: 'test', months: {
  '2026-10': { stores: [{ name: 'Alpha', sales: 100000, ideal: 33000, audit: 2000, shrink: 1000, actual: 36000, variance: 3000 }] },
  '2026-11': { stores: [
    { name: 'Alpha', sales: 110000, ideal: 37000, audit: 2600, shrink: 400, actual: 40000, variance: 3000 },
    { name: 'Beta', sales: 180000, ideal: 60000, audit: 9100, shrink: 900, actual: 70000, variance: 10000 },
    { name: 'Gamma', sales: 60000, ideal: 19000, audit: 0, shrink: 200, actual: 15000, variance: -4000 },
    { name: 'Ghost', sales: 1000, ideal: 300, audit: 0, shrink: 0, actual: 400, variance: 100 }] } } };
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise,
  M, SUBS: { sales: [['daily', 'Daily'], ['monthlypres', 'Monthly Presentation'], ['monthly', 'Monthly']] },
  render: () => {}, salesPeriodView: kind => `BASE:${kind}`, handlers: {},
  loadGz: () => Promise.resolve(FC),
  document: { addEventListener: (t, f) => { (ctx.handlers[t] = ctx.handlers[t] || []).push(f); } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'food-cost-tab.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_FCT;
const F = FB.FCT;
const setF = o => Object.assign(F.f, { region: 'all', am: 'all', store: 'all', period: 'LM' }, o);

(async () => {
  FB.load();
  await tick();
  check('the data loads', F.loaded && !F.error && F.data && F.data.base === 35);

  // 1. the periods
  check('LM is the latest month; L2M is the last two months', JSON.stringify(FB.periodKeys('LM')) === '["2026-11"]' && JSON.stringify(FB.periodKeys('L2M')) === '["2026-10","2026-11"]');

  // 2. the tab, Latest month
  setF({});
  let html = run("salesPeriodView('foodcost')");
  check('the tab shows the period, the region, AM and drill-down tables, and the stores that broke the base',
    html.includes('Food Cost: LM') && html.includes('Region level') && html.includes('AM level, and AM + store level') && html.includes('Stores that broke the 35% base'));
  check('the region KA: net sales ₹2,90,000, actual 37.9%, actual cost ₹1,10,000', html.includes('₹2,90,000') && html.includes('37.9%') && html.includes('₹1,10,000'));
  const brk = html.slice(html.indexOf('Stores that broke'));
  check('the broke list is sorted by the cost above base: Beta (₹7,000) before Alpha (₹1,500)', brk.indexOf('>Beta<') > -1 && brk.indexOf('>Beta<') < brk.indexOf('>Alpha<') && brk.includes('₹7,000') && brk.includes('₹1,500'));
  check('Gamma (25.0% actual) is not on the broke list', !brk.includes('>Gamma<'));
  check('the unmatched row is said, not counted', html.includes('1 row(s) in the food cost file are for stores that are not on this dashboard'));

  // 3. metric on each table
  F.m.region = 'ideal';
  html = run("salesPeriodView('foodcost')");
  check('the region table on ideal food cost: KA 33.4%, ₹97,000', html.includes('33.4%') && html.includes('₹97,000'));
  F.m.region = 'actual';
  F.m.broke = 'ideal';
  html = run("salesPeriodView('foodcost')");
  const brk2 = html.slice(html.indexOf('Stores that broke'));
  check('the broke list on ideal food cost shows Beta at ₹60,000', brk2.includes('₹60,000'));
  F.m.broke = 'actual';

  // 4. the period: the last two months
  setF({ period: 'L2M' });
  html = run("salesPeriodView('foodcost')");
  check('L2M: KA net sales ₹3,90,000 and actual 37.4%', html.includes('₹3,90,000') && html.includes('37.4%'));
  check('L2M: Alpha is on the broke list with ₹2,500 above the base', html.slice(html.indexOf('Stores that broke')).includes('₹2,500'));

  // 5. the store filter
  setF({ store: '0' });
  html = run("salesPeriodView('foodcost')");
  check('the store filter Alpha: only its ₹1,10,000 is in the tables', html.includes('₹1,10,000') && !html.includes('₹2,90,000'));
  setF({});

  // 6. the AM drill-down: the AM opens to its stores
  F.amOpen.add(0);
  html = run("salesPeriodView('foodcost')");
  const am = html.slice(html.indexOf('AM level'), html.indexOf('Stores that broke'));
  check('the AM Reazul opens to Alpha and Beta', am.includes('>Alpha<') && am.includes('>Beta<'));
  F.amOpen.delete(0);

  // 7. the summary for the Monthly Presentation (the latest month, all stores)
  const sum = FB.summaryHtml({ region: 'all', am: 'all', store: 'all', type: 'all' });
  check('the Monthly Presentation summary: actual 35.7% of ₹3,50,000, 2 of 3 stores above the base', sum.includes('35.7%') && sum.includes('₹3,50,000') && sum.includes('2 of 3'));

  // 8. the tab is in the Sales tabs, after the Monthly Presentation; the page's own tabs still come from the page
  check('the Food Cost tab comes after the Monthly Presentation', JSON.stringify(ctx.SUBS.sales.map(x => x[0])) === JSON.stringify(['daily', 'monthlypres', 'foodcost', 'monthly']));
  check('the other tabs still come from the page', run("salesPeriodView('daily')") === 'BASE:daily');

  // 9. the missing file: the message, and no crash
  const saved = F.data;
  F.data = null; F.error = 'Failed to fetch';
  html = run("salesPeriodView('foodcost')");
  check('no food cost file: the tab says it is not in the site yet', html.includes('not in this site yet') && html.includes('Failed to fetch'));
  check('no food cost file: the summary for the Monthly Presentation says so too', FB.summaryHtml({}).includes('not in this site yet'));
  F.data = saved; F.error = null;

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
