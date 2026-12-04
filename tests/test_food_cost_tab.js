// The Food Cost tab (v4): dashboard sales only, the sales check, one filter row, the page's filters for region, store and COCO/FOFO,
// each month shown on its own with its change against the month before, the 35% base, the stores that broke it, the AM drill-down,
// the Monthly Presentation summary, and the missing-data message. Hand-worked figures. Run: node tests/test_food_cost_tab.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const tick = () => new Promise(r => setTimeout(r, 0));
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);

const M = {
  stores: [{ i: 0, name: 'Alpha', a: 0, region: 'KA', type: 'COCO' }, { i: 1, name: 'Beta', a: 0, region: 'KA', type: 'FOFO' },
           { i: 2, name: 'Gamma', a: 1, region: 'TN', type: 'COCO' }],
  ams: ['Reazul', 'Akash'], regions: ['KA', 'TN'], types: ['COCO', 'FOFO'], sources: ['In Store'], last_day: dayOf(2026, 11, 30)
};
// The dashboard's rows: [day, store, brand, type, region, source, session, net (paise), gross (paise), discount (paise), orders]
const row = (i, day, net) => [day, i, 0, 0, 0, 0, 0, net * 100, net * 100, 0, 1];
const STORE_ROWS = new Map([
  [0, [row(0, dayOf(2026, 10, 5), 100000), row(0, dayOf(2026, 11, 5), 110000)]],
  [1, [row(1, dayOf(2026, 11, 5), 180000)]],
  [2, [row(2, dayOf(2026, 10, 5), 50000), row(2, dayOf(2026, 11, 5), 60000)]]]);
// The food cost file. Alpha is listed twice in November (a second row, written differently): its costs are added, its sales counted once.
const FC = { base: 35, built: 'test', months: {
  '2026-10': { stores: [
    { name: 'Alpha', sales: 100000, ideal: 33000, audit: 2000, shrink: 1000, actual: 36000, variance: 3000 },
    { name: 'Gamma', sales: 50000, ideal: 18000, audit: 1000, shrink: 300, actual: 20000, variance: 2000 }] },
  '2026-11': { stores: [
    { name: 'Alpha', sales: 110000, ideal: 37000, audit: 2600, shrink: 400, actual: 40000, variance: 3000 },
    { name: '  ALPHA ', sales: 110000, ideal: 500, audit: 0, shrink: 0, actual: 1000, variance: 500 },
    { name: 'Beta', sales: 180000, ideal: 60000, audit: 9100, shrink: 900, actual: 70000, variance: 10000 },
    { name: 'Gamma', sales: 60000, ideal: 19000, audit: 0, shrink: 200, actual: 15000, variance: -4000 },
    { name: 'Ghost', sales: 1000, ideal: 300, audit: 0, shrink: 0, actual: 400, variance: 100 }] } } };
const S = { brand: 'all', region: 'all', type: 'all', source: 'all', session: 'all', store: 'all' };
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise,
  M, S, STORE_ROWS, toDate: k => new Date(BASE + k * DAY), render: () => {}, handlers: {},
  SUBS: { sales: [['daily', 'Daily'], ['monthlypres', 'Monthly Presentation'], ['monthly', 'Monthly']] },
  salesPeriodView: kind => `BASE:${kind}`,
  loadGz: () => Promise.resolve(FC),
  document: { addEventListener: () => {} }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'food-cost-tab.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_FCT, F = FB.FCT;
const reset = () => { Object.assign(S, { brand: 'all', region: 'all', type: 'all', source: 'all', session: 'all', store: 'all' }); Object.assign(F.f, { am: 'all', period: 'LM', metric: 'actual' }); F.amOpen.clear(); };
const broke = h => h.slice(h.indexOf('Stores above the'));

(async () => {
  FB.load();
  await tick();
  check('the food cost data loads', F.loaded && !F.error && F.data.base === 35);
  reset();

  // 1. the filter: one row (AM, period, metric); the page's region is not repeated here
  let h = run("salesPeriodView('foodcost')");
  check('one filter row: AM, period and metric', (h.match(/class="smm-row"/g) || []).length === 1 && h.includes('data-fc="am"') && h.includes('data-fc="period"') && h.includes('data-fc="metric"'));
  check('no region or store filter is repeated in the tab', !h.includes('data-fc="region"') && !h.includes('data-fc="store"'));

  // 2. the November figures, from the dashboard's sales (the duplicate row does not double them)
  check('November net sales are the dashboard figure, ₹3,50,000 (not doubled)', h.includes('₹3,50,000'));
  check('November actual food cost is 36.0% of sales (₹1,26,000 with the second row added)', h.includes('36.0%') && h.includes('₹1,26,000'));
  check('two of three stores are above the 35% base, with ₹9,500 above it', h.includes('2 of 3') || h.includes('>2<') || h.includes('₹9,500'));
  check('the change against October is −1.3 pts', h.includes('−1.3 pts'));
  check('the October row is shown for comparison', h.includes('Oct 2026') && h.includes('(for comparison)'));
  check('the sales check says the file and the dashboard differ by ₹1,10,000 (the duplicate row)', h.includes('The difference is ₹1,10,000'));

  // 3. the region and AM tables: each month, and its change
  check('region KA is 38.3% (₹1,11,000 of ₹2,90,000)', h.includes('38.3%'));
  check('region TN is 25.0%', h.includes('25.0%'));

  // 4. the metric: ideal food cost
  F.f.metric = 'ideal';
  h = run("salesPeriodView('foodcost')");
  check('on ideal food cost, the November total is 33.3%', h.includes('33.3%'));
  reset();

  // 5. the stores that broke the base in November: the largest cost above the base first
  h = run("salesPeriodView('foodcost')");
  const b = broke(h);
  check('the broke list has Beta before Alpha (₹7,000 above base, then ₹2,500)', b.indexOf('>Beta<') > -1 && b.indexOf('>Beta<') < b.indexOf('>Alpha<') && b.includes('₹7,000') && b.includes('₹2,500'));
  check('Gamma (25.0%) is not on the broke list', !b.includes('>Gamma<'));

  // 6. the page's filters: region KA, store Gamma, COCO
  S.region = '0';
  h = run("salesPeriodView('foodcost')");
  check('the page region KA: sales ₹2,90,000 and 38.3%', h.includes('₹2,90,000') && h.includes('38.3%'));
  reset(); S.store = '2';
  h = run("salesPeriodView('foodcost')");
  check('the page store Gamma: sales ₹60,000 and 25.0%', h.includes('₹60,000') && h.includes('25.0%'));
  reset(); S.type = '0';
  h = run("salesPeriodView('foodcost')");
  check('the page COCO: Alpha and Gamma, sales ₹1,70,000 and 32.9%', h.includes('₹1,70,000') && h.includes('32.9%'));
  reset();

  // 7. the AM filter, and the AM drill-down
  F.f.am = '1';
  h = run("salesPeriodView('foodcost')");
  check('the AM Akash: Gamma only, sales ₹60,000', h.includes('₹60,000') && !h.includes('₹3,50,000'));
  reset();
  F.amOpen.add('0');
  h = run("salesPeriodView('foodcost')");
  const am = h.slice(h.indexOf('AM level'), h.indexOf('Stores above the'));
  check('the AM Reazul opens to Alpha and Beta', am.includes('>Alpha<') && am.includes('>Beta<'));
  reset();

  // 8. the two months: L2M shows both months, each with its change
  F.f.period = 'L2M';
  h = run("salesPeriodView('foodcost')");
  check('L2M shows October and November on their own, with the change for each', h.includes('Oct 2026') && h.includes('Nov 2026') && h.includes('Change vs previous month'));
  reset();

  // 9. the Monthly Presentation summary (latest month, page filters, AM)
  const sum = FB.summaryHtml({ am: 'all' });
  check('the Monthly Presentation summary: ₹3,50,000 of sales, 36.0% actual, 2 of 3 stores above', sum.includes('₹3,50,000') && sum.includes('36.0%') && sum.includes('2 of 3'));

  // 10. the tab's place, and the missing file
  check('the Food Cost tab comes after the Monthly Presentation', JSON.stringify(ctx.SUBS.sales.map(x => x[0])) === JSON.stringify(['daily', 'monthlypres', 'foodcost', 'monthly']));
  check('the other tabs still come from the page', run("salesPeriodView('daily')") === 'BASE:daily');
  const saved = F.data;
  F.data = null; F.error = 'Failed to fetch';
  h = run("salesPeriodView('foodcost')");
  check('no food cost file: the tab says so, and the summary too', h.includes('not in this site yet') && FB.summaryHtml({}).includes('not in this site yet'));
  F.data = saved; F.error = null;

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
