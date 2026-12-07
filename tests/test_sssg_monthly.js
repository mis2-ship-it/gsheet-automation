// SSSG% and the Monthly Presentation (v4): one filter row (AM and months); the brand, region, store type, source, session and
// store name come from the page's filters; the same-store and total sales of this year and last year in separate columns; the
// rating feedback and the food cost summary from their own modules. Synthetic stores, hand-worked figures.
// Run from the repo root: node tests/test_sssg_monthly.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const key = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const monStartK = mi => Math.round((Date.UTC(2025 + Math.floor(mi / 12), mi % 12, 1) - BASE) / DAY);
const monEndK = mi => Math.round((Date.UTC(2025 + Math.floor(mi / 12), mi % 12 + 1, 0) - BASE) / DAY);
const NOV26 = 22, NOV25 = 10;
// Stores: index, name, AM, brand, region, type, source; monthly net sales (rupees) with a default.
const STORES = [
  { i: 0, name: 'Alpha', a: 0, brand: 0, region: 0, rname: 'KA', type: 0, tname: 'COCO', source: 0, def: 100000, set: { [NOV26]: 110000 } },
  { i: 1, name: 'Beta', a: 0, brand: 1, region: 0, rname: 'KA', type: 1, tname: 'FOFO', source: 1, def: 200000, set: { [NOV26]: 180000 } },
  { i: 2, name: 'Gamma', a: 1, brand: 0, region: 1, rname: 'TN', type: 0, tname: 'COCO', source: 2, def: 50000, set: { [NOV26]: 60000 } },
  { i: 3, name: 'Delta', a: 1, brand: 1, region: 1, rname: 'TN', type: 1, tname: 'FOFO', source: 0, def: 80000, set: { [NOV26]: 0 } },
  { i: 4, name: 'Sarjapura 3', a: 1, brand: 0, region: 1, rname: 'TN', type: 1, tname: 'FOFO', source: 3, def: 40000, set: { [NOV26]: 60000 } }];
const M = {
  stores: STORES.map(s => ({ i: s.i, name: s.name, a: s.a, region: s.rname, type: s.tname })),
  ams: ['Reazul', 'Akash'], brands: ['Frozen Bottle', 'Madno'], regions: ['KA', 'TN'],
  sources: ['In Store', 'Swiggy', 'Zomato', 'Ownly'], types: ['COCO', 'FOFO', 'Unmapped'],
  sessions: ['Lunch', 'Dinner '], platforms: ['Swiggy', 'Zomato', 'Google'], last_day: key(2026, 11, 30)
};
const STORE_ROWS = new Map();
for (const s of STORES) {
  const rows = [];
  for (let mi = 0; mi <= NOV26; mi++) {
    const net = mi in s.set ? s.set[mi] : s.def;
    if (!net) continue;
    rows.push([monStartK(mi) + 4, s.i, s.brand, s.type, s.region, s.source, mi % 2 === 0 ? 0 : 1, net * 100, net * 100, net * 10, 10]);
  }
  STORE_ROWS.set(s.i, rows);
}
const S = { brand: 'all', region: 'all', type: 'all', source: 'all', session: 'all', store: 'all' };
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise, Float64Array, Int16Array,
  M, S, STORE_ROWS, RAT: { rows: [] }, SUBS: { sales: [['daily', 'Daily'], ['spike', 'Spike days'], ['monthly', 'Monthly']] },
  PERIOD: { key: NOV26 }, render: () => {}, toDate: k => new Date(BASE + k * DAY), monEnd: monEndK, monStart: monStartK,
  salesPeriodView: kind => `BASE:${kind}`,
  document: { addEventListener: () => {}, getElementById: () => null, createElement: () => ({ id: '', textContent: '' }), head: { appendChild() {} } },
  FB_INS: { INS: { loaded: true }, insLoad() {} }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'sssg-monthly.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_SMM, SMM = FB.SMM;
const names = list => list.map(i => STORES[i].name).sort();
const setF = o => {
  Object.assign(S, { brand: 'all', region: 'all', type: 'all', source: 'all', session: 'all', store: 'all' });
  if (o.region !== undefined) S.region = o.region;
  if (o.type !== undefined) S.type = o.type;
  if (o.source !== undefined) S.source = o.source;
  if (o.session !== undefined) S.session = o.session;
  SMM.f.am = o.am || 'all';
  FB.smmSyncFilters();
};
const sssg = () => { const all = FB.smmAll(SMM.f); const { same, liveY } = FB.smmSame(all, NOV26, NOV25); return { same: names(same), r: FB.smmGroupRow(all, same, NOV26, NOV25) }; };
const close = (a, b, eps = 0.01) => Math.abs(a - b) < eps;

(async () => {
  FB.smmInit();
  check('the default months: November 2026 against November 2025', SMM.a === NOV26 && SMM.b === NOV25);

  // 1. one filter row: the months and the AM; the rest comes from the page
  setF({});
  const bar = FB.smmBar('sssg');
  check('the filter section is one row', (bar.match(/class="smm-row"/g) || []).length === 1);
  check('the row holds the months, the chart metric and the AM', ['data-smm="a"', 'data-smm="b"', 'data-smm="metric"', 'data-smm="am"'].every(x => bar.includes(x)));
  check('no brand, region, store type, source or store filter is repeated here', ['brand', 'region', 'type', 'channel', 'store'].every(x => !bar.includes('data-smm="' + x + '"')));
  const mpBar = FB.smmBar('monthlypres');
  check('the Monthly Presentation has one filter row too (current month and AM)', (mpBar.match(/class="smm-row"/g) || []).length === 1 && mpBar.includes('data-smm="am"') && !mpBar.includes('data-smm="metric"'));

  // 2. SSSG under the page's filters
  setF({});
  const all0 = sssg();
  check('overall: the same stores Alpha, Beta, Gamma and Sarjapura 3; SSSG +5.1%', JSON.stringify(all0.same) === JSON.stringify(['Alpha', 'Beta', 'Gamma', 'Sarjapura 3']) && close(all0.r.growth, 5.128));
  setF({ type: '0' });
  const coco = sssg();
  check('the page COCO: Alpha and Gamma, +13.3%; Sarjapura 3 is left out', JSON.stringify(coco.same) === JSON.stringify(['Alpha', 'Gamma']) && close(coco.r.growth, 13.333));
  setF({ region: '0' });
  const ka = sssg();
  check('the page region KA: Alpha and Beta, −3.3%', JSON.stringify(ka.same) === JSON.stringify(['Alpha', 'Beta']) && close(ka.r.growth, -3.333));
  setF({ source: '1' });
  const sw = sssg();
  check('the page source Swiggy: Beta only, −10.0%', JSON.stringify(sw.same) === JSON.stringify(['Beta']) && close(sw.r.growth, -10));
  setF({});

  // 3. the SSSG tab: the chart, the 12 months with separate columns, the session and store-wise tables
  SMM.metric = 'net';
  const sv = FB.smmSSSGView();
  check('the session-wise table comes after source and before the area managers', sv.indexOf('Session-wise performance') > sv.indexOf('By source') && sv.indexOf('By area manager') > sv.indexOf('Session-wise performance'));
  check('the session names are trimmed (Dinner)', sv.includes('<td>Dinner</td>') && sv.includes('<td>Lunch</td>'));
  check('the store-wise table comes after the chart, and lists Alpha at +10.0%', sv.indexOf('Store-wise performance') > sv.indexOf('Live stores:') && sv.includes('>Alpha<') && sv.includes('+10.0%'));
  SMM.metric = 'orders';
  check('chart on orders: 50 orders a year ago, 40 now, −20.0%', FB.smmSSSGView().includes('Live stores: Orders and growth') && FB.smmSSSGView().includes('−20.0%'));
  SMM.metric = 'dis';
  check('chart on Dis %: 10.0%, growth in points (+0.0 pts)', FB.smmSSSGView().includes('10.0%') && FB.smmSSSGView().includes('+0.0 pts'));
  SMM.metric = 'off';
  check('chart on offline sales: growth −38.9%', FB.smmSSSGView().includes('−38.9%'));
  SMM.metric = 'net';

  const allT = FB.smmAll(SMM.f);
  const tr = FB.smmTrend12(allT, NOV26 - 11, NOV26);
  check('12 months: the same stores this year and last year are in separate columns', tr.includes('Same stores: this year') && tr.includes('Same stores: last year'));
  check('November 2026: same stores ₹4,10,000 this year, ₹3,90,000 last year, SSSG +5.1%', tr.includes('₹4,10,000') && tr.includes('₹3,90,000') && tr.includes('+5.1%'));
  check('November 2026: total ₹4,10,000 this year, ₹4,70,000 last year, YoY −12.8%', tr.includes('Total: last year') && tr.includes('₹4,70,000') && tr.includes('−12.8%'));
  check('the 12 months run from Dec 2025 to Nov 2026', tr.includes('Dec 2025') && tr.includes('Nov 2026'));
  const l12 = FB.smmLast12Mp(allT, NOV26, () => 0);
  check('the presentation’s 12 months: same stores and totals in separate columns, SSSG +5.1%', l12.includes('Same stores: this year') && l12.includes('Total: last year') && l12.includes('+5.1%'));

  // 4. the Monthly Presentation: the rating and the food cost come from their own modules
  ctx.FB_RF = { section: () => '<p>RF-SECTION</p>' };
  ctx.FB_FCT = { summaryHtml: () => '<p>FCT-SUMMARY</p>' };
  const mp = FB.smmMPView();
  check('the rating section comes from the feedback module', mp.includes('RF-SECTION'));
  check('the food cost summary comes from the Food Cost tab', mp.includes('FCT-SUMMARY'));
  delete ctx.FB_FCT;
  check('without the Food Cost tab, the presentation says food cost is not in the site yet', FB.smmMPView().includes('Food cost is not in this site yet'));

  // 4d. the months: a base later than the current month is swapped; the table follows the selected months
  SMM.a = 0; SMM.b = NOV26; SMM.from = 0; SMM.to = NOV26; SMM.metric = 'net';
  const swapped = run("salesPeriodView('sssg')");
  check('selecting Jan 2025 then Nov 2026 is shown as Nov 2026 against Jan 2025', swapped.includes('SSSG%: Nov 2026 against Jan 2025') && SMM.a === NOV26 && SMM.b === 0);
  check('the swap is said on the page', swapped.includes('The two months were swapped'));
  check('Nov 26 against Jan 25: same stores ₹4,10,000 against ₹3,90,000, SSSG +5.1%', swapped.includes('₹4,10,000') && swapped.includes('₹3,90,000') && swapped.includes('+5.1%'));
  check('the table shows every selected month, from Jan 2025 to Nov 2026', swapped.includes('<td>Jan 2025</td>') && swapped.includes('<td>Nov 2026</td>'));
  SMM.a = NOV26; SMM.b = NOV25; SMM.from = NOV26 - 11; SMM.to = NOV26;
  check('the labels: Current month, and Compare with (base month)', run("salesPeriodView('sssg')").includes('Current month') && run("salesPeriodView('sssg')").includes('Compare with (base month)'));

  // 5. the tabs and the wrapper
  check('the tabs come after Spike days', JSON.stringify(ctx.SUBS.sales.map(x => x[0])) === JSON.stringify(['daily', 'spike', 'sssg', 'monthlypres', 'monthly']));
  check('the other tabs still come from the page', run("salesPeriodView('daily')") === 'BASE:daily');
  check('the SSSG tab is built here', run("salesPeriodView('sssg')").includes('SSSG%: Nov 2026 against Nov 2025'));

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
