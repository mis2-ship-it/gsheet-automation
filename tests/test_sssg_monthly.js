// SSSG% and the Monthly Presentation (v2): the filters on two rows, the store types from the manifest, the source list, the
// session and store-wise tables, the chart metrics, the rating (Swiggy and Zomato), and the food cost. Synthetic stores with
// hand-worked figures. Run from the repo root: node tests/test_sssg_monthly.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const key = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const monStartK = mi => Math.round((Date.UTC(2025 + Math.floor(mi / 12), mi % 12, 1) - BASE) / DAY);
const monEndK = mi => Math.round((Date.UTC(2025 + Math.floor(mi / 12), mi % 12 + 1, 0) - BASE) / DAY);
const NOV26 = 22, OCT26 = 21, NOV25 = 10;

// Stores: index, name, region, type, AM, the source of its sales, and the net sales of each month (rupees; default otherwise).
const STORES = [
  { i: 0, name: 'Alpha', a: 0, brand: 0, region: 0, rname: 'KA', type: 0, tname: 'COCO', source: 0, def: 100000, set: { [NOV26]: 110000 } },
  { i: 1, name: 'Beta', a: 0, brand: 1, region: 0, rname: 'KA', type: 1, tname: 'FOFO', source: 1, def: 200000, set: { [NOV26]: 180000 } },
  { i: 2, name: 'Gamma', a: 1, brand: 0, region: 1, rname: 'TN', type: 0, tname: 'COCO', source: 2, def: 50000, set: { [NOV26]: 60000 } },
  { i: 3, name: 'Delta', a: 1, brand: 1, region: 1, rname: 'TN', type: 1, tname: 'FOFO', source: 0, def: 80000, set: { [NOV26]: 0 } },
  { i: 4, name: 'Sarjapura 3', a: 1, brand: 0, region: 1, rname: 'TN', type: 1, tname: 'FOFO', source: 3, def: 40000, set: { [NOV26]: 60000 } }
];
const M = {
  stores: STORES.map(s => ({ i: s.i, name: s.name, a: s.a, region: s.rname, type: s.tname })),
  ams: ['Reazul', 'Akash'], brands: ['Frozen Bottle', 'Madno'], regions: ['KA', 'TN'],
  sources: ['In Store', 'Swiggy', 'Zomato', 'Ownly'], types: ['COCO', 'FOFO', 'Unmapped'],   // the manifest's list (no storeTypes)
  sessions: ['Lunch', 'Dinner '], platforms: ['Swiggy', 'Zomato', 'Google'], last_day: key(2026, 11, 30), has_live: false
};
const STORE_ROWS = new Map();
for (const s of STORES) {
  const rows = [];
  for (let mi = 0; mi <= NOV26; mi++) {
    const net = mi in s.set ? s.set[mi] : s.def;
    if (!net) continue;
    // [day, store, brand, type, region, source, session, net (paise), gross (paise), discount (paise), orders]; Dis % = 10%
    rows.push([monStartK(mi) + 4, s.i, s.brand, s.type, s.region, s.source, mi % 2 === 0 ? 0 : 1, net * 100, net * 100, net * 10, 10]);
  }
  STORE_ROWS.set(s.i, rows);
}
// Ratings: a row is [day, store, brand, type, region, platform, rated, rating sum x100, orders, s1..s5, issues, c0..c5].
const rrow = (day, store, brand, type, region, platform, rated, avg, orders, s) => {
  const r = [day, store, brand, type, region, platform, rated, Math.round(avg * rated * 100), orders, ...s, 0, 0, 0, 0, 0, 0, 0];
  return r;
};
const RAT = { rows: [
  rrow(monStartK(NOV26) + 5, 0, 0, 0, 0, 0, 10, 4.0, 12, [1, 1, 2, 2, 4]),   // Swiggy, Alpha, Nov 2026
  rrow(monStartK(NOV26) + 6, 1, 1, 1, 0, 1, 10, 3.0, 14, [2, 3, 2, 2, 1]),   // Zomato, Beta, Nov 2026
  rrow(monStartK(NOV26) + 7, 2, 0, 0, 1, 2, 10, 5.0, 10, [0, 0, 0, 0, 10]), // Google (left out), Gamma, Nov 2026
  rrow(monStartK(NOV25) + 5, 0, 0, 0, 0, 0, 10, 3.5, 12, [0, 2, 4, 3, 1])   // Swiggy, Alpha, Nov 2025
] };
const FC = { base: 35, months: {
  '2026-11': { stores: [
    { name: 'Alpha', sales: 110000, ideal: 37000, actual: 40000, shrink: 400, variance: 3000 },
    { name: 'Beta', sales: 180000, ideal: 60000, actual: 70000, shrink: 900, variance: 10000 },
    { name: 'Gamma', sales: 60000, ideal: 19000, actual: 15000, shrink: 200, variance: -4000 }] },
  '2026-10': { stores: [{ name: 'Alpha', sales: 100000, ideal: 33000, actual: 36000, shrink: 300, variance: 3000 }] } } };
// The rating feedback (company-level): a month's categories, products (with what customers said) and complaint types.
const RI = { built: 'test', months: { '2026-11': {
  categories: [{ name: 'Cold Coffee', rated: 40, avg: 4.2, pos: 30, neg: 4 }, { name: 'Shakes', rated: 20, avg: 4.5, pos: 17, neg: 1 }],
  items: [{ name: 'Belgian Shake', category: 'Shakes', rated: 12, avg: 4.8, pos: 11, neg: 0, positive: ['Loved it', 'Thick and rich'], negative: [] },
          { name: 'Cookie', category: 'Bakery', rated: 6, avg: 2.5, pos: 1, neg: 3, positive: ['Good'], negative: ['Dry'] }],
  complaints: [{ name: 'Quantity Issue', count: 9, sample: ['Less quantity'] }, { name: 'Wrong Item', count: 4, sample: ['Got the wrong flavour'] }] } } };
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Float64Array, Int16Array, Promise,
  M, STORE_ROWS, RAT, SUBS: { sales: [['daily', 'Daily'], ['spike', 'Spike days'], ['monthly', 'Monthly']] },
  PERIOD: { key: NOV26 }, render: () => {}, handlers: {},
  toDate: k => new Date(BASE + k * DAY), monEnd: monEndK, monStart: monStartK,
  salesPeriodView: kind => `BASE:${kind}`,
  loadGz: p => Promise.resolve(p.includes('ratings_items') ? RI : FC),
  document: { addEventListener: (t, f) => { (ctx.handlers[t] = ctx.handlers[t] || []).push(f); }, getElementById: () => null,
              createElement: () => ({ id: '', textContent: '' }), head: { appendChild() {} } },
  FB_INS: { INS: { loaded: true }, insLoad() {} }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'sssg-monthly.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_SMM;
const SMM = FB.SMM;
const names = list => list.map(i => STORES[i].name).sort();
const setF = o => { SMM.f = Object.assign({ brand: 'all', region: 'all', type: 'all', am: 'all', channel: 'all', store: 'all' }, o); };
const sssg = o => { setF(o); const all = FB.smmAll(SMM.f); const { same, liveY } = FB.smmSame(all, NOV26, NOV25); return { same: names(same), liveY: liveY.length, r: FB.smmGroupRow(all, same, NOV26, NOV25) }; };
const close = (a, b, eps = 0.01) => Math.abs(a - b) < eps;
const tick = () => new Promise(r => setTimeout(r, 0));

(async () => {
  FB.smmInit();
  check('defaults: Month A Nov 2026, Month B Nov 2025', SMM.a === NOV26 && SMM.b === NOV25);

  // 1. the filters: two rows; the store types from the manifest; the sources each on their own
  setF({});
  const bar = FB.smmBar('sssg');
  check('the filters are on two rows', (bar.match(/class="smm-row"/g) || []).length === 2);
  check('store type shows COCO and FOFO (from the manifest types)', bar.includes('>COCO<') && bar.includes('>FOFO<'));
  check('source lists Swiggy, Zomato and Ownly as well as offline and online', ['Swiggy', 'Zomato', 'Ownly'].every(n => bar.includes('>' + n + '<')) && bar.includes('Offline (In Store)'));
  check('the source options are offline, online, and one per source', JSON.stringify(FB.smmSourceOpts().map(x => x[0])) === JSON.stringify(['offline', 'online', 'src:1', 'src:2', 'src:3']));

  // 2. SSSG under the filters (as before: the same stores; Sarjapura 3 only in the overall view)
  const all0 = sssg({});
  check('overall: same stores Alpha, Beta, Gamma and Sarjapura 3; SSSG +5.1%', JSON.stringify(all0.same) === JSON.stringify(['Alpha', 'Beta', 'Gamma', 'Sarjapura 3']) && close(all0.r.growth, 5.128, 0.01));
  const coco = sssg({ type: '0' });
  check('COCO: Alpha and Gamma, +13.3%; Sarjapura 3 left out', JSON.stringify(coco.same) === JSON.stringify(['Alpha', 'Gamma']) && close(coco.r.growth, 13.333, 0.01));
  const swiggy = sssg({ channel: 'src:1' });
  check('source Swiggy: Beta only, −10.0%', JSON.stringify(swiggy.same) === JSON.stringify(['Beta']) && close(swiggy.r.growth, -10, 0.01));
  const ownly = sssg({ channel: 'src:3' });
  check('source Ownly: Sarjapura 3 alone (overall view counts it), +50.0%', JSON.stringify(ownly.same) === JSON.stringify(['Sarjapura 3']) && close(ownly.r.growth, 50, 0.01));

  // 3. the SSSG tab: session-wise after source, the chart metric, the store-wise table after the chart
  setF({}); SMM.metric = 'net';
  const sv = FB.smmSSSGView();
  const iSrc = sv.indexOf('By source'), iSess = sv.indexOf('Session-wise performance'), iAm = sv.indexOf('By area manager');
  check('the session-wise table comes after source and before the area managers', iSrc > -1 && iSess > iSrc && iAm > iSess);
  check('the session names are trimmed (Dinner)', sv.includes('<td>Dinner</td>') && sv.includes('<td>Lunch</td>'));
  const iChart = sv.indexOf('Live stores:'), iStoreWise = sv.indexOf('Store-wise performance');
  check('the store-wise table comes after the chart', iChart > iAm && iStoreWise > iChart);
  check('the store-wise table lists Alpha at +10.0%', sv.includes('>Alpha<') && sv.includes('+10.0%'));
  SMM.metric = 'orders';
  const svO = FB.smmSSSGView();
  check('chart metric orders: the base is 50 orders a year ago and 40 now, −20.0%', svO.includes('Live stores: Orders and growth') && svO.includes('−20.0%'));
  SMM.metric = 'dis';
  const svD = FB.smmSSSGView();
  check('chart metric Dis %: 10.0%, and the growth in points (+0.0 pts)', svD.includes('Live stores: Dis %') && svD.includes('10.0%') && svD.includes('+0.0 pts'));
  SMM.metric = 'off';
  const svF = FB.smmSSSGView();
  check('chart metric offline sales: ₹1.1 L now, against ₹1.8 L a year ago, −38.9%', svF.includes('Live stores: Offline sales and growth') && svF.includes('−38.9%'));
  SMM.metric = 'net';

  // 4. the Monthly Presentation: the rating (Swiggy and Zomato together), and the food cost
  setF({});
  const rate = FB.smmRate(SMM.f, monStartK(NOV26), monEndK(NOV26));
  check('rating: Swiggy and Zomato together, rated orders 20 (Google left out)', rate.rated === 20, `${rate.rated}`);
  check('rating: average 3.50, BT 35%, Awesome 25%', close(rate.avg, 3.5, 1e-9) && close(rate.bt, 35, 1e-9) && close(rate.awe, 25, 1e-9), JSON.stringify(rate));
  const rateB = FB.smmRate(Object.assign({}, SMM.f, { brand: '1' }), monStartK(NOV26), monEndK(NOV26));
  check('rating under the brand filter Madno: Beta only, average 3.00', rateB.rated === 10 && close(rateB.avg, 3.0, 1e-9));
  const mpNoFc = FB.smmMPView();
  check('the Monthly Presentation shows the rating table', mpNoFc.includes('Rated orders') && mpNoFc.includes('Average rating') && mpNoFc.includes('BT (1 and 2 stars) %') && mpNoFc.includes('Awesome (5 stars) %'));
  check('food cost waits for its file while it loads (no crash)', mpNoFc.includes('Food cost is not in this site yet') || mpNoFc.includes('Loading the food cost data'));
  FB.smmFcLoad();
  await tick();
  check('the food cost file is read', FB.SMM_FC.loaded && FB.SMM_FC.data && !FB.SMM_FC.error);
  const fcAll = FB.smmFcMonth(SMM.f, NOV26);
  check('food cost November: ₹3.50 L of sales in 3 stores, actual 35.7%, 2 stores above base', fcAll.stores === 3 && fcAll.sales === 350000 && close(fcAll.actual, 35.714, 0.01) && fcAll.above === 2, JSON.stringify({ s: fcAll.sales, a: fcAll.actual, n: fcAll.above }));
  const fcTN = FB.smmFcMonth(Object.assign({}, SMM.f, { region: '1' }), NOV26);
  check('food cost under region TN: Gamma only', fcTN.stores === 1 && fcTN.sales === 60000);
  const mpFc = FB.smmMPView();
  ctx.FB_FCT = { summaryHtml: () => '<p>FCT-SUMMARY</p>' };
  check('the Monthly Presentation shows the food cost summary from the Food Cost tab', FB.smmMPView().includes('FCT-SUMMARY'));
  check('without the Food Cost tab, the presentation says food cost is not in the site yet', (delete ctx.FB_FCT, FB.smmMPView().includes('Food cost is not in this site yet')));

  // 4b. the last 12 months: SSSG% and YoY% (same stores with sales in both months; YoY on the whole month)
  setF({});
  const allT = FB.smmAll(SMM.f);
  const tr22 = FB.smmTrend12(allT, NOV26);
  check('trend: November 2026 has SSSG +5.1% (same stores) and YoY −12.8%', tr22.includes('+5.1%') && tr22.includes('−12.8%'));
  check('trend: the 12 months run from Dec 2025 to Nov 2026', tr22.includes('Dec 2025') && tr22.includes('Nov 2026'));
  const l12 = FB.smmLast12Mp(allT, NOV26, () => 0);
  check('the presentation’s last 12 months has the SSSG% column, with +5.1% for November', l12.includes('SSSG %') && l12.includes('+5.1%'));
  // 4c. the rating feedback: the top category, the top positive products, the bottom complaints
  FB.smmRitLoad();
  await tick();
  const items = FB.smmRatingItemsSection();
  check('feedback: the top category is Cold Coffee (40 rated orders)', items.includes('Cold Coffee') && items.indexOf('Cold Coffee') < items.indexOf('Shakes'));
  check('feedback: Belgian Shake is the top positive product (91.7% positive), with what customers said', items.includes('Belgian Shake') && items.includes('91.7%') && items.includes('Loved it'));
  check('feedback: the bottom complaint is Quantity Issue (9 orders), before Wrong Item', items.indexOf('Quantity Issue') > -1 && items.indexOf('Quantity Issue') < items.indexOf('Wrong Item'));

  // 5. the tabs and the wrapper
  check('the tabs come after Spike days', JSON.stringify(ctx.SUBS.sales.map(x => x[0])) === JSON.stringify(['daily', 'spike', 'sssg', 'monthlypres', 'monthly']));
  check('the other tabs still come from the page', run("salesPeriodView('daily')") === 'BASE:daily');
  check('the SSSG tab is built here', run("salesPeriodView('sssg')").includes('SSSG%: Nov 2026 against Nov 2025'));

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
