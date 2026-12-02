// SSSG% and the Monthly Presentation: the same stores, the filters, the tables, the chart, the drill-down, the tabs.
// Five synthetic stores, with values set by hand. Run from the repo root: node tests/test_sssg_monthly.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const key = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const monStartK = mi => Math.round((Date.UTC(2025 + Math.floor(mi / 12), mi % 12, 1) - BASE) / DAY);
const monEndK = mi => Math.round((Date.UTC(2025 + Math.floor(mi / 12), mi % 12 + 1, 0) - BASE) / DAY);
const NOV26 = 22, OCT26 = 21, NOV25 = 10;

// Stores: index, name, AM, and the net sales of each month (rupees). Months 0..22 are Jan 2025 to Nov 2026.
const STORES = [
  { i: 0, name: 'Alpha', a: 0, brand: 0, region: 0, type: 0, source: 0, def: 100000, set: { [NOV26]: 110000 } },
  { i: 1, name: 'Beta', a: 0, brand: 1, region: 0, type: 1, source: 1, def: 200000, set: { [NOV26]: 180000 } },
  { i: 2, name: 'Gamma', a: 1, brand: 0, region: 1, type: 0, source: 1, def: 50000, set: { [NOV26]: 60000 } },
  { i: 3, name: 'Delta', a: 1, brand: 1, region: 1, type: 1, source: 0, def: 80000, set: { [NOV26]: 0 } },
  { i: 4, name: 'Sarjapura 3', a: 1, brand: 0, region: 1, type: 1, source: 1, def: 40000, set: { [NOV26]: 60000 } }
];
const M = {
  stores: STORES.map(s => ({ i: s.i, name: s.name, a: s.a })),
  ams: ['Reazul', 'Akash'], brands: ['Frozen Bottle', 'Madno'], regions: ['KA', 'TN'],
  sources: ['In Store', 'Swiggy'], storeTypes: ['COCO', 'FOFO'], sessions: ['Lunch', 'Dinner '],
  last_day: key(2026, 11, 30), has_live: false
};
const STORE_ROWS = new Map();
for (const s of STORES) {
  const rows = [];
  for (let mi = 0; mi <= NOV26; mi++) {
    const net = mi in s.set ? s.set[mi] : s.def;
    if (!net) continue;
    rows.push([monStartK(mi) + 4, s.i, s.brand, s.type, s.region, s.source, mi % 2 === 0 ? 0 : 1, net * 100, net, 0, 10]);
  }
  STORE_ROWS.set(s.i, rows);
}
const SUBS = { sales: [['daily', 'Daily'], ['spike', 'Spike days'], ['monthly', 'Monthly']] };
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Float64Array, Int16Array,
  M, STORE_ROWS, SUBS, PERIOD: { key: NOV26 }, render: () => {},
  toDate: k => new Date(BASE + k * DAY), monEnd: monEndK, monStart: monStartK,
  salesPeriodView: kind => `BASE:${kind}`,
  document: { addEventListener: (t, f) => { (ctx.handlers[t] = ctx.handlers[t] || []).push(f); }, getElementById: () => null },
  handlers: {}, FB_INS: { INS: { loaded: true }, insLoad() { ctx.loadCalls = (ctx.loadCalls || 0) + 1; } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'sssg-monthly.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_SMM;
const SMM = FB.SMM;
const names = list => list.map(i => STORES[i].name).sort();
const setF = (o) => { SMM.f = Object.assign({ brand: 'all', region: 'all', type: 'all', am: 'all', channel: 'all', store: 'all' }, o); };
const sssg = (o) => { setF(o); const all = FB.smmAll(SMM.f); const { same, liveY } = FB.smmSame(all, NOV26, NOV25); const r = FB.smmGroupRow(all, same, NOV26, NOV25); return { same: names(same), liveY: liveY.length, r }; };
const close = (a, b, eps = 0.01) => Math.abs(a - b) < eps;

// 1. defaults: month A is the last complete month (Nov 2026), month B the same month last year
FB.smmInit();
check('defaults: month A Nov 2026, month B Nov 2025, chart Dec 2025 to Nov 2026', SMM.a === NOV26 && SMM.b === NOV25 && SMM.from === 11 && SMM.to === NOV26, `${SMM.a} ${SMM.b} ${SMM.from} ${SMM.to}`);

// 2. the same stores and SSSG under the filters
const all0 = sssg({});
check('overall: the same stores are Alpha, Beta, Gamma and Sarjapura 3 (Delta closed in Nov 2026)', JSON.stringify(all0.same) === JSON.stringify(['Alpha', 'Beta', 'Gamma', 'Sarjapura 3']), JSON.stringify(all0.same));
check('overall: base (live in Nov 2025) is 5 stores', all0.liveY === 5, `${all0.liveY}`);
check('overall: SSSG is +5.1% (410,000 against 390,000)', close(all0.r.growth, 5.128, 0.01) && all0.r.y === 390000 && all0.r.x === 410000, `${all0.r.growth}`);
const coco = sssg({ type: '0' });
check('COCO: Sarjapura 3 is left out; the same stores are Alpha and Gamma, SSSG +13.3%', JSON.stringify(coco.same) === JSON.stringify(['Alpha', 'Gamma']) && close(coco.r.growth, 13.333, 0.01), `${coco.r.growth}`);
check('COCO: the base is Alpha and Gamma only', coco.liveY === 2, `${coco.liveY}`);
const fofo = sssg({ type: '1' });
check('FOFO: Sarjapura 3 is left out; the same stores are Beta only, SSSG −10.0%', JSON.stringify(fofo.same) === JSON.stringify(['Beta']) && close(fofo.r.growth, -10, 0.01), `${fofo.r.growth}`);
const tn = sssg({ region: '1' });
check('region TN: the same stores are Gamma and Sarjapura 3, SSSG +33.3%', JSON.stringify(tn.same) === JSON.stringify(['Gamma', 'Sarjapura 3']) && close(tn.r.growth, 33.333, 0.01), `${tn.r.growth}`);
const am0 = sssg({ am: '0' });
check('AM Reazul: the same stores are Alpha and Beta, SSSG −3.3%', JSON.stringify(am0.same) === JSON.stringify(['Alpha', 'Beta']) && close(am0.r.growth, -3.333, 0.01), `${am0.r.growth}`);
const off = sssg({ channel: 'offline' });
check('offline: the same stores are Alpha only (Delta is closed in Nov 2026), SSSG +10.0%', JSON.stringify(off.same) === JSON.stringify(['Alpha']) && close(off.r.growth, 10, 0.01), `${off.r.growth}`);

// 3. the count column: the stores with sales in Nov 2025 in each brand
setF({});
const bg = FB.smmPass(SMM.f, r => r[2]);
check('count column: Frozen Bottle has 3 stores with sales in Nov 2025', FB.smmGroupRow(bg.get(0), all0.same, NOV26, NOV25).count === 3);
check('count column: Madno has 2 stores with sales in Nov 2025', FB.smmGroupRow(bg.get(1), all0.same, NOV26, NOV25).count === 2);

// 4. the monthly presentation: current month against the previous month, and against last year
setF({});
const mp = FB.smmMPView();
check('monthly presentation: Nov 2026 is ₹4.10 L, against ₹4.70 L in Oct 2026 (−12.8%)', mp.includes('₹4.10 L') && mp.includes('₹4.70 L') && mp.includes('−12.8%'));
check('monthly presentation: SSSG against last year is +5.1%', mp.includes('+5.1%'));
check('monthly presentation: the sections are all there, with rating and food cost waiting for data', ['Monthly sales performance', 'Last 12 months', 'YoY%', 'Offline and online performance', 'Session performance', 'Rating', 'Food cost'].every(t => mp.includes(t)));
check('monthly presentation: the session names are trimmed (Dinner)', mp.includes('<td>Dinner</td>') && FB.smmSess(1) === 'Dinner');

// 5. the SSSG tab: the summary, the tables, the chart
setF({});
const sv = FB.smmSSSGView();
check('SSSG tab: the title names both months', sv.includes('SSSG%: Nov 2026 against Nov 2025'));
check('SSSG tab: the brand, region, source and AM tables are there', ['By brand', 'By region', 'By source', 'By area manager'].every(t => sv.includes(t)));
check('SSSG tab: the chart shows growth against last year for Nov 2026 (−12.8%)', sv.includes('−12.8%') && sv.includes('Live stores: monthly sales'));
check('SSSG tab: the source table has Offline (In Store) and Online (other sources)', sv.includes('Offline (In Store)') && sv.includes('Online (other sources)'));

// 6. drill-down: an AM opens to its stores; a store opens to its brand and source figures
ctx.handlers.click.forEach(f => f({ target: { closest: s => (s === '[data-smm-am]' ? { getAttribute: () => '0' } : null) } }));
const sv2 = FB.smmSSSGView();
check('AM Reazul opens to Alpha and Beta', SMM.amOpen.has(0) && sv2.includes('Alpha') && sv2.includes('Beta'));
ctx.handlers.click.forEach(f => f({ target: { closest: s => (s === '[data-smm-store]' ? { getAttribute: () => '1' } : null) } }));
const sv3 = FB.smmSSSGView();
check('store Beta opens to its brand and source figures (Madno, Online, ₹1,80,000 in Nov 2026)', SMM.storeOpen.has(1) && sv3.includes('Madno') && sv3.includes('₹1,80,000'));
ctx.handlers.click.forEach(f => f({ target: { closest: s => (s === '[data-smm-store]' ? { getAttribute: () => '1' } : null) } }));
check('a second click closes the store', !SMM.storeOpen.has(1));
ctx.handlers.click.forEach(f => f({ target: { closest: s => (s === '[data-smm-am]' ? { getAttribute: () => '0' } : null) } }));
check('a second click closes the manager', !SMM.amOpen.has(0));

// 7. the filter controls: a change of the store type changes the SSSG
ctx.handlers.change.forEach(f => f({ target: { dataset: { smm: 'type' }, value: '0' } }));
check('a change of the store type to COCO sets it', SMM.f.type === '0');
ctx.handlers.change.forEach(f => f({ target: { dataset: { smm: 'type' }, value: 'all' } }));
ctx.handlers.change.forEach(f => f({ target: { dataset: { smm: 'b' }, value: '21' } }));
check('a change of month B sets it', SMM.b === 21);
ctx.handlers.change.forEach(f => f({ target: { dataset: { smm: 'b' }, value: String(NOV25) } }));

// 8. the chart: the live base for each month, against the same month last year
const points = [];
for (let m = SMM.from; m <= SMM.to; m++) points.push(m);
check('the chart has the 12 months from Dec 2025 to Nov 2026', points.length === 12);

// 9. tabs and the wrapper
check('the tabs come after Spike days: SSSG% then Monthly Presentation', JSON.stringify(SUBS.sales.map(x => x[0])) === JSON.stringify(['daily', 'spike', 'sssg', 'monthlypres', 'monthly']), JSON.stringify(SUBS.sales.map(x => x[0])));
check('other tabs still come from the page', ctx.salesPeriodView('daily') === 'BASE:daily');
check('the SSSG tab is built here', run("salesPeriodView('sssg')").includes('SSSG%: Nov 2026'));
ctx.FB_INS = { INS: { loaded: false }, insLoad() { ctx.loadCalls = (ctx.loadCalls || 0) + 1; } };
ctx.window.FB_INS = ctx.FB_INS;
const loading = run("salesPeriodView('monthlypres')");
check('while the store data loads, the tab says so and asks for it', loading.includes('Loading the store data') && ctx.loadCalls >= 1);
ctx.window.FB_INS = { INS: { loaded: true }, insLoad() {} };

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
