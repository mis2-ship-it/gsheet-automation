// The TGT vs ACHD tab: the month's totals against hand-worked figures, the store type, the four views, and the
// area manager's stores opened by a click. Run from the repo root: node tests/test_target_tab.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const handlers = {};
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise,
  SUBS: { sales: [['daily', 'Daily']] }, render: () => {}, setPeriodBar: () => {}, salesPeriodView: () => 'BASE',
  document: { addEventListener: (t, f) => { (handlers[t] = handlers[t] || []).push(f); } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'target.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_TARGET;
const row = (month, store, type, region, am, t, a, ot, oa, nt, na, brands) => ({
  Month: month, Store: store, 'Store Type': type, Region: region, AM: am, Target: t, Achieved: a,
  'Off Target': ot, 'Off Achieved': oa, 'On Target': nt, 'On Achieved': na,
  'Frozen Bottle Target': brands[0], 'Frozen Bottle Achieved': brands[1], 'Madno Target': brands[2], 'Madno Achieved': brands[3],
  'Lubov Target': 0, 'Lubov Achieved': 0, 'Boba Bar Target': brands[4], 'Boba Bar Achieved': brands[5] });
const objs = [
  row('2026-10', 'Yelahanka', 'COCO', 'KA', 'Reazul', 300000, 232130, 0, 0, 300000, 232130, [0, 171166, 0, 59671, 0, 0]),
  row('2026-10', 'Vellore', 'FOFO', 'TN', 'Akash', 642000, 566204, 225000, 264742, 417000, 391991, [546000, 566206, 67000, 70173, 29000, 20353]),
  row('2026-10', 'Nagavara', 'COCO', 'KA', 'Reazul', 807000, 629877, 226000, 203321, 581000, 598423, [629000, 599877, 159000, 184005, 18000, 17862]),
  row('2026-09', 'Yelahanka', 'COCO', 'KA', 'Reazul', 200000, 100000, 0, 0, 200000, 100000, [0, 0, 0, 0, 0, 0]),
];
run('FB_TARGET.TG.rows = ' + JSON.stringify(FB.tgRowsFrom(objs)) + '; FB_TARGET.TG.month = "2026-10"');
const T = FB.TG.rows;
const oct = { month: '2026-10', type: 'all' };
const m = FB.tgModel(T, oct);
check('October target is 1,749,000 (300,000 + 642,000 + 807,000)', m.total.t === 1749000, String(m.total.t));
check('October achieved is 1,428,211', m.total.a === 1428211, String(m.total.a));
check('October Ach % is achieved over target', Math.abs(m.total.a / m.total.t * 100 - 81.6) < 0.1);
const sep = FB.tgModel(T, { month: '2026-09', type: 'all' });
check('September target and achieved are the September rows only', sep.total.t === 200000 && sep.total.a === 100000);
const fofo = FB.tgModel(T, { month: '2026-10', type: 'FOFO' });
check('the store type filter keeps only FOFO (Vellore)', fofo.total.t === 642000 && fofo.cur.length === 1);
const fb = m.total.b['Frozen Bottle'];
check('brand view: Frozen Bottle target 1,175,000, achieved 1,337,249', fb.t === 1175000 && fb.a === 1337249, JSON.stringify(fb));
const ka = m.byRegion.find(g => g.name === 'KA');
check('region view: KA target 1,107,000; Offline % is (0 + 203,321) over (0 + 226,000)', ka.x.t === 1107000 && Math.abs(ka.x.oa / ka.x.ot * 100 - 89.96) < 0.01,
      ka && ka.x.t + ' ' + (ka.x.oa / ka.x.ot * 100).toFixed(2));
check('channel view: offline target 451,000 and online target 1,298,000', m.total.ot === 451000 && m.total.nt === 1298000);
const reazul = m.byAm.find(g => g.name === 'Reazul');
check('area manager view: Reazul target 1,107,000 (Yelahanka and Nagavara)', reazul && reazul.x.t === 1107000);
// the views in the page
run("FB_TARGET.TG.view = 'am'; FB_TARGET.TG.open = new Set()");
let html = run('FB_TARGET.tgRender({})');
check('area managers are shown; their stores are hidden until opened', html.includes('data-tg-am="Reazul"') && !html.includes('<td>Nagavara</td>'));
(handlers.click || []).forEach(f => f({ target: { closest: s => (s === '[data-tg-am]' ? { dataset: { tgAm: 'Reazul' } } : null) } }));
html = run('FB_TARGET.tgRender({})');
check('a click opens the area manager to its stores (Yelahanka, Nagavara), not Vellore', html.includes('<td>Yelahanka</td>') && html.includes('<td>Nagavara</td>') && !html.includes('<td>Vellore</td>'));
(handlers.click || []).forEach(f => f({ target: { closest: s => (s === '[data-tg-view]' ? { dataset: { tgView: 'channel' } } : null) } }));
check('a click on a view changes the view', run('FB_TARGET.TG.view') === 'channel' && run('FB_TARGET.tgRender({})').includes('Offline (In Store)'));
run("FB_TARGET.TG.view = 'brand'");
html = run('FB_TARGET.tgRender({})');
check('the month and the totals are on the page', html.includes('Month 2026-10') && html.includes('17,49,000') && html.includes('data-tg="month"'));
// the monthly chart: 12 months to the chosen month, and the brand series
const series = run("FB_TARGET.tgMonthly(FB_TARGET.TG.rows, 'total', '2026-10', 'all')");
check('the monthly chart has 12 months ending in the chosen month', series.length === 12 && series[11].month === '2026-10');
check('October total target 1,749,000, and September 200,000 the month before', series[11].t === 1749000 && series[10].t === 200000);
const fbSeries = run("FB_TARGET.tgMonthly(FB_TARGET.TG.rows, 'fb', '2026-10', 'all')");
check('the Frozen Bottle series is its brand target and achieved for October', fbSeries[11].t === 1175000 && fbSeries[11].a === 1337249);
run("FB_TARGET.TG.view = 'region'");
html = run('FB_TARGET.tgRender({})');
check('the region view shows brand achieved (KA Frozen Bottle achieved 7,71,043)', html.includes('7,71,043') && html.includes('Frozen Bottle Achieved'));
check('the monthly performance section and its selector are on the page', html.includes('Monthly performance') && html.includes('data-tg="series"'));
const withAm = FB.tgMonthly(FB.TG.rows, 'total', '2026-10', 'all', { am: 'Akash' });
check("the AM filter gives Akash's October target (Vellore: 642,000)", withAm[11].t === 642000);
const withStore = FB.tgMonthly(FB.TG.rows, 'total', '2026-10', 'all', { store: 'Nagavara' });
check("the store filter gives Nagavara's October target (807,000)", withStore[11].t === 807000);
run("FB_TARGET.TG.view = 'brand'");
html = run('FB_TARGET.tgRender({})');
check('the monthly table is in lakhs: October target 17.49 and achieved 14.28', html.includes('17.49') && html.includes('14.28'));
check('the monthly table has Offline, Online and brand columns', html.includes('Offline achieved') && html.includes('Online achieved') && html.includes('Frozen Bottle target') && html.includes('Boba Bar achieved'));
check('the Ach % row sits under the months, in the chart', html.includes('class="ach-row"') && html.includes('Ach %'));
check('Achieved % is shown at the bottom (81.7% for October)', html.includes('81.7%'));
check('the AM and store filters are on the monthly table', html.includes('data-tg="am"') && html.includes('data-tg="store"'));
run("FB_TARGET.TG.am = 'Akash'; FB_TARGET.TG.store = 'Nagavara'");
html = run('FB_TARGET.tgRender({})');
check('AM Akash: the store list has only Akash\'s stores (Vellore), and Nagavara is cleared', html.includes('<option value="Vellore"') && !html.includes('<option value="Nagavara"') && run('FB_TARGET.TG.store') === 'all');
run("FB_TARGET.TG.am = 'all'");
run("FB_TARGET.TG.rows = null; FB_TARGET.TG.error = 'The TGT vs ACHD file could not be read (404).'");
check('a missing file says so', run('FB_TARGET.tgRender({})').includes('could not be read (404)'));
check('the tab is in the Sales tabs', run("SUBS.sales.some(x => x[0] === 'target')"));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
