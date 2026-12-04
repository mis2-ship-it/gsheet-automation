// Product Level: categories first, the products under each category; totals against the raw rows; the pivot; the filters;
// growth; the view. Run from the repo root.
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const handlers = {};
const branches = [
  { n: 'Yelahanka', b: 'Frozen Bottle', r: 'KA', t: 'COCO', am: 1 }, { n: 'Vellore', b: 'Frozen Bottle', r: 'TN', t: 'FOFO', am: 2 },
  { n: 'Nagavara', b: 'Boba Bar', r: 'KA', t: 'COCO', am: 1 }];
const items = [['Belgian Shake', 'Shakes'], ['Mango Shake', 'Shakes'], ['Cookie', 'Bakery']];
const srcs = ['Swiggy', 'In Store'];
const iso = d => new Date(Date.UTC(2026, 10, 1) + d * 86400000).toISOString().slice(0, 10);
function makeRows(brs, days) {
  const out = [];
  for (let d = 0; d < days; d++) brs.forEach((br, bi) => items.forEach(([it, cat], ii) => srcs.forEach((src, si) => {
    const net = 100 + d * 3 + bi * 17 + ii * 11 + si * 5;
    out.push({ Date: iso(d), Branch: br.n, Brand: br.b, Region: br.r, 'Store Type': br.t, Source: src, Category: cat, Item: it,
                Orders: 2 + ((d + ii) % 3), Qty: 3 + (d % 4), Gross: net + 20, Discount: 20 + si, Net: net, _am: br.am });
  })));
  return out;
}
const many = [...branches];
for (let k = 1; k <= 14; k++) many.push({ n: 'S' + String(k).padStart(2, '0'), b: 'Frozen Bottle', r: 'KA', t: 'COCO', am: 1 });
const stores = many.map((br, i) => ({ i, name: br.n, a: br.am }));
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error,
  document: { addEventListener: (t, f) => { (handlers[t] = handlers[t] || []).push(f); }, getElementById: () => null },
  M: { stores, ams: { 1: 'Akash', 2: 'Reazul' }, brands: ['Frozen Bottle', 'Boba Bar'], regions: ['KA', 'TN'], storeTypes: ['COCO', 'FOFO'] },
  SUBS: { sales: [['daily', 'Daily'], ['product', 'Product Level']] },
  salesPeriodView: () => '', render: () => {}, setPeriodBar: () => {}, fetch: () => Promise.reject(new Error('no network in tests')), S: {}, PERIOD: { key: 0 }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'product.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_PRODUCT;
const objs = makeRows(branches, 20);
const rows = FB.plRowsFrom(objs);
const dayOf = s => FB.plDayOf(s);
const st = over => ({ brand: 'all', region: 'all', type: 'all', store: 'all', am: 'all', metric: 'net', pivot: 'brand',
                     from: dayOf('2026-11-14'), to: dayOf('2026-11-20'), ...over });
const inWin = (o, a, b) => o.Date >= a && o.Date <= b;
const sumOf = (list, f) => list.reduce((t, o) => t + o[f], 0);
const W = objs.filter(o => inWin(o, '2026-11-14', '2026-11-20'));
const shakesRaw = W.filter(o => o.Category === 'Shakes');
const belgianRaw = W.filter(o => o.Item === 'Belgian Shake');

const m = FB.plModel(rows, st({}));
check('the total net is the raw sum of the window', m.total.net === sumOf(W, 'Net'));
check('the categories come first: Bakery and Shakes', m.categories.map(c => c.name).sort().join(',') === 'Bakery,Shakes');
const shakes = m.categories.find(c => c.name === 'Shakes');
check('Shakes net is the raw sum of its rows', shakes && shakes.x.net === sumOf(shakesRaw, 'Net'));
check('the products under each category add up to it', m.categories.every(c => c.items.reduce((t, it) => t + it.x.net, 0) === c.x.net));
check('the brand columns add up to each category', m.categories.every(c => [...c.cols.values()].reduce((t, x) => t + x.net, 0) === c.x.net));
check('the column totals add up to the total', [...m.colTotals.values()].reduce((t, x) => t + x.net, 0) === m.total.net);
const belgian = shakes.items.find(it => it.name === 'Belgian Shake');
check('Belgian Shake under Shakes: net is the raw sum', belgian && belgian.x.net === sumOf(belgianRaw, 'Net'));
const mb = FB.plModel(rows, st({ brand: 'Boba Bar' }));
check('the brand filter keeps only that brand', mb.total.net === sumOf(W.filter(o => o.Brand === 'Boba Bar'), 'Net'));
const ma = FB.plModel(rows, st({ am: 'Akash' }));
check('the area manager filter keeps only Akash\'s store (Yelahanka and Nagavara)', ma.total.net === sumOf(W.filter(o => o.Branch !== 'Vellore'), 'Net'));
check('the previous period is the 7 days before the window', m.prev.net === sumOf(objs.filter(o => inWin(o, '2026-11-07', '2026-11-13')), 'Net'));
check('the category has its previous period too', shakes.prev.net === sumOf(objs.filter(o => o.Category === 'Shakes' && inWin(o, '2026-11-07', '2026-11-13')), 'Net'));
check('growth text: +10.0% from 110 to 100, and points for Dis %', FB.plGrowthText('net', 110, 100) === '+10.0%' && FB.plGrowthText('dispct', 12, 10) === '+2.00 pts');
const bd = belgianRaw.reduce((t, o) => ({ g: t.g + o.Gross, d: t.d + o.Discount, n: t.n + o.Net, o: t.o + o.Orders }), { g: 0, d: 0, n: 0, o: 0 });
check('Dis % is discount over gross', Math.abs(FB.plValue(belgian.x, 'dispct') - (bd.d / bd.g) * 100) < 1e-9);
check('AOV is net over orders', Math.abs(FB.plValue(belgian.x, 'aov') - bd.n / bd.o) < 1e-9);
check('the discount measure is the discount total', FB.plValue(belgian.x, 'discount') === bd.d);
const day = dayOf('2026-11-18');
const one = FB.plModel(rows, st({ from: day, to: day }));
check('a one-day window gives that day', one.total.net === sumOf(objs.filter(o => o.Date === '2026-11-18'), 'Net'));
const mm = FB.plModel(FB.plRowsFrom(makeRows(many, 20)), st({ pivot: 'branch' }));
check('the store columns show the top 12 and Others', mm.columns.length === 13 && mm.columns[12] === 'Others');
check('the store columns still add up to the total', [...mm.colTotals.values()].reduce((t, x) => t + x.net, 0) === mm.total.net);

run('FB_PRODUCT.PL.rows = ' + JSON.stringify(rows));
run("FB_PRODUCT.PL.from = FB_PRODUCT.plDayOf('2026-11-14'); FB_PRODUCT.PL.to = FB_PRODUCT.plDayOf('2026-11-20'); FB_PRODUCT.PL.open = new Set()");
let html = run('FB_PRODUCT.plRender(FB_PRODUCT.PL)');
check('the view has the filters and the measure', html.includes('data-pl="brand"') && html.includes('data-pl="am"') && html.includes('data-pl="metric"') && html.includes('data-pl="pivot"'));
check('the categories are shown first, the products hidden', html.includes('data-pl-open="Shakes"') && !html.includes('Belgian Shake'));
run("FB_PRODUCT.PL.open = new Set(['Shakes'])");
html = run('FB_PRODUCT.plRender(FB_PRODUCT.PL)');
check('a category opens to its products', html.includes('Belgian Shake') && html.includes('Mango Shake') && html.includes('ins-st'));
(handlers.click || []).forEach(f => f({ target: { closest: s => (s === '[data-pl-open]' ? { dataset: { plOpen: 'Bakery' } } : null) } }));
check('a click opens the category (state)', run('FB_PRODUCT.PL.open.has("Bakery")'));
(handlers.change || []).forEach(f => f({ target: { dataset: { pl: 'metric' }, value: 'orders' } }));
check('a change of the measure sets it', run('FB_PRODUCT.PL.metric') === 'orders');
run("FB_PRODUCT.PL.from = FB_PRODUCT.plDayOf('2026-11-01'); FB_PRODUCT.PL.to = FB_PRODUCT.plDayOf('2026-11-03')");
html = run('FB_PRODUCT.plRender(FB_PRODUCT.PL)');
check('a period with no earlier data says so, and the data range is shown', html.includes('No sales in the previous period') && html.includes('Product data covers 2026-11-01 to 2026-11-20'));
check('the filters sit on one row', html.includes('display:flex') && html.includes('data-pl="brand"'));
run("FB_PRODUCT.PL.from = FB_PRODUCT.plDayOf('2026-11-14'); FB_PRODUCT.PL.to = FB_PRODUCT.plDayOf('2026-11-20'); FB_PRODUCT.PL.metric = 'net'");
// 10d. the comparisons: DoD (1 day back), LW (7 days), L2W (14 days), MoM (the previous month)
const mw = FB.plModel(rows, st({}));
const between = (a, b) => objs.filter(o => o.Date >= a && o.Date <= b);
check('DoD is the window one day back (13 to 19 Nov)', mw.totalWin.dod.net === sumOf(between('2026-11-13', '2026-11-19'), 'Net'));
check('LW is the window seven days back (7 to 13 Nov)', mw.totalWin.lw.net === sumOf(between('2026-11-07', '2026-11-13'), 'Net'));
check('L2W is the window fourteen days back (31 Oct to 6 Nov; the data starts 1 Nov)', mw.totalWin.l2w.net === sumOf(between('2026-11-01', '2026-11-06'), 'Net'));
check('MoM with no October data is zero, so it shows a dash', mw.totalWin.mom.net === 0);
const shk = mw.categories.find(c => c.name === 'Shakes');
check('a category has its own DoD', shk.win.dod.net === sumOf(objs.filter(o => o.Category === 'Shakes' && o.Date >= '2026-11-13' && o.Date <= '2026-11-19'), 'Net'));
const oneDay = FB.plModel(rows, st({ from: dayOf('2026-11-18'), to: dayOf('2026-11-18') }));
check('a single day: DoD is the day before (17 Nov)', oneDay.totalWin.dod.net === sumOf(between('2026-11-17', '2026-11-17'), 'Net'));
run("FB_PRODUCT.PL.from = FB_PRODUCT.plDayOf('2026-11-14'); FB_PRODUCT.PL.to = FB_PRODUCT.plDayOf('2026-11-20'); FB_PRODUCT.PL.open = new Set()");
html = run('FB_PRODUCT.plRender(FB_PRODUCT.PL)');
check('the table has the DoD, LW, L2W and MoM columns', html.includes('<th>DoD %</th>') && html.includes('<th>LW %</th>') && html.includes('<th>L2W %</th>') && html.includes('<th>MoM %</th>'));
// 10c. the source-wise table: under a product, and on click
const pan = FB.plSourcePanel(st({}), m, 'Shakes', 'Belgian Shake', 'all');
check('the source table lists the sources', pan.includes('Swiggy') && pan.includes('In Store') && pan.includes('by source'));
check('the Swiggy net for Belgian Shake is the raw sum', pan.includes(FB.plFmt('net', sumOf(belgianRaw.filter(o => o.Source === 'Swiggy'), 'Net'))));
run("FB_PRODUCT.PL.from = FB_PRODUCT.plDayOf('2026-11-14'); FB_PRODUCT.PL.to = FB_PRODUCT.plDayOf('2026-11-20'); FB_PRODUCT.PL.open = new Set(['Shakes']); FB_PRODUCT.PL.src = new Set()");
(handlers.click || []).forEach(f => f({ target: { closest: s => (s === '[data-pl-cat]' ? { dataset: { plCat: 'Shakes', plItem: 'Belgian Shake', plCol: 'all' } } : null) } }));
check('a click on a product opens its source table', run('FB_PRODUCT.PL.src.size') === 1 && run('FB_PRODUCT.plRender(FB_PRODUCT.PL)').includes('by source'));
(handlers.click || []).forEach(f => f({ target: { closest: s => (s === '[data-pl-cat]' ? { dataset: { plCat: 'Shakes', plItem: 'Belgian Shake', plCol: 'all' } } : null) } }));
check('a second click closes it', run('FB_PRODUCT.PL.src.size') === 0);
// Category sales contribution (before the rows are cleared for the missing-file check)
run("FB_PRODUCT.PL.from = FB_PRODUCT.plDayOf('2026-11-14'); FB_PRODUCT.PL.to = FB_PRODUCT.plDayOf('2026-11-20'); FB_PRODUCT.PL.open = new Set(['Shakes']); FB_PRODUCT.PL.src = new Set(); FB_PRODUCT.PL.metric = 'net'");
const shown = run('FB_PRODUCT.plRender(FB_PRODUCT.PL)');
check('the table has a Category sales contribution column', shown.includes('<th>Category sales contribution</th>'));
const expShakes = run("(function(){ const m = FB_PRODUCT.plModel(FB_PRODUCT.PL.rows, FB_PRODUCT.PL); const c = m.categories.find(x => x.name === 'Shakes'); return ((c.x.net / m.total.net) * 100).toFixed(1) + '%'; })()");
check('the Shakes row shows its share of net sales', shown.includes('<td>' + expShakes + '</td>'), expShakes);
check('the All categories row shows 100.0%', shown.includes('<td>100.0%</td>'));
const shares = run("(function(){ const m = FB_PRODUCT.plModel(FB_PRODUCT.PL.rows, FB_PRODUCT.PL); const c = m.categories.find(x => x.name === 'Shakes'); const it = c.items.find(x => x.name === 'Belgian Shake'); return { cat: ((c.x.net / m.total.net) * 100).toFixed(1) + '%', item: ((it.x.net / m.total.net) * 100).toFixed(1) + '%' }; })()");
check('a product shows its own share of sales', shown.includes('<td>' + shares.item + '</td>'), shares.item);
check('a product sits with its category and the category share underneath', shown.includes('Belgian Shake</button><div class="muted" style="font-size:12px">Shakes · ' + shares.cat + ' of sales</div>'), shares.cat);
run("FB_PRODUCT.PL.rows = null; FB_PRODUCT.PL.error = 'The product sales could not be read (404).'");
check('a missing file says so', run('FB_PRODUCT.plRender(FB_PRODUCT.PL)').includes('could not be read (404)'));
check('the Product Level tab is in the Sales tabs', run("SUBS.sales.some(x => x[0] === 'product')"));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
