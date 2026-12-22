// Daily and Weekly charts and RCA notes for Brand, Region, Source and Area manager. Hand-worked figures:
// today 1,300 Frozen Bottle and 500 Madno (LW 1,600 and 450), so the net is down 250 against LW.
// Run from the repo root: node tests/test_dimension_charts.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 160) + ']' : '')); };
const DAYMS = 864e5, BASE = Date.UTC(2025, 0, 1);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAYMS);
const D = dayOf(2026, 12, 10), W = D - 3;
// row: [day, store, brand, type, region, source, session, net, gross, disc, orders]
const rows = [];
const row = (day, store, brand, region, source, net) => rows.push([day, store, brand, 0, region, source, 0, net, net, 0, 1]);
row(D, 1, 1, 1, 1, 1000); row(D, 1, 1, 1, 2, 300); row(D, 2, 2, 2, 1, 500);
row(D - 7, 1, 1, 1, 1, 1400); row(D - 7, 1, 1, 1, 2, 200); row(D - 7, 2, 2, 2, 1, 450);
const names = { 2: { 1: 'Frozen Bottle', 2: 'Madno' }, 4: { 1: 'KA', 2: 'MH' }, 5: { 1: 'Swiggy', 2: 'Zomato' } };
// The page's store list (M.stores, with each store's area manager in "a") and each store's rows (STORE_ROWS).
const M = { stores: [{ i: 1, name: 'Koramangala', a: 'Reazul', region: 'KA' }, { i: 2, name: 'Virar', a: 'Jitendra', region: 'MH' }] };
const STORE_ROWS = new Map([[1, rows.filter(r => r[1] === 1)], [2, rows.filter(r => r[1] === 2)]]);
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, Symbol,
  PERIOD: { key: D },
  sumWins: (kind, key) => kind === 'daily'
    ? { c: 'Today', p: 'LW', cur: [key, key], prev: [key - 7, key - 7] }
    : { c: 'This Week', p: 'LW', cur: [key, key + 6], prev: [key - 7, key - 1] },
  baseSales: () => rows, salesPass: () => true,
  aggByDim: (rs, from, to, pos, pass) => {
    const m = new Map();
    for (const r of rs) { if (r[0] < from || r[0] > to || !pass(r)) continue; const a = m.get(r[pos]) || { net: 0 }; a.net += r[7]; m.set(r[pos], a); }
    return m;
  },
  nameOf: (pos, k) => (names[pos] || {})[k] || '?',
  M, STORE_ROWS,
  rel: (c, p) => (p ? (c / p - 1) * 100 : null),
  dlt: (g, unit, br) => g === null ? '—' : `${br ? '(' : ''}${g < 0 ? '▼' : '▲'} ${Math.abs(g).toFixed(1)}${unit}${br ? ')' : ''}`,
  inr: x => '₹' + Math.round(x).toLocaleString('en-IN'),
  summaryTable: (kind, key, pos) => `<table>BASE ${kind} ${pos}</table>`,
  salesPeriodView: kind => `VIEW:${kind}`
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'dimension-charts.js'), 'utf8'), ctx);

const brand = ctx.summaryTable('daily', D, 2);
check('Brand: the chart and RCA are added under the table', brand.startsWith('<table>BASE daily 2</table>') && brand.includes('<h2>Brand: net today, against LW</h2>'));
check('Brand chart: data labels for Frozen Bottle (₹1,300) and Madno (₹500)', brand.includes('₹1,300') && brand.includes('₹500') && brand.includes('>Frozen Bottle<'));
check('Brand RCA: net −₹250 vs LW', brand.includes('Net −₹250 vs LW'));
check('Brand RCA: main drop Frozen Bottle −₹300, 120% of the change', brand.includes('Main drop: Frozen Bottle −₹300 (120% of the net change)'));
check('Brand RCA: main gain Madno +₹50', brand.includes('Main gain: Madno +₹50'));
check('Brand RCA table lists every brand with its change', brand.includes('<td>Frozen Bottle</td><td>₹1,300</td><td>₹1,600</td><td>−₹300</td>') && brand.includes('<td>Madno</td><td>₹500</td><td>₹450</td><td>+₹50</td>'));

const region = ctx.summaryTable('daily', D, 4);
check('Region: bar chart and RCA', region.includes('<h2>Region: net today, against LW</h2>') && region.includes('₹1,300') && region.includes('Main drop: KA −₹300 (120% of the net change)'));

const source = ctx.summaryTable('daily', D, 5);
check('Source: pie chart with the shares 83.3% (Swiggy) and 16.7% (Zomato)', source.includes('83.3%') && source.includes('16.7%') && source.includes('<path'));
check('Source RCA: main drop Swiggy −₹350 (140%), main gain Zomato +₹100', source.includes('Main drop: Swiggy −₹350 (140% of the net change)') && source.includes('Main gain: Zomato +₹100'));

const weekly = ctx.summaryTable('weekly', W, 2);
check('Weekly: the brand block says this week and carries the same RCA', weekly.includes('<h2>Brand: net this week, against LW</h2>') && weekly.includes('Main drop: Frozen Bottle −₹300'));

check('Monthly tables get no block', ctx.summaryTable('monthly', D, 2) === '<table>BASE monthly 2</table>');
check('Session (pos 6) gets no block', ctx.summaryTable('daily', D, 6) === '<table>BASE daily 6</table>');

const view = ctx.salesPeriodView('daily');
check('Daily view: the Area manager block is added at the end', view.startsWith('VIEW:daily') && view.includes('Area manager: net by day (last 7 days), against LW'));
check('Area manager RCA: main drop Reazul −₹300, main gain Jitendra +₹50', view.includes('Main drop: Reazul −₹300') && view.includes('Main gain: Jitendra +₹50'));
check('Area manager line chart: 2 managers × 7 days = 14 labelled points', (view.match(/class="dc-pt"/g) || []).length === 14);
check('Weekly view gets the Area manager block, Monthly does not', ctx.salesPeriodView('weekly').includes('Area manager: net by day (this week)') && ctx.salesPeriodView('monthly') === 'VIEW:monthly');
check('no chart is drawn from figures that are not there (no NaN)', !brand.includes('NaN') && !source.includes('NaN') && !view.includes('NaN'));
check('no global storeAm is needed (the page does not define one)', typeof ctx.storeAm === 'undefined');
const saved = ctx.STORE_ROWS;
ctx.STORE_ROWS = undefined;
const broken = ctx.salesPeriodView('daily');
ctx.STORE_ROWS = saved;
check('if a chart fails, the view still loads (the table part is kept)', broken === 'VIEW:daily', broken.slice(0, 80));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
