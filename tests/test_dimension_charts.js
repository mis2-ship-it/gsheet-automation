// Daily and Weekly charts and RCA notes, with hand-worked figures in lakhs (store rows are paise, as on the page).
// Today: Frozen Bottle 13 L, Madno 5 L (LW 16 L and 4.5 L): net down 2.5 L. Run: node tests/test_dimension_charts.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 160) + ']' : '')); };
const DAYMS = 864e5, BASE = Date.UTC(2025, 0, 1);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAYMS);
const D = dayOf(2026, 12, 10), W = D - 3;
// row: [day, store, brand, type, region, source, session, net (paise), gross, disc, orders]; lakh is in lakhs of rupees
const rows = [];
const row = (day, store, brand, region, source, lakh) => rows.push([day, store, brand, 0, region, source, 0, Math.round(lakh * 1e7), Math.round(lakh * 1e7), 0, 1]);
row(D, 1, 1, 1, 1, 10); row(D, 1, 1, 1, 2, 3); row(D, 2, 2, 2, 1, 5);
row(D - 7, 1, 1, 1, 1, 14); row(D - 7, 1, 1, 1, 2, 2); row(D - 7, 2, 2, 2, 1, 4.5);
const names = { 2: { 1: 'Frozen Bottle', 2: 'Madno' }, 4: { 1: 'KA', 2: 'MH' }, 5: { 1: 'Swiggy', 2: 'Zomato' } };
const M = { stores: [{ i: 1, name: 'Koramangala', a: 0, region: 'KA' }, { i: 2, name: 'Virar', a: 1, region: 'MH' }], ams: ['Reazul', 'Jitendra'] };
const STORE_ROWS = new Map([[1, rows.filter(r => r[1] === 1)], [2, rows.filter(r => r[1] === 2)]]);
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, Symbol,
  PERIOD: { key: D }, M, STORE_ROWS,
  sumWins: (kind, key) => kind === 'daily'
    ? { c: 'Today', p: 'LW', cur: [key, key], prev: [key - 7, key - 7] }
    : { c: 'This Week', p: 'LW', cur: [key, key + 6], prev: [key - 7, key - 1] },
  baseSales: () => rows, salesPass: () => true,
  aggByDim: (rs, from, to, pos, pass) => {
    const m = new Map();
    for (const r of rs) { if (r[0] < from || r[0] > to || !pass(r)) continue; const a = m.get(r[pos]) || { net: 0 }; a.net += r[7]; m.set(r[pos], a); }
    return m;
  },
  metrics: a => ({ net: a.net / 100 }),           // paise to rupees, as the page's metrics() does
  nameOf: (pos, k) => (names[pos] || {})[k] || '?',
  rel: (c, p) => (p ? (c / p - 1) * 100 : null),
  dlt: (g, unit, br) => g === null ? '—' : `${br ? '(' : ''}${g < 0 ? '▼' : '▲'} ${Math.abs(g).toFixed(1)}${unit}${br ? ')' : ''}`,
  num: x => Math.round(x).toLocaleString('en-IN'),
  summaryTable: (kind, key, pos) => `<table>BASE ${kind} ${pos}</table>`,
  salesPeriodView: kind => `VIEW:${kind}`
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'dimension-charts.js'), 'utf8'), ctx);

const money = ctx.FB_DIM_CHARTS.money;
check('units: 11,781 rupees shows as 0.12 L', money(11781) === '₹0.12 L', money(11781));
check('units: 7,69,983 shows as 7.70 L (not Cr)', money(769983) === '₹7.70 L', money(769983));
check('units: 1,81,571 shows as 1.82 L', money(181571) === '₹1.82 L', money(181571));
check('units: 1 crore and above shows as Cr', money(76998300) === '₹7.70 Cr', money(76998300));

const brand = ctx.summaryTable('daily', D, 2);
check('Brand: the chart and RCA are added under the table', brand.startsWith('<table>BASE daily 2</table>') && brand.includes('<h2>Brand: net today, against LW</h2>'));
check('Brand chart labels in lakhs: Frozen Bottle ₹13.00 L, Madno ₹5.00 L', brand.includes('₹13.00 L') && brand.includes('₹5.00 L') && !brand.includes('Cr'));
check('Brand RCA: net −₹2.50 L vs LW', brand.includes('Net −₹2.50 L vs LW'));
check('Brand RCA: main drop Frozen Bottle −₹3.00 L (120% of the change)', brand.includes('Main drop: Frozen Bottle −₹3.00 L (120% of the net change)'));
check('Brand RCA: main gain Madno +₹0.50 L', brand.includes('Main gain: Madno +₹0.50 L'));
check('Brand RCA table in Indian grouping, matching the page tables', brand.includes('<td>Frozen Bottle</td><td>13,00,000</td><td>16,00,000</td><td>−3,00,000</td>') && brand.includes('<td>Madno</td><td>5,00,000</td><td>4,50,000</td><td>+50,000</td>'));

const region = ctx.summaryTable('daily', D, 4);
check('Region: bar chart, lakhs, and RCA', region.includes('<h2>Region: net today, against LW</h2>') && region.includes('₹13.00 L') && region.includes('Main drop: KA −₹3.00 L (120% of the net change)'));

const source = ctx.summaryTable('daily', D, 5);
check('Source: pie chart shares 83.3% (Swiggy) and 16.7% (Zomato)', source.includes('83.3%') && source.includes('16.7%') && source.includes('<path'));
check('Source RCA: main drop Swiggy −₹3.50 L (140%), main gain Zomato +₹1.00 L', source.includes('Main drop: Swiggy −₹3.50 L (140% of the net change)') && source.includes('Main gain: Zomato +₹1.00 L'));

const weekly = ctx.summaryTable('weekly', W, 2);
check('Weekly: this week, same figures in lakhs', weekly.includes('<h2>Brand: net this week, against LW</h2>') && weekly.includes('Main drop: Frozen Bottle −₹3.00 L'));

check('Monthly tables get no block', ctx.summaryTable('monthly', D, 2) === '<table>BASE monthly 2</table>');
check('Session (pos 6) gets no block', ctx.summaryTable('daily', D, 6) === '<table>BASE daily 6</table>');

const view = ctx.salesPeriodView('daily');
check('Daily view: the Area manager block is added at the end', view.startsWith('VIEW:daily') && view.includes('Area manager: net by day (last 7 days), against LW'));
check('Area manager RCA in lakhs: Reazul −₹3.00 L, Jitendra +₹0.50 L', view.includes('Main drop: Reazul −₹3.00 L') && view.includes('Main gain: Jitendra +₹0.50 L'));
check('Area manager line chart: 2 managers × 7 days = 14 labelled points', (view.match(/class="dc-pt"/g) || []).length === 14);
check('Weekly view gets the Area manager block, Monthly does not', ctx.salesPeriodView('weekly').includes('Area manager: net by day (this week)') && ctx.salesPeriodView('monthly') === 'VIEW:monthly');
check('no NaN anywhere', !brand.includes('NaN') && !source.includes('NaN') && !view.includes('NaN'));
check('no global storeAm is needed', typeof ctx.storeAm === 'undefined');
const saved = ctx.STORE_ROWS;
ctx.STORE_ROWS = undefined;
const broken = ctx.salesPeriodView('daily');
ctx.STORE_ROWS = saved;
check('if a chart fails, the view still loads', broken === 'VIEW:daily', broken.slice(0, 80));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
