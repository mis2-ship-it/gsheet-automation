// Daily and Weekly views: key figures on top, then every chart, then the tables. Hand-worked figures in lakhs (store rows
// are paise, as on the page). Today: Frozen Bottle 13 L, Madno 5 L (LW 16 L and 4.5 L): net down 2.5 L.
// Run from the repo root: node tests/test_dimension_charts.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 160) + ']' : '')); };
const DAYMS = 864e5, BASE = Date.UTC(2025, 0, 1);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAYMS);
const D = dayOf(2026, 12, 10), W = D - 3;
// row: [day, store, brand, type, region, source, session, net (paise), gross, disc, orders]
const rows = [];
const row = (day, store, brand, region, source, lakh) => rows.push([day, store, brand, 0, region, source, 0, Math.round(lakh * 1e7), Math.round(lakh * 1e7), 0, 1]);
row(D, 1, 1, 1, 1, 10); row(D, 1, 1, 1, 2, 3); row(D, 2, 2, 2, 1, 5);
row(D - 7, 1, 1, 1, 1, 14); row(D - 7, 1, 1, 1, 2, 2); row(D - 7, 2, 2, 2, 1, 4.5);
const names = { 2: { 1: 'Frozen Bottle', 2: 'Madno' }, 4: { 1: 'KA', 2: 'MH' }, 5: { 1: 'Swiggy', 2: 'Zomato' } };
const M = { stores: [{ i: 1, name: 'Koramangala', a: 0, region: 'KA' }, { i: 2, name: 'Virar', a: 1, region: 'MH' }], ams: ['Reazul', 'Jitendra'] };
const STORE_ROWS = new Map([[1, rows.filter(r => r[1] === 1)], [2, rows.filter(r => r[1] === 2)]]);
const sumPaise = (rs, from, to, pass) => rs.reduce((a, r) => (r[0] >= from && r[0] <= to && pass(r)
  ? { net: a.net + r[7], orders: a.orders + r[10] } : a), { net: 0, orders: 0 });
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, Symbol,
  PERIOD: { key: D }, M, STORE_ROWS,
  sumWins: (kind, key) => kind === 'daily'
    ? { c: 'Today', p: 'LW', cur: [key, key], prev: [key - 7, key - 7] }
    : { c: 'This Week', p: 'LW', cur: [key, key + 6], prev: [key - 7, key - 1] },
  baseSales: () => rows, salesPass: () => true,
  aggFor: (rs, from, to, pass) => sumPaise(rs, from, to, pass),
  aggByDim: (rs, from, to, pos, pass) => {
    const m = new Map();
    for (const r of rs) { if (r[0] < from || r[0] > to || !pass(r)) continue; const a = m.get(r[pos]) || { net: 0 }; a.net += r[7]; m.set(r[pos], a); }
    return m;
  },
  metrics: a => ({ net: a.net / 100, txn: a.orders, discPct: 0 }),   // paise to rupees, as the page's metrics() does
  nameOf: (pos, k) => (names[pos] || {})[k] || '?',
  rel: (c, p) => (p ? (c / p - 1) * 100 : null),
  dlt: (g, unit, br) => g === null ? '—' : `${br ? '(' : ''}${g < 0 ? '▼' : '▲'} ${Math.abs(g).toFixed(1)}${unit}${br ? ')' : ''}`,
  num: x => Math.round(x).toLocaleString('en-IN'),
  summaryTable: (kind, key, pos) => `<table>BASE ${kind} ${pos}</table>`,
  // the page's view: the Overall table first, then the summary tables (each calls summaryTable, as on the page)
  salesPeriodView: kind => 'OVERALL' + ctx.summaryTable(kind, D, 2) + ctx.summaryTable(kind, D, 4) + ctx.summaryTable(kind, D, 5)
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'dimension-charts.js'), 'utf8'), ctx);

const money = ctx.FB_DIM_CHARTS.money;
check('units: 11,781 rupees shows as 0.12 L', money(11781) === '₹0.12 L', money(11781));
check('units: 7,69,983 shows as 7.70 L', money(769983) === '₹7.70 L', money(769983));
check('units: 1 crore and above shows as Cr', money(76998300) === '₹7.70 Cr', money(76998300));

const daily = ctx.salesPeriodView('daily');
const firstChart = daily.indexOf('dc-block'), kpi = daily.indexOf('dc-kpis');
const overall = daily.indexOf('OVERALL'), firstTable = daily.indexOf('<table>BASE');
check('Daily: the key figures are the first thing on the view', daily.startsWith('<section class="block dc-kpis">'), daily.slice(0, 60));
check('Daily KPI: net ₹18.00 L, down 12.2% on LW', daily.includes('₹18.00 L') && daily.includes('(▼ 12.2%)'));
check('Daily KPI: the four cards are there (net, transactions, average order, discount)', (daily.match(/class="dc-kpi"/g) || []).length === 4 && daily.includes('Average order') && daily.includes('Discount %'));
check('Daily order: key figures, then the charts, then the Overall table, then the summary tables', kpi < firstChart && firstChart < overall && overall < firstTable, [kpi, firstChart, overall, firstTable].join(','));
check('Daily: no chart sits between the tables (all charts come before the first table)', daily.lastIndexOf('dc-block') < firstTable);
check('Daily: the charts include the brand, region and source charts with the RCA notes', daily.includes('<h2>Brand: net today, against LW</h2>') && daily.includes('<h2>Region: net today, against LW</h2>') && daily.includes('<h2>Source: net today, against LW</h2>') && daily.includes('Main drop: Frozen Bottle −₹3.00 L (120% of the net change)'));
check('Daily: the Area manager chart is among the charts, with names from M.ams', daily.indexOf('Area manager: net by day') > 0 && daily.indexOf('Area manager: net by day') < overall && daily.includes('Main drop: Reazul −₹3.00 L'));

const weekly = ctx.salesPeriodView('weekly');
check('Weekly: key figures on top, headed this week, then the charts before the tables', weekly.startsWith('<section class="block dc-kpis">') && weekly.includes('Key figures: net this week') && weekly.lastIndexOf('dc-block') < weekly.indexOf('<table>BASE'));

const monthly = ctx.salesPeriodView('monthly');
check('Monthly: no key figures and no charts from this module (its own tables are unchanged)', !monthly.includes('dc-kpis') && !monthly.includes('dc-block') && monthly.startsWith('OVERALL'));

const alone = ctx.summaryTable('daily', D, 2);
check('a summary table drawn on its own still gets its chart (no view around it)', alone.startsWith('<table>BASE daily 2</table>') && alone.includes('<h2>Brand: net today, against LW</h2>'));

const saved = ctx.STORE_ROWS;
ctx.STORE_ROWS = undefined;
const broken = ctx.salesPeriodView('daily');
ctx.STORE_ROWS = saved;
check('if a chart fails, the view still loads with its key figures and tables', broken.includes('OVERALL') && broken.includes('dc-kpis') && broken.includes('<table>BASE daily 2</table>'), broken.slice(0, 80));
check('no NaN in any view', !daily.includes('NaN') && !weekly.includes('NaN'));
const chanHtml = ctx.FB_DIM_CHARTS.channelDaily(D);
check('Daily channels: Swiggy is Dropped by ₹3.50 L (15 L today against 18.5 L last week)', /Swiggy[\s\S]*?Dropped/.test(chanHtml) && chanHtml.includes('−₹3.50 L'), chanHtml.slice(0, 160));
check('Daily channels: Zomato is Up by ₹1.00 L', /Zomato[\s\S]*?Up/.test(chanHtml) && chanHtml.includes('+₹1.00 L'));
check('Daily channels: the table is on the view before the Overall table, with the charts', daily.indexOf('Channels: which one dropped') > 0 && daily.indexOf('Channels: which one dropped') < daily.indexOf('OVERALL'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
