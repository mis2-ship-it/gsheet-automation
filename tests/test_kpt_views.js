// The KPT and O2D tab: the Day tab's daily performance, the Monthly tab's monthly performance, the metric filter, and the page
// filters. Hand-worked figures. Run from this folder: node tests/test_kpt_views.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const OCT5 = dayOf(2026, 10, 5), NOV19 = dayOf(2026, 11, 19), NOV20 = dayOf(2026, 11, 20);
// rows: [day, store, brand, region, source, session, kpt x10, o2d x10]
const ROWS = [
  [OCT5, 0, 0, 1, 0, 0, 160, 400], [OCT5, 0, 0, 1, 0, 0, 200, 500],           // October, TN
  [NOV19, 0, 0, 0, 0, 0, 100, 250], [NOV19, 0, 0, 0, 0, 0, 140, 350],         // 19 November, KA
  [NOV20, 0, 0, 0, 0, 0, 80, 200], [NOV20, 0, 0, 0, 0, 0, 90, 220]];          // 20 November, KA
const esc = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const els = {};
const el = id => (els[id] || (els[id] = { id, innerHTML: '', textContent: '', querySelector: () => null, insertAdjacentHTML() {} }));
const handlers = {};
const S = { top: 'kpt', sub: 'ftd', brand: 'all', region: 'all', store: 'all', sel: null };
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise,
  SUBS: {}, S, M: { has_kpt: true, brands: ['Frozen Bottle'], regions: ['KA', 'TN'], stores: [{ i: 0, name: 'Alpha' }] },
  render: () => {}, renderHeader: () => {}, renderFilters: () => {}, setPeriodBar: () => {}, renderPeriodBar: () => {}, renderNote: () => {},
  esc, num: n => Math.round(n).toLocaleString('en-IN'),
  fmtDay: d => { const x = new Date(BASE + d * DAY); return `${x.getUTCDate()} ${['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'][x.getUTCMonth()]} ${x.getUTCFullYear()}`; },
  fmtLong: d => ctx.fmtDay(d),
  monStart: k => Math.round((Date.UTC(2025 + Math.floor(k / 12), k % 12, 1) - BASE) / DAY),
  toDate: d => new Date(BASE + d * DAY),
  document: { getElementById: el, addEventListener: (t, f) => { (handlers[t] = handlers[t] || []).push(f); } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'kpt.js'), 'utf8'), ctx);
vm.runInContext('KPT = ' + JSON.stringify({ lastDay: NOV20, rows: ROWS, brands: ['Frozen Bottle'], regions: ['KA', 'TN'], sources: ['In Store'], sessions: ['Lunch'], stores: ['Alpha'] }), ctx);
const run = s => vm.runInContext(s, ctx);
const draw = () => { vm.runInContext('render()', ctx); return el('view').innerHTML; };
const clickMetric = m => (handlers.click || []).forEach(f => f({ target: { closest: s => (s === '[data-kpt-metric]' ? { getAttribute: () => m } : null) } }));

// 1. the Day tab: the daily performance under the filters, with the metric
S.sub = 'ftd';
let html = draw();
check('the Day tab has a daily performance section', html.includes('Daily performance'));
check('the daily KPT P80: 8.8 min on 20 November, 13.2 min on 19 November', html.includes('8.8 min') && html.includes('13.2 min'));
check('the change against the day before: −4.4 min', html.includes('−4.4 min'));
check('the brand, region, source and session tables are still there', html.includes('By brand') && html.includes('By region') && html.includes('By session'));

// 2. the metric filter on the Day tab: over 12 minutes, in points
clickMetric('kptOver');
check('the metric is now KPT over 12, shown as a share', run('KPT_VIEW.metric') === 'kptOver');
html = draw();
check('over 12 minutes: 50.0% on 19 November, 0.0% on 20 November, −50.0 pts', html.includes('50.0%') && html.includes('0.0%') && html.includes('−50.0 pts'));
clickMetric('orders');
html = draw();
check('the orders metric: 2 orders on 19 November and 2 on 20 November, no change', html.includes('>2<') && html.includes('+0'));
clickMetric('kpt80');

// 3. the Monthly tab: every month, with the metric
S.sub = 'monthly';
html = draw();
check('the Monthly tab has a monthly performance section', html.includes('Monthly performance'));
check('KPT P80: 19.2 min in October 2026, 11.6 min in November 2026, −7.6 min against October', html.includes('19.2 min') && html.includes('11.6 min') && html.includes('−7.6 min'));
check('the months are listed: Oct 2026 and Nov 2026', html.includes('Oct 2026') && html.includes('Nov 2026'));
clickMetric('o2dOver');
html = draw();
check('O2D over 30: 100.0% in October and 25.0% in November', html.includes('100.0%') && html.includes('25.0%'));
clickMetric('orders');
html = draw();
check('orders by month: 2 in October, 4 in November, +2 against October', html.includes('>4<') && html.includes('+2'));
clickMetric('kpt80');

// 4. the page's filters: region KA leaves out October
S.region = '0';
html = draw();
check('region KA: October is left out of the monthly view, November is 11.6 min', !html.includes('Oct 2026') && html.includes('Nov 2026') && html.includes('11.6 min'));
S.region = '1';
S.sub = 'ftd';
html = draw();
check('region TN on the Day tab: no orders in the month to date (November), the message says so', html.includes('No orders in this period.'));
S.region = 'all';

// 5. the tab's sub-tabs and the metric buttons are there
check('the KPT tab has Month to date, Day and Monthly', JSON.stringify(run('SUBS.kpt')) === '[["mtd","Month to date"],["ftd","Day"],["monthly","Monthly"]]');
S.sub = 'monthly';
html = draw();
check('the metric buttons are drawn: KPT P80, O2D P80, KPT over 12, O2D over 30, Orders', ['KPT P80', 'O2D P80', 'KPT over 12', 'O2D over 30', 'Orders'].every(x => html.includes(x)));

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
