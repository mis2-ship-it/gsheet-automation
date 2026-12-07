// Overall rating: the top tab (Swiggy, Zomato and both together, the whole period and each month), the monthly table and chart on
// each rating tab (Swiggy, Zomato, Google), and the page's filters. Hand-worked figures. Run: node tests/test_overall_rating.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const OCT10 = dayOf(2026, 10, 10), NOV10 = dayOf(2026, 11, 10);
// rating rows: [day, store, brand, type, region, platform, rated, rating sum x100, orders, s1..s5, issues, c0..c5]
const rr = (d, store, region, plat, rated, rsum, orders, s) => [d, store, 0, 0, region, plat, rated, rsum, orders, ...s, 0, 0, 0, 0, 0, 0, 0];
const ROWS = [
  rr(NOV10, 0, 0, 0, 10, 4000, 12, [1, 1, 2, 2, 4]),        // Swiggy, November: average 4.00
  rr(NOV10, 1, 1, 1, 10, 3000, 14, [2, 3, 2, 2, 1]),        // Zomato, November: average 3.00 (region TN)
  rr(NOV10, 2, 1, 2, 10, 5000, 10, [0, 0, 0, 0, 10]),       // Google, November: average 5.00 (region TN)
  rr(OCT10, 0, 0, 0, 10, 3500, 12, [0, 2, 4, 3, 1])];       // Swiggy, October: average 3.50
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise, Int32Array,
  M: { has_ratings: true, platforms: ['Swiggy', 'Zomato', 'Google'] },
  S: { top: 'rating', brand: 'all', region: 'all', type: 'all', store: 'all' },
  RAT: { rows: ROWS },
  DAY_MON: (() => { const a = new Int32Array(800); for (let d = 0; d < 800; d++) { const x = new Date(BASE + d * DAY); a[d] = (x.getUTCFullYear() - 2025) * 12 + x.getUTCMonth(); } return a; })(),
  ratingView: p => 'BASE:' + p, renderHeader: () => {}, renderFilters: () => {}, setPeriodBar: () => {}, renderPeriodBar: () => {},
  renderNote: () => {}, render: () => {}
};
const els = {};
const el = id => (els[id] || (els[id] = { id, innerHTML: '', querySelector: () => null, insertAdjacentHTML(p, h) { this.innerHTML += h; } }));
const handlers = {};
ctx.document = { getElementById: el, addEventListener: (t, f) => { (handlers[t] = handlers[t] || []).push(f); } };
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, 'fixtures', 'page_rating_pass.js'), 'utf8'), ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'overall-rating.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const sumRow = html => { const m = html.match(/<tr><td>Swiggy \+ Zomato<\/td>[\s\S]*?<\/tr>/); return m ? m[0] : ''; };

// 1. the Overall rating top tab
run('renderHeader()');
check('the top bar has an Overall rating tab', el('l1').innerHTML.includes('data-top="overall"') && el('l1').innerHTML.includes('Overall rating'));
run("S.top = 'overall'; render()");
let view = el('view').innerHTML;
check('the Overall rating tab is drawn, with its summary, monthly table and chart', view.includes('Overall rating performance') && view.includes('Monthly performance') && view.includes('<polyline'));
const sw = view.split('<tr>').find(r => r.includes('<td>Swiggy</td>') && r.includes('20'));
check('Swiggy over the whole period: 20 rated orders, average 3.75, BT 20.0%, Awesome 25.0%', sw && sw.includes('<td>20</td>') && sw.includes('3.75') && sw.includes('20.0%') && sw.includes('25.0%'), sw);
const zo = view.split('<tr>').find(r => r.includes('<td>Zomato</td>') && r.includes('10'));
check('Zomato over the whole period: 10 rated orders, average 3.00, BT 50.0%, Awesome 10.0%', zo && zo.includes('3.00') && zo.includes('50.0%') && zo.includes('10.0%'), zo);
const both = sumRow(view);
check('Swiggy and Zomato together: 30 rated orders, average 3.50, BT 30.0%, Awesome 20.0%', both.includes('<td>30</td>') && both.includes('3.50') && both.includes('30.0%') && both.includes('20.0%'), both);
const nov = view.split('<tr>').find(r => r.includes('Nov 2026') && r.includes('4.00'));
check('November 2026: Swiggy 4.00, Zomato 3.00, both together 3.50', nov && nov.includes('3.00') && nov.includes('3.50'), nov);
check('the months are listed, October and November 2026', view.includes('Oct 2026') && view.includes('Nov 2026'));

// 2. the page's filters: region TN is Zomato and Google only, so the both-together line is Zomato alone
run("S.region = '1'");
view = run("render(); el = null; 1") && el('view').innerHTML;
const both2 = sumRow(view);
check('region TN: Swiggy and Zomato together is Zomato alone (10 rated orders, average 3.00)', both2.includes('<td>10</td>') && both2.includes('3.00'), both2);
run("S.region = 'all'");

// 3. the rating tab of each platform: a monthly table and chart
const sTab = run("ratingView('Swiggy')");
check('the Swiggy rating tab has its monthly table: October 3.50, November 4.00, +0.50 on the change', sTab.includes('Monthly performance: Swiggy') && sTab.includes('3.50') && sTab.includes('4.00') && sTab.includes('+0.50'));
const zTab = run("ratingView('Zomato')");
check('the Zomato rating tab: November 3.00 (the first month has no change to show)', zTab.includes('Monthly performance: Zomato') && zTab.includes('3.00') && zTab.includes('—'));
const gTab = run("ratingView('Google')");
check('the Google rating tab: November 5.00, Awesome 100.0%', gTab.includes('Monthly performance: Google') && gTab.includes('5.00') && gTab.includes('100.0%'));
check('each tab has its chart', sTab.includes('<polyline') && gTab.includes('<polyline'));

// 4. the top tab opens from its button
(handlers.click || []).forEach(f => f({ target: { closest: s => (s === '[data-top="overall"]' ? {} : null) } }));
check('a click on the Overall rating button opens the tab', run('S.top') === 'overall');

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
