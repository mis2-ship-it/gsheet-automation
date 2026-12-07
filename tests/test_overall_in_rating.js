// The overall rating is part of the Rating tab (no top tab). Swiggy and Zomato combined, the whole period and each month, and each
// platform's monthly table. Hand-worked figures. Run: node tests/test_overall_in_rating.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const OCT10 = dayOf(2026, 10, 10), NOV10 = dayOf(2026, 11, 10);
const rr = (d, store, region, plat, rated, rsum, orders, s) => [d, store, 0, 0, region, plat, rated, rsum, orders, ...s, 0, 0, 0, 0, 0, 0, 0];
const ROWS = [
  rr(NOV10, 0, 0, 0, 10, 4000, 12, [1, 1, 2, 2, 4]),        // Swiggy, November: 4.00
  rr(NOV10, 1, 1, 1, 10, 3000, 14, [2, 3, 2, 2, 1]),        // Zomato, November: 3.00 (region TN)
  rr(NOV10, 2, 1, 2, 10, 5000, 10, [0, 0, 0, 0, 10]),       // Google, November: 5.00 (region TN)
  rr(OCT10, 0, 0, 0, 10, 3500, 12, [0, 2, 4, 3, 1])];       // Swiggy, October: 3.50
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise, Int32Array,
  M: { has_ratings: true, platforms: ['Swiggy', 'Zomato', 'Google'] },
  S: { top: 'rating', brand: 'all', region: 'all', type: 'all', store: 'all' },
  RAT: { rows: ROWS },
  DAY_MON: (() => { const a = new Int32Array(800); for (let d = 0; d < 800; d++) { const x = new Date(BASE + d * DAY); a[d] = (x.getUTCFullYear() - 2025) * 12 + x.getUTCMonth(); } return a; })(),
  ratingView: p => 'BASE:' + p, renderHeader: () => {}, render: () => {}, renderFilters: () => {}, setPeriodBar: () => {}, renderPeriodBar: () => {}, renderNote: () => {}
};
const els = {};
const el = id => (els[id] || (els[id] = { id, innerHTML: '', querySelector: () => null, insertAdjacentHTML(p, h) { this.innerHTML += h; } }));
ctx.document = { getElementById: el, addEventListener() {} };
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, 'fixtures', 'page_rating_pass.js'), 'utf8'), ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'overall-rating.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const sumRow = html => { const m = html.match(/<tr><td>Swiggy \+ Zomato<\/td>[\s\S]*?<\/tr>/); return m ? m[0] : ''; };

// 1. no top tab
run('renderHeader()');
check('no Overall rating button on the top bar', el('l1').innerHTML === '');

// 2. inside the Rating tab, first
const sw = run("ratingView('Swiggy')");
check('the Rating tab starts with the overall performance, then the platform content', sw.startsWith('<section') && sw.indexOf('Overall rating performance') < sw.indexOf('BASE:Swiggy'));
const swRow = sw.split('<tr>').find(r => r.includes('<td>Swiggy</td>') && r.includes('20'));
check('Swiggy over the whole period: 20 rated orders, average 3.75, BT 20.0%, Awesome 25.0%', swRow && swRow.includes('3.75') && swRow.includes('20.0%') && swRow.includes('25.0%'), swRow);
const both = sumRow(sw);
check('Swiggy and Zomato together: 30 rated orders, average 3.50, BT 30.0%, Awesome 20.0%', both.includes('<td>30</td>') && both.includes('3.50') && both.includes('30.0%') && both.includes('20.0%'), both);
const nov = sw.split('<tr>').find(r => r.includes('Nov 2026') && r.includes('4.00'));
check('November 2026 in the overall table: Swiggy 4.00, Zomato 3.00, both together 3.50', nov && nov.includes('3.00') && nov.includes('3.50'), nov);

// 3. the page's region filter: TN is Zomato (Google is not in the both-together line)
run("S.region = '1'");
const tn = run("ratingView('Zomato')");
check('region TN: Swiggy and Zomato together is Zomato alone (10 rated orders, 3.00)', sumRow(tn).includes('<td>10</td>') && sumRow(tn).includes('3.00'), sumRow(tn));
run("S.region = 'all'");

// 4. each platform's tab: its own monthly table and chart
check('the Swiggy tab: October 3.50, November 4.00, +0.50 on the change', sw.includes('Monthly performance: Swiggy') && sw.includes('+0.50'));
check('the Zomato tab: November 3.00, the first month has no change', run("ratingView('Zomato')").includes('Monthly performance: Zomato') && run("ratingView('Zomato')").includes('3.00'));
const g = run("ratingView('Google')");
check('the Google tab: November 5.00, Awesome 100.0%', g.includes('Monthly performance: Google') && g.includes('5.00') && g.includes('100.0%'));
check('the charts are drawn', sw.includes('<polyline') && g.includes('<polyline'));

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
