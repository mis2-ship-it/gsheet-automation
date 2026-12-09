const ctxH = {};
// SSSG% and the Monthly Presentation (v4): one filter row (AM and months); the brand, region, store type, source, session and
// store name come from the page's filters; the same-store and total sales of this year and last year in separate columns; the
// rating feedback and the food cost summary from their own modules. Synthetic stores, hand-worked figures.
// Run from the repo root: node tests/test_sssg_monthly.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const key = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const monStartK = mi => Math.round((Date.UTC(2025 + Math.floor(mi / 12), mi % 12, 1) - BASE) / DAY);
const monEndK = mi => Math.round((Date.UTC(2025 + Math.floor(mi / 12), mi % 12 + 1, 0) - BASE) / DAY);
const NOV26 = 22, NOV25 = 10;
// Stores: index, name, AM, brand, region, type, source; monthly net sales (rupees) with a default.
const STORES = [
  { i: 0, name: 'Alpha', a: 0, brand: 0, region: 0, rname: 'KA', type: 0, tname: 'COCO', source: 0, def: 100000, set: { [NOV26]: 110000 } },
  { i: 1, name: 'Beta', a: 0, brand: 1, region: 0, rname: 'KA', type: 1, tname: 'FOFO', source: 1, def: 200000, set: { [NOV26]: 180000 } },
  { i: 2, name: 'Gamma', a: 1, brand: 0, region: 1, rname: 'TN', type: 0, tname: 'COCO', source: 2, def: 50000, set: { [NOV26]: 60000 } },
  { i: 3, name: 'Delta', a: 1, brand: 1, region: 1, rname: 'TN', type: 1, tname: 'FOFO', source: 0, def: 80000, set: { [NOV26]: 0 } },
  { i: 4, name: 'Sarjapura 3', a: 1, brand: 0, region: 1, rname: 'TN', type: 1, tname: 'FOFO', source: 3, def: 40000, set: { [NOV26]: 60000 } }];
const M = {
  stores: STORES.map(s => ({ i: s.i, name: s.name, a: s.a, region: s.rname, type: s.tname })),
  ams: ['Reazul', 'Akash'], brands: ['Frozen Bottle', 'Madno'], regions: ['KA', 'TN'],
  sources: ['In Store', 'Swiggy', 'Zomato', 'Ownly'], types: ['COCO', 'FOFO', 'Unmapped'],
  sessions: ['Lunch', 'Dinner '], platforms: ['Swiggy', 'Zomato', 'Google'], last_day: key(2026, 11, 30)
};
const STORE_ROWS = new Map();
for (const s of STORES) {
  const rows = [];
  for (let mi = 0; mi <= NOV26; mi++) {
    const net = mi in s.set ? s.set[mi] : s.def;
    if (!net) continue;
    rows.push([monStartK(mi) + 4, s.i, s.brand, s.type, s.region, s.source, mi % 2 === 0 ? 0 : 1, net * 100, net * 100, net * 10, 10]);
  }
  STORE_ROWS.set(s.i, rows);
}
const S = { brand: 'all', region: 'all', type: 'all', source: 'all', session: 'all', store: 'all' };
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise, Float64Array, Int16Array,
  M, S, STORE_ROWS, RAT: { rows: [] }, SUBS: { sales: [['daily', 'Daily'], ['spike', 'Spike days'], ['monthly', 'Monthly']] },
  PERIOD: { key: NOV26 }, render: () => {}, toDate: k => new Date(BASE + k * DAY), monEnd: monEndK, monStart: monStartK,
  salesPeriodView: kind => `BASE:${kind}`,
  document: { addEventListener: (t, f) => { (ctxH[t] = ctxH[t] || []).push(f); }, getElementById: () => null, createElement: () => ({ id: '', textContent: '' }), head: { appendChild() {} } },
  FB_INS: { INS: { loaded: true }, insLoad() {} }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'sssg-monthly.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_SMM, SMM = FB.SMM;
const names = list => list.map(i => STORES[i].name).sort();
const setF = o => {
  Object.assign(S, { brand: 'all', region: 'all', type: 'all', source: 'all', session: 'all', store: 'all' });
  if (o.region !== undefined) S.region = o.region;
  if (o.type !== undefined) S.type = o.type;
  if (o.source !== undefined) S.source = o.source;
  if (o.session !== undefined) S.session = o.session;
  SMM.f.am = o.am || 'all';
  FB.smmSyncFilters();
};
const sssg = () => { const all = FB.smmAll(SMM.f); const { same, liveY } = FB.smmSame(all, NOV26, NOV25); return { same: names(same), r: FB.smmGroupRow(all, same, NOV26, NOV25) }; };
const close = (a, b, eps = 0.01) => Math.abs(a - b) < eps;


// The page's change events, as the browser sends them.
const fireSmm = (k, v) => (ctxH.change || []).forEach(f => f({ target: { dataset: { smm: k }, value: String(v) } }));
const fireTm = (key, v) => (ctxH.change || []).forEach(f => f({ target: { dataset: { smmTm: key }, value: v } }));
const sectionOf = (h, title) => { const a = h.indexOf(title); return a < 0 ? '' : h.slice(a, h.indexOf('</section>', a)); };
const trendOf = () => sectionOf(run('FB_SMM.smmSSSGView()'), 'SSSG% and YoY%');
const rowOf = (h, label) => { const a = h.indexOf('<td>' + label + '</td>'); return a < 0 ? '' : h.slice(a, h.indexOf('</tr>', a)); };
const monthsOf = h => [...h.matchAll(/<tr><td>([A-Za-z]{3} \d{4})<\/td>/g)].map(m => m[1]);
const reset = () => { SMM.a = null; SMM.tm = {}; FB.smmSyncFilters(); FB.smmInit(); };

reset();
check('default: the table shows the 12 months to the current month (Dec 2025 to Nov 2026)', monthsOf(trendOf()).length === 12 && monthsOf(trendOf())[0] === 'Dec 2025');
fireSmm('from', 0);
let m1 = monthsOf(trendOf());
check('Chart from = Jan 2025: the table starts at Jan 2025 and ends at Nov 2026', m1[0] === 'Jan 2025' && m1[m1.length - 1] === 'Nov 2026' && m1.length === 23, m1.length + ' rows');
reset();
fireSmm('a', 0);
let m2 = monthsOf(trendOf());
check('Current month = Jan 2025: the table ends at Jan 2025', m2.length === 1 && m2[0] === 'Jan 2025', m2.join(', '));
reset();
fireSmm('b', 0);
let m3 = monthsOf(trendOf());
check('Compare with = Jan 2025: the table starts at Jan 2025', m3[0] === 'Jan 2025' && m3.length === 23, m3.length + ' rows');
reset();
fireSmm('to', 10);
let m4 = monthsOf(trendOf());
check('Chart to = Nov 2025 (earlier than Chart from): the table ends at Nov 2025, and From moves back to it', m4.length === 1 && m4[0] === 'Nov 2025' && SMM.from === 10 && SMM.to === 10, m4.join(', '));

// every table has its own Metric dropdown
reset();
const view = run('FB_SMM.smmSSSGView()');
for (const k of ['summary', 'brand', 'region', 'source', 'session', 'am', 'trend', 'store']) {
  check('the ' + k + ' table has a Metric dropdown', view.includes('data-smm-tm="' + k + '"'));
}
check('the Metric dropdown lists Net Sales, Orders, Discount, Dis % and AOV', ['Net Sales', 'Orders', 'Discount', 'Dis %', 'AOV'].every(x => view.includes('>' + x + '</option>')));

// hand-worked: Nov 2026 vs Nov 2025 (the test data: 10 orders per store-month, Dis % 10 for every row)
// same stores (Alpha, Beta, Gamma, Sarjapura 3 in both months): orders 40 and 40; all stores: 50 last year, 40 this year, YoY -20.0%
fireTm('trend', 'orders');
let row = rowOf(trendOf(), 'Nov 2026');
check('Orders, Nov 2026: same stores 40 and 40, SSSG +0.0%', row.includes('<td>40</td><td>40</td>') && row.includes('+0.0%'), row);
check('Orders, Nov 2026: total 50 last year, 40 this year, YoY -20.0%', row.includes('<td>50</td><td>40</td>') && row.includes('−20.0%'), row);

// AOV: this year 410,000 / 40 = 10,250; last year 470,000 / 50 = 9,400; +9.0%
fireTm('trend', 'aov');
row = rowOf(trendOf(), 'Nov 2026');
check('AOV, Nov 2026: total this year ₹10,250, last year ₹9,400, YoY +9.0%', row.includes('₹10,250') && row.includes('₹9,400') && row.includes('+9.0%'), row);

// Dis %: 10.0% in every row, so the change is 0.0 points, shown in points not as a percentage
fireTm('trend', 'discPct');
row = rowOf(trendOf(), 'Nov 2026');
check('Dis %, Nov 2026: 10.0% in every column, the change is +0.0 pts', (row.match(/10\.0%/g) || []).length >= 4 && row.includes('+0.0 pts') && !row.includes('+0.0%'), row);

// Discount: 1/10 of net each month, so Nov 2026 total = 41,000 and Nov 2025 total = 47,000
fireTm('trend', 'disc');
row = rowOf(trendOf(), 'Nov 2026');
check('Discount, Nov 2026: total this year ₹41,000 and last year ₹47,000', row.includes('₹41,000') && row.includes('₹47,000'), row);

// each table keeps its own metric: changing the trend table leaves the brand table in Net Sales
fireTm('trend', 'net');
const brandNet = sectionOf(run('FB_SMM.smmSSSGView()'), 'By brand');
check('the brand table stays in Net Sales when the trend table changes', brandNet.includes('₹2,00,000') && !brandNet.includes('pts'));
fireTm('summary', 'discPct');
const sum = sectionOf(run('FB_SMM.smmSSSGView()'), 'Measure');
check('the summary table shows Dis % of the same stores, and its change in points', sum.includes('Dis % of the same stores') && sum.includes('Change in Dis %') && sum.includes('10.0%'));
reset();

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
