// The dashboard (exec-dashboard-template.html), run on the report's fixture: its periods, its filters, its dimensions and its
// metrics, against the figures the report works out by hand. Run from the repo root: node tests/test_exec_dashboard.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const tpl = fs.readFileSync(path.join(__dirname, '..', 'exec-dashboard-template.html'), 'utf8');
const payload = fs.readFileSync(path.join(__dirname, 'fixtures', 'dashboard_payload.json'), 'utf8');
const script = tpl.match(/<script>([\s\S]*?)<\/script>/)[1].replace('/*__DATA__*/null', () => payload);
const defaults = { period: 'yesterday', dim: 'store', metric: 'net' };
const els = {};
const el = id => (els[id] || (els[id] = { id, value: defaults[id] || 'all', innerHTML: '', textContent: '', addEventListener() {} }));
const ctx = { document: { getElementById: el, addEventListener() {} }, console, Math, Number, String, Array, Object, Map, Set, JSON, isFinite, Infinity };
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(script, ctx);
const EX = ctx.window.EXEC;
const F = (o = {}) => Object.assign({ store: 'all', region: 'all', brand: 'all', type: 'all', source: 'all', am: 'all', dim: 'store', metric: 'net', period: 'yesterday' }, o);
const names = rows => rows.map(r => r.name);
const near = (a, b, eps = 0.05) => Math.abs(a - b) < eps;

// 1. the yesterday figures and the comparisons (the same as the report)
let r = EX.compute(F(), 'yesterday');
check('yesterday: net ₹13,000', r.now.net === 13000);
check('yesterday: compared with last week (₹26,000), the day before (₹18,000) listed', r.base.label === 'last week' && r.base.t.net === 26000 && r.cmp[1].t.net === 18000);
check('yesterday: the change against last week is −₹13,000', r.totalDelta === -13000);
check('yesterday: orders 14, and the discount is 9.1% of gross', r.now.orders === 14 && near(EX.valueOf(r.now, 'disc'), 9.09, 0.01));
check('yesterday: average order ₹929', Math.round(EX.valueOf(r.now, 'aov')) === 929);

// 2. the dimension and the metric
check('by store, sorted by net sales: Alpha, Beta, Gamma', JSON.stringify(names(r.rows)) === JSON.stringify(['Alpha', 'Beta', 'Gamma']));
const gamma = r.rows.find(x => x.name === 'Gamma');
check('Gamma: no sales yesterday, −₹8,000 against last week, 61.5% of the change', gamma.now.net === 0 && gamma.delta === -8000 && near(gamma.share, 61.54, 0.1));
const alpha = r.rows.find(x => x.name === 'Alpha');
check('Alpha: −₹3,000, 23.1% of the change', alpha.delta === -3000 && near(alpha.share, 23.08, 0.1));
let rb = EX.compute(F({ metric: 'orders' }), 'yesterday');
check('sorted by orders: Alpha (10) first', rb.rows[0].name === 'Alpha');
let rd = EX.compute(F({ metric: 'disc' }), 'yesterday');
check('sorted by discount %: Gamma last (no sales to measure)', rd.rows[rd.rows.length - 1].name === 'Gamma');
const rr = EX.compute(F({ dim: 'region' }), 'yesterday');
check('by region: KA ₹13,000 now; TN nothing now', rr.rows.find(x => x.name === 'KA').now.net === 13000 && rr.rows.find(x => x.name === 'TN').now.net === 0);
const rbr = EX.compute(F({ dim: 'brand' }), 'yesterday');
const fb = rbr.rows.find(x => x.name === 'Frozen Bottle');
check('by brand: Frozen Bottle −₹11,000 against last week, 84.6% of the change', fb.delta === -11000 && near(fb.share, 84.62, 0.1));

// 3. the filters
check('region TN: only Gamma, nothing yesterday and ₹8,000 last week', EX.compute(F({ region: 'TN' }), 'yesterday').now.net === 0 && EX.compute(F({ region: 'TN' }), 'yesterday').base.t.net === 8000);
check('source Swiggy: Beta only, ₹4,000', EX.compute(F({ source: 'Swiggy' }), 'yesterday').now.net === 4000);
check('store type COCO: Alpha, ₹9,000', EX.compute(F({ type: 'COCO' }), 'yesterday').now.net === 9000);
check('brand Madno: ₹4,000', EX.compute(F({ brand: 'Madno' }), 'yesterday').now.net === 4000);
check('AM Reazul: all of them, ₹13,000', EX.compute(F({ am: 'Reazul' }), 'yesterday').now.net === 13000);

// 4. the other periods
const mtd = EX.compute(F({ period: 'mtd' }), 'mtd');
check('month to date: ₹77,000 against the same days last month (₹90,000)', mtd.now.net === 77000 && mtd.base.t.net === 90000);
check('month to date by store: Alpha −₹40,000, Beta +₹14,000, Gamma +₹13,000', (() => {
  const m = {}; mtd.rows.forEach(x => { m[x.name] = x.delta; });
  return m.Alpha === -40000 && m.Beta === 14000 && m.Gamma === 13000;
})());
const l7 = EX.compute(F({ period: 'last7' }), 'last7');
check('last 7 days: ₹31,000 against the 7 days before (₹26,000)', l7.now.net === 31000 && l7.base.t.net === 26000);

// 5. what the page shows: the cards and the table, as before
el('period').value = 'yesterday';
vm.runInContext('render()', ctx);
const cardsNow = el('cards').innerHTML;
check('the cards and the table are drawn when the page loads', cardsNow.includes('₹13,000') && el('table').innerHTML.includes('Alpha'));
check('the net card compares with last week, −50.0%', cardsNow.includes('−50.0%'));
check('the table has its metric columns', el('table').innerHTML.includes('Share of change') && el('table').innerHTML.includes('Discount %'));
check('the cards are the four measures', ['Net sales', 'Orders', 'Average order', 'Discount %'].every(x => cardsNow.includes(x)));
check('the rupee grouping is Indian: ₹4,10,000 and −₹12,34,567', EX.inrJS(410000) === '₹4,10,000' && EX.inrJS(-1234567) === '−₹12,34,567');
check('the data holds the windows for the three periods', Object.keys(EX.DATA.windows).sort().join(',') === 'last7,mtd,yesterday');

// 6. the markup and the script are the reference the report built: a theme change must leave them as they are
const strip = x => x.replace(/<style>[\s\S]*?<\/style>/, '<style></style>');
const reference = fs.readFileSync(path.join(__dirname, 'fixtures', 'dashboard_markup.html'), 'utf8');
check('the markup and the script are unchanged (only the style block may differ)', strip(tpl) === reference);
check('the theme is light: a white page', tpl.includes('background:#ffffff') && !/body\{[^}]*background:#(0|1|2)/.test(tpl));
check('the theme: the table header is the dark slate of the reference, with white text', tpl.includes('th{color:#ffffff;font-weight:600;background:#2c3e50}'));
check('the theme: growth is green when up and red when down', tpl.includes('.up{color:#15803d}') && tpl.includes('.down{color:#b91c1c}'));
check('the theme: no dark colour scheme is forced', !tpl.includes('prefers-color-scheme') && !tpl.includes('color-scheme: dark'));

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
