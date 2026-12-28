// Hourly Breakdown: clicking an hour lists the stores that sold in it, with their sales, and the stores with zero sales in
// that hour. Hand-worked rows; money in paise. Run: node tests/test_hour_stores.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 180) + ']' : '')); };
const D = 700;
// [day, store, brand, type, region, source, session, hour, net, gross, disc, orders]; hour 1 = 10 AM
const rows = [
  [D, 1, 1, 0, 1, 0, 0, 1, 1000000, 1000000, 0, 1],   // Koramangala: ₹10,000 at 10 AM
  [D, 2, 1, 0, 2, 0, 0, 0, 200000, 200000, 0, 1],     // Virar: ₹2,000 at 9 AM
  [D, 2, 1, 0, 2, 0, 0, 1, 500000, 500000, 0, 1],     // Virar: ₹5,000 at 10 AM
  [D, 3, 1, 0, 1, 0, 0, 0, 300000, 300000, 0, 1],     // Mulund: sold at 9 AM only
  [D - 7, 1, 1, 0, 1, 0, 0, 1, 9000000, 9000000, 0, 1] // another day: must be ignored
];
const handlers = [];
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error,
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  M: { stores: [{ i: 1, name: 'Koramangala' }, { i: 2, name: 'Virar' }, { i: 3, name: 'Mulund' }] },
  HOURLY: rows, PERIOD: { key: D },
  inr: x => '₹' + Math.round(x).toLocaleString('en-IN'),
  document: { addEventListener: (t, fn) => handlers.push(fn), getElementById: () => null, createElement: () => ({}), head: { appendChild() {} } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'hour-stores.js'), 'utf8'), ctx);
const { hourStores, detailRow } = ctx.FB_HOUR_STORES;
const h10 = hourStores(D, 1);
check('10 AM: the stores that sold, with their sales, biggest first', h10.selling.map(x => x.name).join(',') === 'Koramangala,Virar' && h10.selling[0].net === 10000 && h10.selling[1].net === 5000, JSON.stringify(h10.selling));
check('10 AM: Mulund, which sold earlier that day, is listed as a zero-sales store', JSON.stringify(h10.zero) === JSON.stringify(['Mulund']), JSON.stringify(h10.zero));
check('10 AM: a row from another day (₹90,000) is not counted', h10.selling.find(x => x.name === 'Koramangala').net === 10000);
const d10 = detailRow(D, 1);
check('the detail row names the stores and the sales in rupees', d10.includes('Koramangala') && d10.includes('₹10,000') && d10.includes('Virar') && d10.includes('₹5,000'));
check('the detail row names the zero-sales store and counts it', d10.includes('Zero sales in this hour (1):</b> Mulund') && d10.includes('2 stores sold in the 10 AM hour'));
const h9 = hourStores(D, 0);
check('9 AM: Koramangala has no sale, so it is a zero-sales store at 9 AM; Mulund (₹3,000) then Virar (₹2,000)', h9.zero.includes('Koramangala') && h9.selling.map(x => x.name).join(',') === 'Mulund,Virar');
ctx.S.store = 2;
const onlyVirar = hourStores(D, 1);
check('store filter Virar: only Virar is listed, and no zero-sales store is shown', onlyVirar.selling.length === 1 && onlyVirar.selling[0].name === 'Virar' && onlyVirar.zero.length === 0);
ctx.S.store = 'all';

// the click: opens the stores under the hour row, a second click closes them
const click = { target: { closest: () => ({ getAttribute: () => '1', nextElementSibling: null, classList: { add() {}, remove() {}, contains: () => false }, insertAdjacentHTML(pos, html) { this.inserted = html; } }) } };
let inserted = null;
const tr = { getAttribute: () => '1', nextElementSibling: null, classList: { add() {}, remove() {}, contains: () => false }, insertAdjacentHTML(pos, html) { inserted = html; } };
handlers.forEach(fn => fn({ target: { closest: sel => (sel === 'tr.hr-row' ? tr : null) } }));
check('clicking the 10 AM row opens its stores below it', inserted && inserted.includes('Koramangala') && inserted.includes('Zero sales in this hour (1)'), (inserted || 'nothing').slice(0, 60));
let removed = false;
const open = { classList: { contains: c => c === 'hr-detail' }, remove() { removed = true; } };
const tr2 = { getAttribute: () => '1', nextElementSibling: open, classList: { add() {}, remove() {}, contains: () => false }, insertAdjacentHTML() {} };
handlers.forEach(fn => fn({ target: { closest: sel => (sel === 'tr.hr-row' ? tr2 : null) } }));
check('clicking the same row again closes it', removed);
let touched = false;
const tr3 = { getAttribute: () => '1', nextElementSibling: null, classList: { add() {}, remove() {}, contains: () => false }, insertAdjacentHTML() { touched = true; } };
handlers.forEach(fn => fn({ target: { closest: () => null } }));
check('clicking anything else does nothing', !touched);
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
