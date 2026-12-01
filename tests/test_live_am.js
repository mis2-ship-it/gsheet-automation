// The Live area manager table: an area manager opens to its stores; a store opens its brand-by-source table right
// under it, in place; the scroll position is kept; the close and the brand filter work. Run from the repo root.
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const SITE = path.join(__dirname, '..', 'site');
const handlers = {}, elements = {}, scrolls = [];
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error,
  renders: 0, scrollY: 0,
  M: { stores: [{ i: 0, name: 'Yelahanka', a: 1 }, { i: 1, name: 'Nagavara', a: 1 }, { i: 2, name: 'Vellore', a: 2 }],
       ams: { 1: 'Reazul', 2: 'Akash' }, brands: ['Frozen Bottle', 'Boba Bar'], sources: ['Swiggy', 'In Store'],
       has_live: true, live_day: 1000 },
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  EMPTY_A: { net: 0, gross: 0, disc: 0, orders: 0, netIn: 0 },
  num: v => Math.round(v).toLocaleString('en-IN'),
  metrics: a => ({ net: a.net / 100, txn: a.orders, discPct: a.gross ? (a.disc / a.gross) * 100 : 0 }),
  rel: (x, y) => (y ? (x / y - 1) * 100 : 0),
  dlt: (v, suffix) => `${v.toFixed(1)}${suffix}`,
  pts: (a, b) => a - b,
  salesPeriodView: () => '', spikeBlock: () => '', ratingView: () => '', kptView: () => '', salesLiveView: () => '',
  render: () => { ctx.renders++; },
  scrollTo: (x, y) => { scrolls.push([x, y]); },
  document: {
    addEventListener: (t, f) => { (handlers[t] = handlers[t] || []).push(f); },
    getElementById: id => elements[id] || null,
    getElementsByTagName: () => [],
    createElement: () => ({ id: '', innerHTML: '', remove() { delete elements[this.id]; } }),
    body: { appendChild(el) { elements[el.id] = el; } }, head: { appendChild() {} }
  },
  elements
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'live.js'), 'utf8'), ctx);
vm.runInContext("liveClock = () => ({ active: true, cut: 3, frac: 0.5, label: '2:30 PM' })", ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'am.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
// rows: [day, store, brand, type, region, source, session, hour, net_paise, gross_paise, disc_paise, orders]
const HOURLY = [
  [1000, 0, 0, 0, 0, 0, 0, 0, 10000, 11000, 1000, 10], [1000, 0, 0, 0, 0, 0, 0, 1, 5000, 5500, 500, 5],
  [1000, 0, 1, 0, 0, 1, 0, 2, 3000, 3300, 300, 3], [1000, 0, 0, 0, 0, 0, 0, 3, 99999, 100000, 0, 99],
  [1000, 1, 0, 0, 0, 0, 0, 0, 8000, 8800, 800, 8], [1000, 2, 1, 0, 0, 0, 0, 1, 4000, 4400, 400, 4],
  [993, 0, 0, 0, 0, 0, 0, 0, 8000, 8800, 800, 8], [993, 0, 0, 0, 0, 0, 0, 1, 4000, 4400, 400, 4],
  [993, 0, 1, 0, 0, 1, 0, 2, 3000, 3300, 300, 3], [993, 1, 0, 0, 0, 0, 0, 0, 9000, 9900, 900, 9],
  [993, 2, 1, 0, 0, 0, 0, 1, 2000, 2200, 200, 2],
  [986, 0, 0, 0, 0, 0, 0, 0, 6000, 6600, 600, 6], [986, 1, 0, 0, 0, 0, 0, 0, 4000, 4400, 400, 4]
];
run(`HOURLY = ${JSON.stringify(HOURLY)}`);
const clickOn = (sel, id) => (handlers.click || []).forEach(f => f({ target: { closest: s => (s === sel ? { getAttribute: () => id } : null) } }));

// 1. collapsed: the area managers only
let html = run('amLiveBlock()');
check('the area managers are listed, collapsed', html.includes('data-live-am="1"') && html.includes('Reazul') && !html.includes('data-live-store'));
check('the area manager table has L2W columns, and Reazul L2W is 100 with +160.0%', (run('amLiveBlock()').includes('<th>L2W net</th>') && run('amLiveBlock()').includes('<th>L2W %</th>') && run('amLiveBlock()').includes('160.0%')));
check('the total today is the complete hours only (300, not 1,300)', html.includes('<td>300</td>') && !html.includes('1,300'));
// 2. click an area manager: its stores appear
ctx.scrollY = 1240;
clickOn('[data-live-am]', '1');
html = run('amLiveBlock()');
check('a click opens the area manager to its stores', html.includes('data-live-store="0"') && html.includes('data-live-store="1"') && !html.includes('data-live-store="2"'));
check('the page keeps its scroll position when the manager opens', scrolls.length === 1 && scrolls[0][1] === 1240, JSON.stringify(scrolls));
// 3. click a store: its table opens right under that store row, in place
scrolls.length = 0;
ctx.scrollY = 2100;
clickOn('[data-live-store]', '0');
html = run('amLiveBlock()');
const iStore0 = html.indexOf('data-live-store="0"'), iDetail = html.indexOf('live-detail'), iStore1 = html.indexOf('data-live-store="1"');
check('the store table opens directly under its store (between it and the next store)', iStore0 > -1 && iDetail > iStore0 && iDetail < iStore1, `${iStore0} ${iDetail} ${iStore1}`);
check('the store table shows the brand and source figures (Frozen Bottle on Swiggy: 150, +25.0%)', html.includes('Yelahanka: by brand and source') && html.includes('150<br>') && html.includes('25.0%'));
check('the page keeps its scroll position when the store table opens', scrolls.length === 1 && scrolls[0][1] === 2100, JSON.stringify(scrolls));
check('nothing opens at the top of the page (no overlay)', elements['live-overlay'] === undefined);
// 4. click the same store: its table closes
clickOn('[data-live-store]', '0');
check('a second click on the store closes its table', !run('amLiveBlock()').includes('live-detail') && !run('AM_LIVE.stores.has(0)'));
// 5. open the store again, and close it with its Close button
clickOn('[data-live-store]', '0');
clickOn('[data-live-close]', '0');
check('the Close button closes the store table', !run('amLiveBlock()').includes('live-detail'));
// 6. the brand filter applies to the table and to the rows
run('S.brand = 0');
html = run('amLiveBlock()');
check('the brand filter removes the stores with no sales for that brand', !html.includes('Akash'));
run("S.brand = 'all'");
// 7. a second click on the area manager closes it
clickOn('[data-live-am]', '1');
check('a second click on the area manager closes it', !run('amLiveBlock()').includes('data-live-store'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
