// The Live area manager table: an area manager opens to its stores; a store opens its brand-by-source window.
// Run from the repo root: node tests/test_live_am.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const SITE = path.join(__dirname, '..', 'site');
const handlers = {}, elements = {};
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error,
  renders: 0,
  M: { stores: [{ i: 0, name: 'Yelahanka', a: 1 }, { i: 1, name: 'Nagavara', a: 1 }, { i: 2, name: 'Koramangala', a: 2 }],
       ams: { 1: 'Reazul', 2: 'Akash' }, brands: ['Frozen Bottle', 'Boba Bar'], sources: ['Swiggy', 'In Store'],
       has_live: true, live_day: 1000 },
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  EMPTY_A: { net: 0, gross: 0, disc: 0, orders: 0, netIn: 0 },
  num: v => Math.round(v).toLocaleString('en-IN'),
  // the page's helpers: money is in paise in the rows, shown in rupees
  metrics: a => ({ net: a.net / 100, txn: a.orders, discPct: a.gross ? (a.disc / a.gross) * 100 : 0 }),
  rel: (x, y) => (y ? (x / y - 1) * 100 : 0),
  dlt: (v, suffix) => `${v.toFixed(1)}${suffix}`,
  pts: (a, b) => a - b,
  liveClock: () => ({ active: true, cut: 3, frac: 0.5, label: '2:30 PM' }),
  salesPeriodView: () => '', spikeBlock: () => '', ratingView: () => '', kptView: () => '',
  render: () => { ctx.renders++; },
  document: {
    addEventListener: (t, f) => { (handlers[t] = handlers[t] || []).push(f); },
    getElementById: id => elements[id] || null,
    createElement: () => ({ id: '', innerHTML: '', remove() { delete elements[this.id]; } }),
    body: { appendChild(el) { elements[el.id] = el; } }
  },
  elements
};
vm.createContext(ctx);
const run = s => vm.runInContext(s, ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'live.js'), 'utf8'), ctx);
// live.js has its own clock; the test uses a fixed one: 3 complete hours (9 AM to 12 PM), in progress 12 PM
vm.runInContext("liveClock = () => ({ active: true, cut: 3, frac: 0.5, label: '2:30 PM' })", ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'am.js'), 'utf8'), ctx);
// Rows: [day, store, brand, type, region, source, session, hour, net_paise, gross_paise, disc_paise, orders]
// today = 1000, last week = 993; the complete hours are 0, 1 and 2 (cut 3). The hour 3 row must not count.
const HOURLY = [
  [1000, 0, 0, 0, 0, 0, 0, 0, 10000, 11000, 1000, 10], [1000, 0, 0, 0, 0, 0, 0, 1, 5000, 5500, 500, 5],
  [1000, 0, 1, 0, 0, 1, 0, 2, 3000, 3300, 300, 3], [1000, 0, 0, 0, 0, 0, 0, 3, 99999, 100000, 0, 99],
  [1000, 1, 0, 0, 0, 0, 0, 0, 8000, 8800, 800, 8], [1000, 2, 1, 0, 0, 0, 0, 1, 4000, 4400, 400, 4],
  [993, 0, 0, 0, 0, 0, 0, 0, 8000, 8800, 800, 8], [993, 0, 0, 0, 0, 0, 0, 1, 4000, 4400, 400, 4],
  [993, 0, 1, 0, 0, 1, 0, 2, 3000, 3300, 300, 3], [993, 1, 0, 0, 0, 0, 0, 0, 9000, 9900, 900, 9],
  [993, 2, 1, 0, 0, 0, 0, 1, 2000, 2200, 200, 2]
];
run(`HOURLY = ${JSON.stringify(HOURLY)}`);
const clickOn = (sel, id) => (handlers.click || []).forEach(f => f({ target: { closest: s => (s === sel ? { getAttribute: () => id } : null) } }));

// 1. collapsed: the area managers, no stores
let html = run('amLiveBlock()');
check('the area managers are listed, collapsed', html.includes('data-live-am="1"') && html.includes('Reazul') && !html.includes('data-live-store'));
check('the total today is the complete hours only (300, not 1,300)', html.includes('<td>300</td>') && !html.includes('1,300'), html.match(/<td>\d[\d,]*<\/td>/g) ? '' : '');
// 2. click an area manager: its stores appear
clickOn('[data-live-am]', '1');
html = run('amLiveBlock()');
check('a click opens the area manager to its stores', html.includes('data-live-store="0"') && html.includes('data-live-store="1"') && !html.includes('data-live-store="2"'));
check('Reazul today = 260 and last week = 240', html.includes('<td>260</td>') && html.includes('<td>240</td>'));
// 3. click a store: the brand-by-source window
clickOn('[data-live-store]', '0');
check('a store click sets the store', run('AM_LIVE.store') === 0);
run('liveStoreOverlay()');
const win = elements['live-overlay'] ? elements['live-overlay'].innerHTML : '';
check('the window is titled with the store', win.includes('Yelahanka: by brand and source'));
check('Frozen Bottle on Swiggy: 150 today, 25.0% growth', win.includes('150<br>') && win.includes('25.0%'));
check('Boba Bar on In Store (Offline): 30 today, 0.0% growth', win.includes('30<br>') && win.includes('0.0%'));
check('the window has Offline and Swiggy columns', win.includes('>Offline<') && win.includes('>Swiggy<'));
// 4. close the window
clickOn('[data-live-close]', null);
check('a close click clears the store', run('AM_LIVE.store') === null);
run('liveStoreOverlay()');
check('the window is removed when closed', !elements['live-overlay']);
// 5. the brand filter applies to the table and the window
run('S.brand = 0');
html = run('amLiveBlock()');
check('the brand filter removes the stores with no sales for that brand', !html.includes('Akash'), 'Akash has only a Boba Bar store');
run("S.brand = 'all'");
// 6. a second click closes the area manager
clickOn('[data-live-am]', '1');
check('a second click closes the area manager', !run('amLiveBlock()').includes('data-live-store'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
