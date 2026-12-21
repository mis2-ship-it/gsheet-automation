// Live tab KPI cards: net, orders, average order and discount against last week's same hours. Figures from the page's
// own example: net ₹3,28,678 against ₹3,60,316, orders 1293 against 1840, discount 33.5% against 40.2%.
// Run from the repo root: node tests/test_live_kpi.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error,
  salesLiveView: () => '',
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  blankA: () => ({ net: 0, gross: 0, disc: 0, orders: 0, netIn: 0 }),
  nameOf: () => '', escA: s => String(s),
  dlt: (g, unit, brackets) => `${brackets ? '(' : ''}${g < 0 ? '▼' : '▲'} ${Math.abs(g).toFixed(1)}${unit}${brackets ? ')' : ''}`,
  num: x => Math.round(x).toLocaleString('en-IN'),
  M: { stores: [] }, STORE_ROWS: new Map(), HOURLY: [],
  document: { addEventListener() {}, getElementById() { return null; }, createElement() { return { textContent: '', id: '' }; }, head: { appendChild() {} } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'live-insights.js'), 'utf8'), ctx);
const { liKpi } = ctx.FB_LIVE_RCA;
const h = liKpi({ net: 32867800, orders: 1293 }, { net: 36031600, orders: 1840 }, { discPct: 33.5 }, { discPct: 40.2 });
check('four KPI cards', (h.match(/class="li-kpi"/g) || []).length === 4);
check('net sales card: ₹3,28,678 and down 8.8% on last week', h.includes('₹3,28,678') && h.includes('(▼ 8.8%)'));
check('orders card: 1,293 and down 29.7%', h.includes('1,293') && h.includes('(▼ 29.7%)'));
check('average order card: ₹254 and up 29.8%', h.includes('₹254') && h.includes('(▲ 29.8%)'));
check('discount card: 33.5% and down 6.7 pts', h.includes('33.5%') && h.includes('▼ 6.7 pts'));
check('the cards come first in the Live tab', h.startsWith('<div class="li-kpis">'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
