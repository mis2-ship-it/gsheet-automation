// Live tab: the hour filter, the channel table (which one dropped), and the store performance table placed after the
// By area manager section. Hand-worked rows in paise. Run from the repo root: node tests/test_live_hour.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 180) + ']' : '')); };
const D = 800, LW = 793, CUT = 6;
// [day, store, brand, type, region, source, session, hour, net, gross, disc, orders]; source 1 Swiggy, 2 Zomato, 3 Ownly
const HOURLY = [
  [D, 1, 1, 0, 1, 1, 0, 1, 1000000, 1000000, 0, 1],   // Koramangala, Swiggy, 10 AM ₹10,000
  [D, 1, 1, 0, 1, 2, 0, 2, 300000, 300000, 0, 1],     // Koramangala, Zomato, 11 AM ₹3,000
  [D, 2, 1, 0, 2, 1, 0, 1, 500000, 500000, 0, 1],     // Virar, Swiggy, 10 AM ₹5,000
  [D, 2, 1, 0, 2, 1, 0, 4, 999999, 999999, 0, 1],     // Virar, Swiggy, 2 PM ₹9,999.99
  [LW, 1, 1, 0, 1, 1, 0, 1, 1400000, 1400000, 0, 1],  // last week: Koramangala Swiggy 10 AM ₹14,000
  [LW, 1, 1, 0, 1, 3, 0, 1, 200000, 200000, 0, 1],    // last week: Koramangala Ownly 10 AM ₹2,000
  [LW, 2, 1, 0, 2, 1, 0, 1, 450000, 450000, 0, 1],    // last week: Virar Swiggy 10 AM ₹4,500
  [LW, 3, 1, 0, 3, 3, 0, 1, 300000, 300000, 0, 1]     // last week: Mulund Ownly 10 AM ₹3,000, and no sales today
];
const handlers = [];
let renders = 0;
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, isFinite,
  salesLiveView: () => '', S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  M: { stores: [{ i: 1, name: 'Koramangala', a: 0 }, { i: 2, name: 'Virar', a: 1 }, { i: 3, name: 'Mulund', a: 0 }], ams: ['Reazul', 'Jitendra'], has_live: true },
  HOURLY, DAY_HOURS: 16,
  nameOf: (pos, k) => (pos === 5 ? { 1: 'Swiggy', 2: 'Zomato', 3: 'Ownly' } : {})[k] || '?',
  escA: s => String(s), num: x => Math.round(x).toLocaleString('en-IN'),
  dlt: (g, unit, br) => `${br ? '(' : ''}${g < 0 ? '▼' : '▲'} ${Math.abs(g).toFixed(1)}${unit}${br ? ')' : ''}`,
  render: () => { renders++; },
  document: { addEventListener: (type, fn) => handlers.push([type, fn]), getElementById: () => null, createElement: () => ({}), head: { appendChild() {} } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'live-insights.js'), 'utf8'), ctx);
const X = ctx.FB_LIVE_RCA;

// the hour filter
X.setHour(null);
let sel = X.hourSelect(CUT);
check('hour filter: "All hours so far" is the first choice, and the list has an id', sel.includes('All hours so far') && sel.includes('id="li-hour"'));
X.setHour(1);
sel = X.hourSelect(CUT);
check('hour filter: 10 AM is selected when chosen', sel.includes('<option value="1" selected>10 AM</option>'), sel.slice(0, 200));
check('hour filter: the current hour is marked in progress', sel.includes('3 PM (in progress)'));

// the channel table
X.setHour(null);
let ch = X.channelBlock(D, CUT, null);
check('channels, all hours: Ownly had sales last week and none today, so it says "No sales today"', ch.includes('Ownly') && ch.includes('No sales today'));
check('channels, all hours: Swiggy is up (the 2 PM sale is in it)', /Swiggy[\s\S]*?Up/.test(ch));
ch = X.channelBlock(D, CUT, 1);
check('channels, 10 AM: Swiggy dropped by ₹3,500 against last week', ch.includes('Dropped') && ch.includes('−₹3,500'), ch.slice(0, 120));
check('channels, 10 AM: Zomato (no sale at 10 AM) is not in the table', !ch.includes('Zomato'));
check('channels, 10 AM: Ownly is "No sales today"', /Ownly[\s\S]*?No sales today/.test(ch) && ch.includes('Ownly'));
check('the channel table has its heading for the hour', ch.includes('Channels: which one dropped, 10 AM'));

// the store performance table
let st = X.storeBlock(D, CUT, null);
check('stores, all hours: Virar (₹14,999.99) is listed before Koramangala (₹13,000)', st.indexOf('Virar') > 0 && st.indexOf('Virar') < st.indexOf('Koramangala'));
check('stores: each store shows its area manager', st.includes('Jitendra') && st.includes('Reazul'));
st = X.storeBlock(D, CUT, 1);
check('stores, 10 AM: Koramangala ₹10,000 against ₹16,000 last week (▼ 37.5%)', st.includes('₹10,000') && st.includes('₹16,000') && st.includes('(▼ 37.5%)'), st.slice(0, 160));
check('stores, 10 AM: Koramangala is listed before Virar (biggest first)', st.indexOf('Koramangala') < st.indexOf('Virar'));
check('stores, 10 AM: Mulund (₹3,000 last week, nothing today) is marked Zero sales, last', st.includes('color:var(--down)">Zero sales</span>') && st.indexOf('Mulund') > st.indexOf('Virar'));
check('stores: the heading names the hour', st.includes('<h2>Store performance, 10 AM</h2>'));

// placement after the By area manager section
const html = '<section class="block"><h2>Sales</h2></section><section class="block"><h2>By area manager</h2><table></table></section><section class="block"><h2>Monthly</h2></section>';
const placed = X.placeAfterAm(html, '<section>STORES</section>');
check('the store table goes straight after the By area manager section', placed.indexOf('STORES') > placed.indexOf('By area manager') && placed.indexOf('STORES') < placed.indexOf('Monthly'));
check('with no area manager section, the store table is added at the end', X.placeAfterAm('<p>x</p>', 'STORES') === '<p>x</p>STORES');

// the hour change: choosing an hour sets it and re-draws the tab
const change = handlers.find(h => h[0] === 'change')[1];
change({ target: { id: 'li-hour', value: '2' } });
check('choosing 11 AM in the list sets the hour and re-draws', X.getHour() === 2 && renders === 1, 'hour ' + X.getHour() + ', renders ' + renders);
change({ target: { id: 'other', value: '5' } });
check('another control changing does not touch the hour', X.getHour() === 2 && renders === 1);
change({ target: { id: 'li-hour', value: '' } });
check('choosing "All hours so far" clears the hour', X.getHour() === null);
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
