// City tables: the store city file, the Daily tab's sales by city, and Product Level's day-wise matrix by city.
// Hand-worked figures. Run from the repo root: node tests/test_city_pages.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const tick = () => new Promise(r => setTimeout(r, 0));
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const idx = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const K = idx(2026, 12, 9), K7 = K - 7, KM1 = K - 1;
const SITE = path.join(__dirname, '..', 'site');
const handlers = [];
const CSV = 'Store Name,City\nKoramangala,Bengaluru\nLokhandwala,Mumbai\nRace Course Road,Coimbatore\n';
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, RegExp, Error, isFinite, Promise, Infinity,
  fetch: () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve(CSV) }),
  salesPeriodView: kind => 'BASE:' + kind, render: () => {}, setPeriodBar: () => {},
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  M: { sources: ['In Store', 'Swiggy'], regions: ['KA', 'TN'], sessions: ['Lunch', 'Dinner'], brands: ['Frozen Bottle'], last_day: K,
       stores: [{ i: 0, name: 'Koramangala' }, { i: 1, name: 'Lokhandwala' }, { i: 2, name: 'Race Course Road' }, { i: 3, name: 'Unknown Store' }] },
  PERIOD: { kind: 'daily', key: K }, ROLL: { rows: [] },
  STORE_ROWS: new Map(),
  FB_PRODUCT: { PL: { rows: null, loading: false, error: null }, plLoad: () => {} },
  document: { addEventListener: (t, f) => { if (t === 'change') handlers.push(f); } }
};
ctx.window = ctx;
vm.createContext(ctx);
// rows: [day, store, brand, type, region, source, session, net paise, gross paise, disc paise, orders]
ctx.STORE_ROWS.set(0, [[K, 0, 0, 0, 0, 0, 0, 5000000, 5500000, 500000, 20], [K7, 0, 0, 0, 0, 0, 0, 4000000, 4400000, 400000, 16]]);
ctx.STORE_ROWS.set(1, [[K, 1, 0, 0, 0, 1, 0, 3000000, 3300000, 300000, 12], [K7, 1, 0, 0, 0, 1, 0, 3000000, 3000000, 0, 10]]);
ctx.STORE_ROWS.set(2, [[K, 2, 0, 0, 0, 0, 0, 1000000, 1000000, 0, 4]]);
ctx.STORE_ROWS.set(3, [[K, 3, 0, 0, 0, 0, 0, 500000, 500000, 0, 2]]);
vm.runInContext(fs.readFileSync(path.join(__dirname, 'fixtures', 'page_helpers.js'), 'utf8'), ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'city.js'), 'utf8'), ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'city-sales.js'), 'utf8'), ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'product-city.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const fire = o => handlers.forEach(f => f({ target: o }));
const rowOf = (s, label) => { const a = s.indexOf('<td>' + label + '</td>'); return a < 0 ? '' : s.slice(a, s.indexOf('</tr>', a)); };

(async () => {
  await tick(); await tick();
  check('the city file is read: Koramangala is Bengaluru, a store not in it is Unmapped',
    run("FB_CITY.cityOf('Koramangala')") === 'Bengaluru' && run("FB_CITY.cityOf('Unknown Store')") === 'Unmapped');
  check('the cities, sorted', JSON.stringify(run('FB_CITY.cities()')) === '["Bengaluru","Coimbatore","Mumbai"]');

  // Daily: sales by city for 9 Dec against 2 Dec
  const daily = run("salesPeriodView('daily')");
  const sect = daily.slice(daily.indexOf('<h2>Sales by city</h2>'));
  const beng = rowOf(sect, 'Bengaluru'), mum = rowOf(sect, 'Mumbai'), coi = rowOf(sect, 'Coimbatore'), unm = rowOf(sect, 'Unmapped'), tot = rowOf(sect, 'Total');
  check('Bengaluru: ₹50,000, up 25.0% on last week, 20 orders, 9.1% discount, AOV ₹2,500', beng.includes('₹50,000') && beng.includes('25.0%') && beng.includes('<td>20</td>') && beng.includes('9.1%') && beng.includes('₹2,500'), beng);
  check('Mumbai: ₹30,000, flat on last week (0.0%), 12 orders', mum.includes('₹30,000') && mum.includes('0.0%') && mum.includes('<td>12</td>'), mum);
  check('Coimbatore: ₹10,000, no sales last week so no change', coi.includes('₹10,000') && coi.includes('—'), coi);
  check('Unmapped: the store not in the city file is kept, ₹5,000', unm.includes('₹5,000'), unm);
  check('Total: ₹95,000, up 35.7% on ₹70,000, 38 orders, discount 7.8%, AOV ₹2,500', tot.includes('₹95,000') && tot.includes('35.7%') && tot.includes('<td>38</td>') && tot.includes('7.8%') && tot.includes('₹2,500'), tot);
  check('cities are ranked by net sales (Bengaluru first)', sect.indexOf('>Bengaluru<') < sect.indexOf('>Mumbai<'));

  // the page filter: one store only
  ctx.S.store = '0';
  const oneStore = run("salesPeriodView('daily')").slice(0);
  const os = oneStore.slice(oneStore.indexOf('<h2>Sales by city</h2>'));
  check('store filter: only Koramangala is left (Bengaluru), Mumbai is not shown', rowOf(os, 'Bengaluru').includes('₹50,000') && !os.includes('>Mumbai<'));
  ctx.S.store = 'all';

  // Product Level: a category, the cities in rows, the dates across the top
  ctx.FB_PRODUCT.PL.rows = [
    { day: K, branch: 'Koramangala', cat: 'Shakes', net: 2000, orders: 3 },
    { day: K, branch: 'Lokhandwala', cat: 'Shakes', net: 1000, orders: 2 },
    { day: KM1, branch: 'Race Course Road', cat: 'Shakes', net: 500, orders: 1 },
    { day: K, branch: 'Koramangala', cat: 'Bakery', net: 700, orders: 4 }];
  fire({ dataset: { pcCat: '' }, value: 'Shakes' });
  fire({ dataset: { pcDays: '' }, value: '2' });
  const prod = run("salesPeriodView('product')");
  const pm = prod.slice(prod.indexOf('<h2>Day-wise by city</h2>'));
  const pb = rowOf(pm, 'Bengaluru'), pmu = rowOf(pm, 'Mumbai'), pco = rowOf(pm, 'Coimbatore'), ptot = rowOf(pm, 'Total');
  check('Shakes, Bengaluru: nothing on 8 Dec, 2,000 on 9 Dec, 2,000 in total', pb.includes('–') && pb.includes('2,000'), pb);
  check('Shakes, Mumbai: 1,000 on 9 Dec', pmu.includes('1,000'), pmu);
  check('Shakes, Coimbatore: 500 on 8 Dec', pco.includes('500'), pco);
  check('Shakes, total: 500 on 8 Dec, 3,000 on 9 Dec (Bakery not counted), 3,500 in all', ptot.includes('500') && ptot.includes('3,000') && ptot.includes('3,500'), ptot);
  fire({ dataset: { pcMetric: '' }, value: 'orders' });
  const po = run("salesPeriodView('product')"); const pom = po.slice(po.indexOf('<h2>Day-wise by city</h2>'));
  const potot = rowOf(pom, 'Total');
  check('orders measure: 9 Dec has 5 orders (3 + 2), 8 Dec has 1, 6 in all', potot.includes('<td>5</td>') && potot.includes('<td>1</td>') && potot.includes('<b>6</b>'), potot);
  fire({ dataset: { pcCat: '' }, value: 'Nothing' });
  check('a category with no sales says so', run("salesPeriodView('product')").includes('No sales for this category in these days.'));

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
