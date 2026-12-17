// City tables: the store city file, the Daily tab's sales by city, the Product Level matrix by city (net sales, orders, qty,
// discount, Dis %), and the city block placed after the region section. Hand-worked figures.
// Run from the repo root: node tests/test_city_pages.js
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
  PERIOD: { kind: 'daily', key: K }, ROLL: { rows: [] }, STORE_ROWS: new Map(),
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

  // the city block goes right after the region section, not at the bottom
  const page = '<section class="block"><h2>Brand performance</h2>B</section><section class="block"><h2>Region performance</h2>R</section>' +
               '<section class="block"><h2>Source performance</h2>S</section>';
  const placed = run(`FB_CITY.placeAfterRegion(${JSON.stringify(page)}, '<section>CITY</section>')`);
  check('the city block sits right after the region section', placed.indexOf('CITY') > placed.indexOf('Region performance') && placed.indexOf('CITY') < placed.indexOf('Source performance'));
  check('a tab with no region section gets the city block at the bottom', run(`FB_CITY.placeAfterRegion('<p>x</p>', 'CITY')`) === '<p>x</p>CITY');

  // Daily: sales by city for 9 Dec against 2 Dec
  const daily = run("salesPeriodView('daily')");
  const sect = daily.slice(daily.indexOf('<h2>Sales by city</h2>'));
  const beng = rowOf(sect, 'Bengaluru'), mum = rowOf(sect, 'Mumbai'), coi = rowOf(sect, 'Coimbatore'), unm = rowOf(sect, 'Unmapped'), tot = rowOf(sect, 'Total');
  check('Daily, Bengaluru: ₹50,000, up 25.0%, 20 orders, 9.1% discount, AOV ₹2,500', beng.includes('₹50,000') && beng.includes('25.0%') && beng.includes('<td>20</td>') && beng.includes('9.1%') && beng.includes('₹2,500'), beng);
  check('Daily, Mumbai: ₹30,000, flat (0.0%)', mum.includes('₹30,000') && mum.includes('0.0%'), mum);
  check('Daily, Coimbatore: ₹10,000, no sales last week', coi.includes('₹10,000') && coi.includes('—'), coi);
  check('Daily, Unmapped: ₹5,000 is kept', unm.includes('₹5,000'), unm);
  check('Daily, total: ₹95,000, up 35.7%, 38 orders, 7.8% discount', tot.includes('₹95,000') && tot.includes('35.7%') && tot.includes('<td>38</td>') && tot.includes('7.8%'), tot);
  ctx.S.store = '0';
  const os = run("salesPeriodView('daily')").slice(0);
  const oneCity = os.slice(os.indexOf('<h2>Sales by city</h2>'));
  check('Daily, store filter: only Koramangala (Bengaluru) is left', rowOf(oneCity, 'Bengaluru').includes('₹50,000') && !oneCity.includes('>Mumbai<'));
  ctx.S.store = 'all';

  // Product Level: a category and a measure, the cities down the side, the dates across the top
  ctx.FB_PRODUCT.PL.rows = [
    { day: K, branch: 'Koramangala', cat: 'Shakes', net: 2000, orders: 3, qty: 4, gross: 2200, disc: 200 },
    { day: K, branch: 'Lokhandwala', cat: 'Shakes', net: 1000, orders: 2, qty: 2, gross: 1000, disc: 0 },
    { day: KM1, branch: 'Race Course Road', cat: 'Shakes', net: 500, orders: 1, qty: 1, gross: 550, disc: 50 },
    { day: K, branch: 'Koramangala', cat: 'Bakery', net: 700, orders: 4, qty: 9, gross: 800, disc: 100 }];
  fire({ dataset: { pcCat: '' }, value: 'Shakes' });
  fire({ dataset: { pcDays: '' }, value: '2' });
  const measure = m => { fire({ dataset: { pcMetric: '' }, value: m }); const h = run("salesPeriodView('product')"); return h.slice(h.indexOf('<h2>Day-wise by city</h2>')); };

  const pn = measure('net');
  const pb = rowOf(pn, 'Bengaluru'), pmu = rowOf(pn, 'Mumbai'), pco = rowOf(pn, 'Coimbatore'), ptn = rowOf(pn, 'Total');
  check('net: Bengaluru 2,000 on 9 Dec, Mumbai 1,000, Coimbatore 500 on 8 Dec', pb.includes('2,000') && pmu.includes('1,000') && pco.includes('500'), pb + pmu + pco);
  check('net: total 500, 3,000 and 3,500 (Bakery not counted)', ptn.includes('500') && ptn.includes('3,000') && ptn.includes('<b>3,500</b>'), ptn);

  const pq = measure('qty');
  check('qty: 9 Dec 6, 8 Dec 1, 7 in all', rowOf(pq, 'Total').includes('<td>6</td>') && rowOf(pq, 'Total').includes('<td>1</td>') && rowOf(pq, 'Total').includes('<b>7</b>'), rowOf(pq, 'Total'));

  const pd = measure('disc');
  check('discount: 9 Dec ₹200, 8 Dec ₹50, ₹250 in all', rowOf(pd, 'Total').includes('<td>200</td>') && rowOf(pd, 'Total').includes('<td>50</td>') && rowOf(pd, 'Total').includes('<b>250</b>'), rowOf(pd, 'Total'));

  const pp = measure('discpct');
  const ppTot = rowOf(pp, 'Total');
  check('Dis %: 9 Dec 6.3% (200 of 3,200), 8 Dec 9.1% (50 of 550), 6.7% in all (250 of 3,750)', ppTot.includes('6.3%') && ppTot.includes('9.1%') && ppTot.includes('6.7%'), ppTot);
  check('Dis %: Bengaluru 9.1% (200 of 2,200)', rowOf(pp, 'Bengaluru').includes('9.1%'), rowOf(pp, 'Bengaluru'));

  const po = measure('orders');
  check('orders: 9 Dec 5 (3 + 2), 8 Dec 1, 6 in all', rowOf(po, 'Total').includes('<td>5</td>') && rowOf(po, 'Total').includes('<td>1</td>') && rowOf(po, 'Total').includes('<b>6</b>'), rowOf(po, 'Total'));

  fire({ dataset: { pcCat: '' }, value: 'Nothing' });
  check('a category with no sales says so', run("salesPeriodView('product')").includes('No sales for this category in these days.'));

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
