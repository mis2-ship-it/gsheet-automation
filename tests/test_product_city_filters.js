// Product Level, day-wise by city: the matrix follows the Product Level filters (brand, region, store type, store name,
// area manager). plPass is taken from the real product.js. Hand-worked figures.
// Run from the repo root: node tests/test_product_city_filters.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const tick = () => new Promise(r => setTimeout(r, 0));
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const idx = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const K = idx(2026, 12, 9), KM1 = K - 1;
const SITE = path.join(__dirname, '..', 'site');
const CSV = 'Store Name,City\nKoramangala,Bengaluru\nLokhandwala,Mumbai\nRace Course Road,Coimbatore\n';
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, RegExp, Error, isFinite, Promise, Infinity,
  fetch: () => Promise.resolve({ ok: true, status: 200, text: () => Promise.resolve(CSV) }),
  salesPeriodView: kind => 'BASE:' + kind, render: () => {},
  PERIOD: { kind: 'daily', key: K },
  FB_PRODUCT: { PL: { rows: null, loading: false, error: null, brand: 'all', region: 'all', type: 'all', store: 'all', am: 'all' }, plLoad: () => {} },
  document: { addEventListener: () => {} }
};
ctx.window = ctx;
vm.createContext(ctx);
// the real plPass from product.js
const productSrc = fs.readFileSync(path.join(SITE, 'product.js'), 'utf8');
const fn = productSrc.match(/  function plPass\(r, s, from, to\) \{[\s\S]*?\n  \}\n/);
if (!fn) throw new Error('plPass not found in product.js');
vm.runInContext(fn[0], ctx);
ctx.FB_PRODUCT.plPass = ctx.plPass;
vm.runInContext(fs.readFileSync(path.join(SITE, 'city.js'), 'utf8'), ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'product-city.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const rowOf = (s, label) => { const a = s.indexOf('<td>' + label + '</td>'); return a < 0 ? '' : s.slice(a, s.indexOf('</tr>', a)); };
const matrix = () => { const h = run("salesPeriodView('product')"); return h.slice(h.indexOf('<h2>Day-wise by city</h2>')); };

(async () => {
  await tick(); await tick();
  ctx.FB_PRODUCT.PL.rows = [
    { day: K, branch: 'Koramangala', brand: 'Frozen Bottle', region: 'KA', type: 'COCO', am: 'Reazul', cat: 'Shakes', net: 2000, orders: 3, qty: 4, gross: 2200, disc: 200 },
    { day: K, branch: 'Lokhandwala', brand: 'Frozen Bottle', region: 'MH', type: 'FOFO', am: 'Jitendra', cat: 'Shakes', net: 1000, orders: 2, qty: 2, gross: 1000, disc: 0 },
    { day: KM1, branch: 'Race Course Road', brand: 'Frozen Bottle', region: 'TN', type: 'COCO', am: 'Akash', cat: 'Shakes', net: 500, orders: 1, qty: 1, gross: 550, disc: 50 }];
  Object.assign(ctx.FB_PRODUCT_CITY.PC, { cat: 'Shakes', days: 2, metric: 'net' });
  const PL = ctx.FB_PRODUCT.PL;

  let m = matrix();
  check('no filter: all three cities are shown, with 3,000 on 9 Dec', m.includes('>Bengaluru<') && m.includes('>Mumbai<') && m.includes('>Coimbatore<') && rowOf(m, 'Total').includes('<b>3,500</b>'), rowOf(m, 'Total'));

  PL.type = 'COCO';
  m = matrix();
  check('store type COCO: FOFO city (Mumbai) is gone, COCO cities stay', !m.includes('>Mumbai<') && m.includes('>Bengaluru<') && m.includes('>Coimbatore<'));
  check('store type COCO: total 2,000 on 9 Dec and 500 on 8 Dec', rowOf(m, 'Total').includes('2,000') && rowOf(m, 'Total').includes('500') && rowOf(m, 'Total').includes('<b>2,500</b>'), rowOf(m, 'Total'));

  PL.type = 'FOFO';
  m = matrix();
  check('store type FOFO: only Mumbai is shown, 1,000', m.includes('>Mumbai<') && !m.includes('>Bengaluru<') && rowOf(m, 'Total').includes('1,000'));
  PL.type = 'all';

  PL.region = 'KA';
  m = matrix();
  check('region KA: only Bengaluru is shown', m.includes('>Bengaluru<') && !m.includes('>Coimbatore<') && !m.includes('>Mumbai<'));
  PL.region = 'all';

  PL.store = 'Race Course Road';
  m = matrix();
  check('store name Race Course Road: only Coimbatore, with 500 on 8 Dec', m.includes('>Coimbatore<') && !m.includes('>Bengaluru<') && rowOf(m, 'Total').includes('500'), rowOf(m, 'Total'));
  PL.store = 'all';

  PL.am = 'Reazul';
  m = matrix();
  check('area manager Reazul: only Bengaluru', m.includes('>Bengaluru<') && !m.includes('>Mumbai<') && !m.includes('>Coimbatore<'));
  PL.am = 'all';

  m = matrix();
  check('filters reset: all three cities again', m.includes('>Bengaluru<') && m.includes('>Mumbai<') && m.includes('>Coimbatore<'));
  check('the note says the matrix follows the Product Level filters', m.includes('Follows the Product Level filters'));

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
