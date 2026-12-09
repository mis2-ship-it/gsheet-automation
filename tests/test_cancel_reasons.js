// The products on cancellation, split by the reason of each cancelled order (from the orders file, joined on invoice number).
// Run from the repo root: node tests/test_cancel_reasons.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const SITE = path.join(__dirname, '..', 'site');
const handlers = {};
const K = Math.round((Date.UTC(2026, 10, 20) - Date.UTC(2025, 0, 1)) / 86400000);
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise,
  SUBS: { sales: [['daily', 'Daily']] }, render: () => {}, setPeriodBar: () => {}, salesPeriodView: () => 'BASE',
  M: { brands: ['Frozen Bottle', 'Boba Bar'], regions: ['KA', 'TN'], sources: ['Swiggy', 'In Store'], storeTypes: ['COCO', 'FOFO'],
       stores: [{ i: 0, name: 'Yelahanka', a: 1 }, { i: 1, name: 'Nagavara', a: 1 }, { i: 2, name: 'Vellore', a: 2 }],
       ams: { 1: 'Reazul', 2: 'Akash' }, last_day: K },
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  STORE_ROWS: new Map(), PERIOD: { kind: 'daily', key: K },
  document: { addEventListener: (t, f) => { (handlers[t] = handlers[t] || []).push(f); } }
};
ctx.window = ctx;
vm.createContext(ctx);
const page = fs.readFileSync(path.join(SITE, 'index.html'), 'utf8');
vm.runInContext(page.match(/function salesPass\(r\) \{[\s\S]*?\n\}/)[0], ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'cancel.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_CANCEL;
const d = '2026-11-20';
const it = (inv, branch, listed, name, cat, net) => ({ Date: d, 'Invoice No': inv, Branch: branch, 'Brand Name': 'Frozen Bottle', Region: 'KA',
  Source: 'Swiggy', 'Store Type': 'COCO', Listed: listed, 'Item Name': name, Category: cat, 'Item Net': String(net), Line: '1' });
const ord = (inv, branch, bucket, listed) => ({ Date: d, 'Invoice No': inv, Branch: branch, 'Brand Name': 'Frozen Bottle', Region: 'KA',
  Source: 'Swiggy', 'Store Type': 'COCO', Bucket: bucket, Listed: listed });
FB.setItems([it('A1', 'Yelahanka', 'Yes', 'Belgian Shake', 'Shakes', 380), it('A1', 'Yelahanka', 'Yes', 'Cookie', 'Bakery', 50),
             it('A2', 'Nagavara', 'No', 'Belgian Shake', 'Shakes', 190), it('A4', 'Vellore', 'No', 'Mango Shake', 'Shakes', 200)]);
FB.setRows([ord('A1', 'Yelahanka', 'Closed in hours', 'Yes'), ord('A2', 'Nagavara', 'Item OOS', 'No'), ord('A4', 'Vellore', 'Others', 'No')]);

const cats = FB.cxProducts(K);
const shakes = cats.find(c => c.label === 'Shakes'), bakery = cats.find(c => c.label === 'Bakery');
check('Shakes: 3 orders, split one each: Closed in hours, Item OOS, Others', shakes.orders === 3 && shakes.by['Closed in hours'] === 1 && shakes.by['Item OOS'] === 1 && shakes.by['Others'] === 1,
      JSON.stringify(shakes.by));
const bel = shakes.items.filter(x => x.label.startsWith('Belgian Shake ('));
const belY = bel.find(x => x.label === 'Belgian Shake (Yelahanka)'), belN = bel.find(x => x.label === 'Belgian Shake (Nagavara)');
check('Belgian Shake by branch: Yelahanka 1 order closed in hours, Nagavara 1 order out of stock', bel.length === 2 && belY && belN && belY.orders === 1 && belY.by['Closed in hours'] === 1 && belN.orders === 1 && belN.by['Item OOS'] === 1, JSON.stringify(bel.map(x => [x.label, x.by])));
check('the reasons add up to the orders for every row', [shakes, bakery, ...shakes.items, ...bakery.items].every(g => Object.values(g.by).reduce((a, b) => a + b, 0) === g.orders));
check('Bakery: Cookie is one order, closed in hours', bakery.orders === 1 && bakery.by['Closed in hours'] === 1);

// an order that is not in the orders file takes the Listed flag as its reason
FB.setRows([]);
const fallback = FB.cxProducts(K).find(c => c.label === 'Shakes');
check('without the orders file, Listed orders are "(listed)" and the others "Others"', fallback.by['(listed)'] === 1 && fallback.by['Others'] === 2, JSON.stringify(fallback.by));
FB.setRows([ord('A1', 'Yelahanka', 'Closed in hours', 'Yes'), ord('A2', 'Nagavara', 'Item OOS', 'No'), ord('A4', 'Vellore', 'Others', 'No')]);

// the table: one column for each reason, in the order of the reason table, and the figures under them
const view = run('FB_CANCEL.cxProductsSection(' + K + ')');
check('the header has a column for each reason: Out of stock, Restaurant closed, Other reasons', view.includes('<th>Out of stock</th><th>Restaurant closed</th><th>Other reasons</th>'));
check('the old RDC and Other columns are gone', !view.includes('Cancel (RDC)') && !view.includes('<th>Other</th>'));
check('Shakes row: 3 orders, 1 out of stock, 1 restaurant closed, 1 other, 770 net', view.includes('<td>3</td><td>1</td><td>1</td><td>1</td><td>770</td>'));
check('the item rows are hidden until the category is opened', !view.includes('Belgian Shake'));
run("FB_CANCEL.CX.openCat.add('Shakes')");
const open = run('FB_CANCEL.cxProductsSection(' + K + ')');
check('opened, the Belgian Shake rows show their branch in brackets', open.includes('Belgian Shake (Yelahanka)') && open.includes('Belgian Shake (Nagavara)'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
