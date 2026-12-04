// The rating feedback: the top 5 and bottom 5 categories with their contribution to the rated orders, the category "0" shown as
// Unassigned, the products with the category underneath, the complaints, the loading and missing-file messages, and the Rating
// tab block (Google has none). Hand-worked figures. Run from the repo root: node tests/test_rating_feedback.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const tick = () => new Promise(r => setTimeout(r, 0));
const RI = { built: 'test', platforms: ['Swiggy', 'Zomato'], months: { '2026-11': {
  categories: [{ name: 'Cold Coffee', rated: 40, avg: 4.2, pos: 30, neg: 4 }, { name: 'Shakes', rated: 20, avg: 4.5, pos: 17, neg: 1 },
               { name: 'Sundaes', rated: 15, avg: 3.9, pos: 10, neg: 3 }, { name: 'Coffee', rated: 10, avg: 4.0, pos: 7, neg: 1 },
               { name: 'Bakery', rated: 8, avg: 3.5, pos: 4, neg: 2 }, { name: 'Waffles', rated: 5, avg: 3.0, pos: 2, neg: 2 },
               { name: '0', rated: 2, avg: 2.0, pos: 0, neg: 2 }],
  items: [{ name: 'Belgian Shake', category: 'Shakes', rated: 12, avg: 4.8, pos: 11, neg: 0, positive: ['Loved it', 'Thick and rich'], negative: [] },
          { name: 'Cookie', category: 'Bakery', rated: 6, avg: 2.5, pos: 1, neg: 3, positive: ['Good'], negative: ['Dry'] },
          { name: 'Tiny', category: '0', rated: 6, avg: 5.0, pos: 6, neg: 0, positive: [], negative: [] }],
  complaints: [{ name: 'Wrong Item', count: 4, sample: ['Got the wrong flavour'] }, { name: 'Quantity Issue', count: 9, sample: ['Less quantity'] }] } } };
let RMODE = 'ok';
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise,
  M: { has_ratings: true, platforms: ['Swiggy', 'Zomato', 'Google'] }, RM: { a: 22, b: 10 },
  render: () => {}, ratingView: p => 'BASE:' + p,
  loadGz: () => (RMODE === 'ok' ? Promise.resolve(RI) : Promise.reject(new Error('Failed to fetch')))
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'rating-feedback.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const RF = ctx.window.FB_RF;
const count = (h, s) => h.split(s).length - 1;
const between = (h, a, b) => h.slice(h.indexOf(a), h.indexOf(b, h.indexOf(a) + 1));

(async () => {
  check('the clean rule: "0" and blank are Unassigned; names are trimmed', RF.clean('0') === 'Unassigned' && RF.clean('  ') === 'Unassigned' && RF.clean(' Shakes ') === 'Shakes');
  const first = RF.section(22);
  check('while the file loads, the section says so', first.includes('Loading the rating feedback'));
  await tick();
  const html = RF.section(22);
  check('the section has the four blocks', html.includes('Top 5 categories by rated orders') && html.includes('Bottom 5 categories by rated orders') &&
    html.includes('Top positive feedback by product') && html.includes('Bottom negative feedback by complaint'));
  check('the top categories: exactly five', count(html, 'class="rf-top"') === 5);
  check('the bottom categories: exactly five', count(html, 'class="rf-bottom"') === 5);
  check('Cold Coffee is 40.0% of the rated orders (40 of 100)', between(html, 'rf-top', '</tr>').includes('40.0%') || html.includes('Cold Coffee</td><td>40</td><td>40.0%</td>'));
  const bottom = between(html, 'Bottom 5 categories', 'Top positive feedback');
  check('the bottom list has the fewest rated orders first: Unassigned (2) before Waffles (5)', bottom.indexOf('Unassigned') > -1 && bottom.indexOf('Unassigned') < bottom.indexOf('Waffles'));
  check('Unassigned is 2.0% of the rated orders', bottom.includes('Unassigned</td><td>2</td><td>2.0%</td>'));
  check('the product card shows the category underneath', html.includes('Belgian Shake<div class="muted" style="font-size:12px">Shakes</div>'));
  check('Belgian Shake is 91.7% positive', html.includes('91.7%'));
  check('a product with the category "0" shows Unassigned, not 0', html.includes('Tiny<div class="muted" style="font-size:12px">Unassigned</div>') && !html.includes('>0</div>'));
  check('complaints are ordered by orders: Quantity Issue (9) before Wrong Item (4)', html.indexOf('Quantity Issue') > -1 && html.indexOf('Quantity Issue') < html.indexOf('Wrong Item'));

  check('the Rating tab: Google has no product block', ctx.ratingView('Google').includes('not shown for Google'));
  const sw = ctx.ratingView('Swiggy');
  check('the Rating tab: the base is kept and the feedback block is added under it', sw.startsWith('BASE:Swiggy') && sw.includes('Product and category feedback') && sw.includes('Top 5 categories'));

  RMODE = 'fail';
  RF.RF.loaded = false; RF.RF.loading = false; RF.RF.error = null; RF.RF.data = null;
  RF.load();
  await tick();
  check('a file that cannot be read says so, and does not crash', RF.section(22).includes('not in this site yet') && RF.section(22).includes('Failed to fetch'));

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
