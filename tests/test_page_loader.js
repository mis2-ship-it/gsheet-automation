// am.js loads the tab scripts that the page does not list, each once (cancel.js, product.js, target.js and live-insights.js).
// Run from the repo root: node tests/test_page_loader.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const am = fs.readFileSync(path.join(__dirname, '..', 'site', 'am.js'), 'utf8');
function load(listed) {
  const appended = [], created = [];
  const ctx = { console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise,
    salesPeriodView: () => '', spikeBlock: () => '', ratingView: () => '', kptView: () => '', salesLiveView: () => '',
    render: () => {}, M: { stores: [], ams: {} }, S: {},
    document: {
      addEventListener: () => {},
      getElementsByTagName: () => listed.map(src => ({ getAttribute: () => src })),
      head: { appendChild: el => appended.push(el.src) },
      createElement: () => { const el = { src: '', async: true, onload: null }; created.push(el); return el; }
    } };
  ctx.window = ctx;
  vm.createContext(ctx);
  vm.runInContext(am, ctx);
  return { appended, created };
}
const four = ['cancel.js', 'product.js', 'target.js', 'live-insights.js'];
const none = load(['am.js']);
check('a page that lists none of the tab scripts gets all four, in order', JSON.stringify(none.appended) === JSON.stringify(four), none.appended.join(','));
check('the scripts are added in order (async off, so the wrappers stack in order)', none.created.every(e => e.async === false));
const some = load(['am.js', 'https://x.example/site/cancel.js']);
check('a script the page already lists is not added again', JSON.stringify(some.appended) === JSON.stringify(['product.js', 'target.js', 'live-insights.js']), some.appended.join(','));
const three = load(['cancel.js', 'product.js', 'target.js']);
check('a page that lists the three tab scripts adds only the insights script', JSON.stringify(three.appended) === JSON.stringify(['live-insights.js']), three.appended.join(','));
const all = load(['cancel.js', 'product.js', 'target.js', 'live-insights.js']);
check('a page that lists all four adds nothing', all.appended.length === 0);
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
