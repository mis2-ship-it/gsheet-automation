// am.js loads the extra tabs' scripts that the page does not list, each once. Run from the repo root: node tests/test_page_loader.js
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
const none = load(['am.js']);
check('a page that lists none of the tabs gets all three scripts, in order', JSON.stringify(none.appended) === '["cancel.js","product.js","target.js"]', none.appended.join(','));
check('the scripts are added in order (async off, so the wrappers stack in order)', none.created.every(e => e.async === false));
const some = load(['am.js', 'https://x.example/site/cancel.js']);
check('a script the page already lists is not added again', JSON.stringify(some.appended) === '["product.js","target.js"]', some.appended.join(','));
const all = load(['cancel.js', 'product.js', 'target.js']);
check('a page that lists all three adds nothing', all.appended.length === 0);
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
