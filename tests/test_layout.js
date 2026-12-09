// The layout: Desktop uses the full width; Mobile is a phone-width column (390px); Auto is full width on a wide screen.
// Run from the repo root: node tests/test_layout.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const src = fs.readFileSync(path.join(__dirname, '..', 'site', 'trend.js'), 'utf8');
function world({ stored = {}, wide = false } = {}) {
  const attrs = {}, styles = [], store = { ...stored };
  const documentElement = { setAttribute: (k, v) => { attrs[k] = String(v); }, getAttribute: k => (k in attrs ? attrs[k] : null) };
  const document = { documentElement, head: { appendChild: el => styles.push(el) }, getElementById: id => styles.find(s => s.id === id) || null,
    createElement: tag => ({ tagName: tag, id: '', textContent: '' }), querySelector: () => null, addEventListener: () => {} };
  const mq = q => ({ matches: q.includes('min-width: 900px') ? wide : false, addEventListener() {}, addListener() {} });
  const ctx = { console, Math, Number, String, Array, Object, Map, Set, JSON, Date, RegExp, Error, isFinite, Promise, Infinity,
    document, localStorage: { getItem: k => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); } },
    matchMedia: mq, salesPeriodView: () => 'BASE', render: () => {} };
  ctx.window = ctx;
  vm.createContext(ctx);
  vm.runInContext(src, ctx);
  return { attrs, styles, run: s => vm.runInContext(s, ctx) };
}
let w = world({ stored: { 'fb-sales-layout': 'mobile' } });
check('Mobile is chosen and remembered', w.attrs['data-layout'] === 'mobile');
w = world({ stored: { 'fb-sales-layout': 'desktop' } });
check('Desktop is chosen and remembered', w.attrs['data-layout'] === 'desktop');
w = world();
check('no choice: Auto', w.attrs['data-layout'] === 'auto');
const css = w.styles.find(s => s.id === 'chg-style').textContent;
const mobile = css.split('\n').find(l => l.startsWith('html[data-layout="mobile"] .app'));
const desktop = css.split('\n').find(l => l.startsWith('html[data-layout="desktop"] .app'));
const autoWide = css.split('\n').find(l => l.startsWith('@media (min-width:900px){html[data-layout="auto"] .app'));
check('Mobile: a phone-width column of 390px, centred, with a frame', !!mobile && mobile.includes('max-width:390px !important') && mobile.includes('margin-left:auto'), mobile);
check('Desktop: the full width, no maximum', !!desktop && desktop.includes('max-width:none !important') && desktop.includes('width:100% !important'), desktop);
check('Auto on a wide screen: the full width', !!autoWide && autoWide.includes('max-width:none !important'), autoWide);
check('the old 1120px and 480px limits are gone', !css.includes('max-width:1120px') && !css.includes('max-width:480px'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
