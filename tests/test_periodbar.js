// The date bar (previous arrow, date, Latest, next arrow) stays in one row. Run from the repo root: node tests/test_periodbar.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const src = fs.readFileSync(path.join(__dirname, '..', 'site', 'trend.js'), 'utf8');
const styles = [];
const documentElement = { setAttribute() {}, getAttribute: () => null };
const document = { documentElement, head: { appendChild: el => styles.push(el) }, getElementById: id => styles.find(s => s.id === id) || null,
  createElement: tag => ({ tagName: tag, id: '', textContent: '' }), querySelector: () => null, addEventListener() {} };
const ctx = { console, Math, Number, String, Array, Object, Map, Set, JSON, Date, RegExp, Error, isFinite, Promise, Infinity, document,
  localStorage: { getItem: () => null, setItem() {} }, matchMedia: () => ({ matches: false, addEventListener() {}, addListener() {} }),
  salesPeriodView: () => 'BASE', render: () => {} };
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(src, ctx);
const css = styles.find(s => s.id === 'chg-style').textContent;
check('the date bar is a single row: no wrapping', css.includes('.periodbar{display:flex;flex-wrap:nowrap'));
check('the date label gives way, so the arrows keep their place', css.includes('.periodbar .plabel{flex:1 1 auto;min-width:0'));
check('the arrows and Latest do not shrink', css.includes('.periodbar .arrow,.periodbar .latest{flex:0 0 auto}'));
check('the layout rules are still there', css.includes('html[data-layout="mobile"] .app{max-width:390px !important'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
