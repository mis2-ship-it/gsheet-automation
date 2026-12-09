// The light theme of the dashboard: white background, dark text, dark tab and table borders, no coloured fills.
// Light rules apply only when the effective theme is light (data-eff), so dark mode is unchanged.
// Run from the repo root: node tests/test_light_theme.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const src = fs.readFileSync(path.join(__dirname, '..', 'site', 'trend.js'), 'utf8');

function world({ stored = {}, systemDark = false } = {}) {
  const attrs = {}, styles = [], store = { ...stored };
  const documentElement = { setAttribute: (k, v) => { attrs[k] = String(v); }, getAttribute: k => (k in attrs ? attrs[k] : null) };
  const document = {
    documentElement, head: { appendChild: el => styles.push(el) },
    getElementById: id => styles.find(s => s.id === id) || null,
    createElement: tag => ({ tagName: tag, id: '', textContent: '' }),
    querySelector: () => null, addEventListener: () => {},
  };
  const mq = q => ({ matches: q.includes('prefers-color-scheme: dark') ? systemDark : false, addEventListener() {}, addListener() {} });
  const ctx = { console, Math, Number, String, Array, Object, Map, Set, JSON, Date, RegExp, Error, isFinite, Promise, Infinity,
    document, localStorage: { getItem: k => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); } },
    matchMedia: mq, salesPeriodView: () => 'BASE', render: () => {} };
  ctx.window = ctx;
  vm.createContext(ctx);
  vm.runInContext(src, ctx);
  return { ctx, attrs, styles, run: s => vm.runInContext(s, ctx) };
}

// 1. the effective theme follows the choice; Auto follows the device
let w = world();
check('no saved choice: light by default, effective light', w.attrs['data-theme'] === 'light' && w.attrs['data-eff'] === 'light', JSON.stringify(w.attrs));
w = world({ stored: { 'fb-sales-theme-v2': 'dark' } });
check('saved dark: effective dark', w.attrs['data-eff'] === 'dark');
w = world({ stored: { 'fb-sales-theme-v2': 'auto' }, systemDark: true });
check('auto on a dark device: effective dark', w.attrs['data-eff'] === 'dark');
w = world({ stored: { 'fb-sales-theme-v2': 'auto' }, systemDark: false });
check('auto on a light device: effective light', w.attrs['data-eff'] === 'light');
w = world();
w.run("chgSetPref('theme', 'dark')");
check('a click on Dark switches the effective theme to dark', w.attrs['data-eff'] === 'dark' && w.attrs['data-theme'] === 'dark');
w.run("chgSetPref('theme', 'light')");
check('a click on Light switches back to light', w.attrs['data-eff'] === 'light');
w.run("chgSetPref('layout', 'desktop')");
check('the layout choice does not change the theme', w.attrs['data-eff'] === 'light' && w.attrs['data-layout'] === 'desktop');

// 2. the light rules are in the page, and every one of them is limited to the light theme
const light = w.styles.find(s => s.id === 'chg-light-style');
check('the light rules are added to the page', !!light && light.textContent.length > 1000);
const rules = light.textContent.split('\n').filter(l => l.includes('{') && l.trim());
const scoped = rules.every(l => l.trim().startsWith('html[data-eff="light"][data-theme]'));
check('every light rule applies only in light mode (dark mode is not touched)', scoped, rules.filter(l => !l.trim().startsWith('html[data-eff="light"][data-theme]')).slice(0, 2).join(' | '));
const css = light.textContent;
check('tables: dark borders', css.includes('.tbl td{border-top:1px solid #1F2937}') && css.includes('.tbl th{color:#374151;border-bottom:1px solid #1F2937}'));
check('tabs: dark underline and dark active text', css.includes('.l2{border-bottom:1px solid #1F2937}') && css.includes('.l2 button[aria-current="page"]::after{background:#111827}'));
check('controls and selects: white with dark text and border', css.includes('select{background:#FFFFFF;color:#111827;border:1px solid #1F2937}'));
check('no coloured fills on the page background: body, surface and bg are white', css.includes('--bg:#FFFFFF;--surface:#FFFFFF') && css.includes('body{background:#FFFFFF !important;color:#111827}'));
check('muted text is dark grey, not light grey', css.includes('.muted,') && css.includes('color:#374151}'));

// 3. the dark theme is unchanged: its colour block is still there
const chgCss = w.styles.find(s => s.id === 'chg-style');
check('the dark colour block is unchanged', chgCss && chgCss.textContent.includes('html[data-theme="dark"]{color-scheme:dark;--cmp:#C4B5FD;--holiday:#78350F;--holiday-ink:#FCD34D}'));

// 4. text contrast on the light surfaces (WCAG AA: 4.5 to 1 for text)
const lum = hex => { const c = [1, 3, 5].map(i => parseInt(hex.substr(i, 2), 16) / 255).map(v => (v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4))); return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2]; };
const ratio = (a, b) => { const x = lum(a), y = lum(b); return (Math.max(x, y) + 0.05) / (Math.min(x, y) + 0.05); };
const pairs = [['ink on page', '#111827', '#FFFFFF'], ['muted on page', '#374151', '#FFFFFF'], ['muted on segment', '#374151', '#F3F4F6'],
  ['ink on segment', '#111827', '#F3F4F6'], ['active on dark fill', '#FFFFFF', '#111827'], ['up on page', '#15803D', '#FFFFFF'], ['down on page', '#B91C1C', '#FFFFFF']];
for (const [n, fg, bg] of pairs) {
  const r = ratio(fg, bg);
  check(`contrast ${n}: ${r.toFixed(1)} to 1`, r >= 4.5, fg + ' on ' + bg);
}

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
