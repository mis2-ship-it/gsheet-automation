// The top of the page is one row: the theme and layout bar sits with the logo, Refresh and the live time, and there is
// one layout control. Checked in a real DOM (jsdom).
// Run from the repo root with jsdom installed: node tests/test_layout_topbar.js
const fs = require('fs'), path = require('path');
const { JSDOM } = require('jsdom');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const LAYOUT = fs.readFileSync(path.join(__dirname, '..', 'site', 'layout.js'), 'utf8');
const dom = new JSDOM('<!doctype html><html data-layout="desktop"><body><div class="app"><div id="l1"><button>Sales</button></div>' +
  '<div id="fb-prefs"><span>Theme</span><span>Layout</span></div></div></body></html>', { runScripts: 'outside-only', url: 'https://app.example.test/' });
const w = dom.window, d = w.document;
w.matchMedia = () => ({ matches: false, addEventListener() {} });
w.fetch = () => Promise.resolve({ ok: true, redirected: false });
w.eval(LAYOUT);
const tick = () => new Promise(r => setTimeout(r, 20));
(async () => {
  await tick();
  check('the theme and layout bar sits inside the top row', !!d.querySelector('.topbar #fb-prefs'));
  check('no second Mobile / Desktop control', !d.querySelector('.modeseg') && !d.querySelector('[data-mode]'));
  check('the top row holds the logo, Refresh and the live time', !!d.querySelector('.topbar .brand-logo') && !!d.querySelector('.topbar #refresh-btn') && !!d.querySelector('.topbar #stamp'));
  check('desktop layout sets the desktop mode', d.documentElement.classList.contains('mode-desktop') && !d.documentElement.classList.contains('mode-mobile'));
  d.documentElement.setAttribute('data-layout', 'mobile'); await tick();
  check('choosing Mobile in the bar switches the mode', d.documentElement.classList.contains('mode-mobile') && !d.documentElement.classList.contains('mode-desktop'));
  d.documentElement.setAttribute('data-layout', 'auto'); await tick();
  check('Auto on a wide screen uses desktop', d.documentElement.classList.contains('mode-desktop'));
  d.getElementById('fb-prefs').remove();
  const fresh = d.createElement('div'); fresh.id = 'fb-prefs'; fresh.textContent = 'Theme Layout';
  d.querySelector('.app').prepend(fresh); await tick();
  check('a redrawn theme bar moves back into the top row, once', !!d.querySelector('.topbar #fb-prefs') && d.querySelectorAll('#fb-prefs').length === 1);
  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
