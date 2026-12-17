// The layout shell in a real DOM (jsdom): the tab bars on the left, the filters on the right, the page's sections in the
// middle, the table CSS, a redraw, and the click handlers that move with the tab bars.
// Run from the repo root after npm install (see package.json): node tests/test_layout_shell.js
const fs = require('fs'), path = require('path');
const { JSDOM } = require('jsdom');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };

const INNER = `
  <div class="fb-prefs"><div class="fb-seg"><button aria-pressed="true">Light</button><button>Dark</button></div></div>
  <header class="head">Sales</header>
  <div class="l1"><button aria-pressed="true" id="t-sales">Sales</button><button aria-pressed="false" id="t-rating">Rating</button></div>
  <div class="l2"><button aria-current="page" id="s-live">Live</button><button id="s-daily">Daily</button></div>
  <div class="seg3"><button aria-pressed="true">All</button><button>COCO</button><button>FOFO</button></div>
  <div class="periodbar"><button>&lsaquo;</button><span>Wed, 9 Dec 2026</span><input type="date" value="2026-12-09"><button>&rsaquo;</button></div>
  <div class="filter-row"><select data-f="brand"><option>All brands</option></select><select data-f="region"><option>All regions</option></select></div>
  <section class="block"><h2>Brand performance</h2><select data-metric="net"><option>Net sales</option></select>
    <div class="scroll"><table class="tbl"><tr><td>Frozen Bottle</td><td>1</td></tr></table></div></section>
  <section class="block"><h2>Region performance</h2><div class="scroll"><table class="tbl"><tr><td>KA</td></tr></table></div></section>`;

const dom = new JSDOM(`<!doctype html><html><head></head><body><div class="app">${INNER}</div></body></html>`, { runScripts: 'outside-only' });
const w = dom.window, d = w.document;
// Run the requests for a frame at once, so the test does not wait.
w.requestAnimationFrame = f => { f(); return 1; };
let clicks = 0;
d.getElementById('t-rating').addEventListener('click', () => clicks++);
// The page's own draw: it writes the content into the app.
w.eval(`var INNER = ${JSON.stringify(INNER)}; function render() { document.querySelector('.app').innerHTML = INNER; }`);
w.eval(fs.readFileSync(path.join(__dirname, '..', 'site', 'layout-shell.js'), 'utf8'));

const q = s => d.querySelector(s), qa = s => Array.from(d.querySelectorAll(s));
check('the page is marked as laid out in three columns', d.documentElement.classList.contains('fb-on'));
check('one shell, with a left column, a middle column and a right column',
  qa('.fb-shell').length === 1 && !!q('.fb-side') && !!q('.fb-main') && !!q('.fb-filters'));
check('the tab bars are in the left column', !!q('.fb-nav .l1') && !!q('.fb-nav .l2') && q('.fb-side').contains(q('.l1')));
check('the filters (store type, date bar, selects) are in the right column',
  !!q('.fb-filters .seg3') && !!q('.fb-filters .periodbar') && !!q('.fb-filters select[data-f="brand"]') && !!q('.fb-filters select[data-f="region"]'));
check('the sections are in the middle column, which scrolls', q('.fb-main').contains(q('section.block')) && qa('.fb-main section.block').length === 2);
check('a select inside a section stays in its section', !!q('section.block select[data-metric]') && !q('.fb-filters select[data-metric]'));
check('the theme and layout switch stays at the top of the middle column', q('.fb-main').contains(q('.fb-prefs')));
check('the click on a moved tab still works', (d.getElementById('t-rating').click(), clicks === 1), `clicks=${clicks}`);

// the page redraws: the layout comes back, with no duplicate filters
w.eval('render();');
check('after a redraw there is still one shell, with the tabs left and the filters right',
  qa('.fb-shell').length === 1 && !!q('.fb-side .l1') && !!q('.fb-filters .seg3'));
check('after a redraw the filters are not duplicated', qa('.seg3').length === 1 && qa('.periodbar').length === 1);

// running it again changes nothing
const before = d.body.innerHTML;
w.FB_SHELL.arrange(); w.FB_SHELL.arrange();
check('running it again changes nothing', d.body.innerHTML === before);

// the table and layout rules
const css = d.getElementById('fb-shell-css').textContent;
check('a table takes the width of its content (not the window)', css.includes('.fb-main table.tbl { width: auto !important;'));
check('a wide table scrolls sideways inside its own box', css.includes('.fb-main .scroll { display: block; overflow-x: auto;'));
check('the middle column is the scrolling part; the sides are fixed in place',
  css.includes('.fb-main { height: 100vh; overflow-y: auto;') && css.includes('position: sticky; top: 0;'));
check('the Mobile layout and narrow screens stack the three parts',
  css.includes('html[data-layout="mobile"].fb-on .fb-shell { grid-template-columns: 1fr;') && css.includes('@media (max-width: 1100px)'));

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
