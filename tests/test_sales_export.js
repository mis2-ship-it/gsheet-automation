// The Sales tab download: the Excel and PowerPoint buttons on each section, the workbook (a sheet for each section), the numbers,
// the escaping, the nested table, the store window left out, the watch for new sections, the slide plan and a real deck.
// Runs against a real DOM (jsdom). Run from the repo root: node tests/test_sales_export.js (needs jsdom: npm install jsdom)
const fs = require('fs'), path = require('path');
let JSDOM;
try { ({ JSDOM } = require('jsdom')); } catch (e) { ({ JSDOM } = require(process.env.JSDOM_PATH || '/tmp/sx/node_modules/jsdom')); }
let PptxGenJS = null;
for (const p of [process.env.PPTX_PATH, 'pptxgenjs', '/tmp/deck/node_modules/pptxgenjs']) {
  if (!p) continue;
  try { PptxGenJS = require(p); break; } catch (e) { /* try the next */ }
}
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const tick = ms => new Promise(r => setTimeout(r, ms));

const html = `<!doctype html><html><head></head><body><div id="content">
<section class="block"><h2>Monthly sales performance</h2><p class="sub">Current month against the previous month</p>
<table><thead><tr><th>Measure</th><th>Nov-26</th><th>Oct-26</th><th>Growth</th></tr></thead>
<tbody><tr><td>Net sales</td><td>₹4,10,000</td><td>₹4,70,000</td><td style="color:red">−12.8%</td></tr>
<tr><td>Orders</td><td>40</td><td>50</td><td>-20.0%</td></tr></tbody></table></section>
<section class="block"><h2>SSSG%: Nov 2026 against Nov 2025</h2>
<table><thead><tr><th>Measure</th><th>Value</th></tr></thead><tbody><tr><td>SSSG%</td><td>+5.1%</td></tr></tbody></table></section>
<section class="block"><h2>By brand</h2><p class="muted">Brands</p>
<table><thead><tr><th>Brand</th><th>Stores</th></tr></thead><tbody><tr><td>Frozen &amp; Co</td><td>3</td></tr>
<tr><td>Madno<table><tr><td>nested cell</td></tr></table></td><td>2</td></tr></tbody></table></section>
<section class="block"><h2>A & B: test</h2><table><thead><tr><th>x</th></tr></thead><tbody><tr><td>1</td></tr></tbody></table></section>
<div id="ins-overlay"><section class="block"><h2>Window</h2><p>OVERLAY-TEXT</p></section></div>
</div></body></html>`;

const moduleSrc = fs.readFileSync(path.join(__dirname, '..', 'site', 'sales-export.js'), 'utf8');
const dom = new JSDOM(html, { runScripts: 'outside-only', pretendToBeVisual: true });
const w = dom.window;
w.__downloads = []; w.__blobs = []; w.__prints = 0;
w.Blob = function (parts) { w.__blobs.push(parts.join('')); };
w.URL.createObjectURL = () => 'blob:x';
w.URL.revokeObjectURL = () => {};
w.HTMLAnchorElement.prototype.click = function () { w.__downloads.push(this.download); };
w.print = () => { w.__prints++; };
w.render = function () {};
w.eval(moduleSrc);
const d = w.document;
const clickOn = sel => d.querySelector(sel).dispatchEvent(new w.MouseEvent('click', { bubbles: true }));

(async () => {
  // 1. the buttons: Excel and PowerPoint on each section (the store window is left out), and the toolbar above the first section
  check('each section has an Excel button (four sections, not the store window)', d.querySelectorAll('.sx-one').length === 4, `${d.querySelectorAll('.sx-one').length}`);
  check('each section has a PPT button', d.querySelectorAll('.sx-ppt').length === 4);
  check('the toolbar sits above the first section, with Excel, PowerPoint and print', d.querySelector('#sx-bar') && d.querySelector('#sx-bar').nextElementSibling === d.querySelector('section.block') &&
    d.querySelector('[data-sx="all"]') && d.querySelector('[data-sx="pptx"]') && d.querySelector('[data-sx="print"]'));
  check('the store window has no buttons', d.querySelectorAll('#ins-overlay .sx-one, #ins-overlay .sx-ppt').length === 0);

  // 2. all sections, Excel: one workbook, a sheet for each section
  clickOn('[data-sx="all"]');
  const allXml = w.__blobs[0] || '';
  check('all sections: one download, named for all sections', w.__downloads.length === 1 && /^sales-all-sections-\d{4}-\d{2}-\d{2}\.xls$/.test(w.__downloads[0]), w.__downloads[0]);
  check('all sections: four sheets (the store window is left out)', (allXml.match(/<Worksheet /g) || []).length === 4);
  check('the first sheet is named after its heading', allXml.includes('<Worksheet ss:Name="Monthly sales performance">'));
  check('a heading with a colon: the colon is dropped, at most 31 characters', allXml.includes('<Worksheet ss:Name="SSSG% Nov 2026 against Nov 2025">'));
  check('an ampersand in the sheet name is escaped', allXml.includes('<Worksheet ss:Name="A &amp; B test">'));
  check('numbers are numbers: ₹4,10,000 becomes 410000; −12.8% becomes -12.8', allXml.includes('<Data ss:Type="Number">410000</Data>') && allXml.includes('<Data ss:Type="Number">-12.8</Data>'));
  check('plus signs and -20.0%: 5.1 and -20', allXml.includes('<Data ss:Type="Number">5.1</Data>') && allXml.includes('<Data ss:Type="Number">-20</Data>'));
  check('the headings are bold, and the table headers are shaded', allXml.includes('ss:StyleID="b"') && allXml.includes('ss:StyleID="h"'));
  check('a table in a table: the inner text is kept, with a space', allXml.includes('Madno nested cell'));
  check('the store window text is not in the file', !allXml.includes('OVERLAY-TEXT'));

  // 3. one section, Excel: its own workbook
  clickOn('[data-sx-one="1"]');
  const oneXml = w.__blobs[1] || '';
  check('one section: its own download, one sheet, named after the section', w.__downloads.length === 2 && (oneXml.match(/<Worksheet /g) || []).length === 1 && oneXml.includes('<Worksheet ss:Name="SSSG% Nov 2026 against Nov 2025">'));

  // 4. print
  clickOn('[data-sx="print"]');
  check('print opens the print dialog', w.__prints === 1);

  // 5. the watch: a section that appears later gets its buttons, with no redraw
  const extra = d.createElement('section');
  extra.className = 'block';
  extra.innerHTML = '<h2>Added later</h2><table><thead><tr><th>k</th></tr></thead><tbody><tr><td>7</td></tr></tbody></table>';
  d.getElementById('content').appendChild(extra);
  await tick(200);
  check('a section added later gets its Excel and PPT buttons, with no redraw', extra.querySelector('.sx-one') && extra.querySelector('.sx-ppt'));
  check('the buttons are not doubled after the watch runs', d.querySelectorAll('#sx-bar').length === 1 && d.querySelectorAll('.sx-one').length === 5);

  // 6. the slide plan: a slide for each table; a long table runs on to more slides; notes on the first slide
  const sheets = w.FB_SX.sxSheets(d);
  const plan = w.FB_SX.sxSlidePlan(sheets);
  check('the slide plan has a slide for each table (five sheets, five slides)', plan.length === 5, `${plan.length}`);
  check('the first slide has the heading as its title and the note under it', plan[0].title === 'Monthly sales performance' && plan[0].notes.includes('Current month against the previous month'));
  check('a table of the brand section is the "By brand" slide', plan.some(s => s.title === 'By brand'));
  const longRows = Array.from({ length: 30 }, (_, i) => ({ cells: [{ text: 'Store ' + i }, { text: String(i) }] }));
  const longPlan = w.FB_SX.sxSlidePlan([{ name: 'Long', rows: [{ cells: [{ text: 'Long', bold: true }] }, { blank: true },
    { cells: [{ text: 'Store', header: true }, { text: 'No', header: true }] }, ...longRows] }]);
  check('a table of 30 rows runs to three slides (14, 14, 2 rows), the second and third marked continued',
    longPlan.length === 3 && longPlan[0].rows.length === 14 && longPlan[2].rows.length === 2 && longPlan[1].title.endsWith('(continued)'), `${longPlan.length}`);

  // 7. a real deck: the plan written with pptxgenjs (when the library is available here)
  if (PptxGenJS) {
    const pres = new PptxGenJS();
    pres.layout = 'LAYOUT_WIDE';
    const n = w.FB_SX.sxBuildDeck(pres, plan);
    const out = path.join(require('os').tmpdir(), 'sx-test-' + Date.now() + '.pptx');
    await pres.writeFile({ fileName: out });
    const head = fs.readFileSync(out).subarray(0, 2).toString();
    check('the deck is written, one slide for each planned slide, as a PowerPoint file', n === plan.length && head === 'PK', `${n} slides`);
    fs.unlinkSync(out);
  } else {
    console.log('SKIP the deck check: pptxgenjs is not available here');
  }

  // 7b. the PowerPoint library: the site copy is asked for first, then the CDN (the page's loader is not run in jsdom)
  const scripts = [];
  const origCreate = d.createElement.bind(d);
  d.createElement = function (tag) {
    const el = origCreate(tag);
    if (String(tag).toLowerCase() === 'script') scripts.push(el);
    return el;
  };
  w.FB_SX.sxPptxOne(1).catch(() => {});
  await tick(20);
  check('the PowerPoint library is first asked for from the site (vendor/pptxgen.bundle.js)', scripts.length >= 1 && scripts[0].src.endsWith('vendor/pptxgen.bundle.js'), scripts[0] && scripts[0].src);
  d.createElement = origCreate;

  // 8. the numbers as text, and the escaping
  const N = w.FB_SX.sxNumber;
  check('₹4,10,000 is 410000; +7.9% is 7.9; −12.8% is -12.8; 2,75,221 is 275221; 0.0% is 0',
    N('₹4,10,000') === 410000 && N('+7.9%') === 7.9 && N('−12.8%') === -12.8 && N('2,75,221') === 275221 && N('0.0%') === 0);
  check('text stays text: Nov-26, ₹4.10 L, and the dash', N('Nov-26') === null && N('₹4.10 L') === null && N('—') === null);
  const x = w.FB_SX.sxXml([{ name: 'a<b', rows: [{ cells: [{ text: 'x & y' }] }] }]);
  check('markup in a sheet name and in a cell is escaped', x.includes('a&lt;b') && x.includes('x &amp; y'));

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})();
