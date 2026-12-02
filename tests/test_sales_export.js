// The Sales tab download: the buttons on each section, the workbook (a sheet for each section), the numbers, the escaping,
// the nested table and the store window left out. Runs against a real DOM (jsdom). Run from the repo root:
//   node tests/test_sales_export.js   (needs jsdom: npm install jsdom)
const fs = require('fs'), path = require('path');
let JSDOM;
try { ({ JSDOM } = require('jsdom')); } catch (e) { ({ JSDOM } = require(process.env.JSDOM_PATH || '/tmp/sx/node_modules/jsdom')); }
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };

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

// 1. the buttons: one Excel button on each section (the store window is left out), and the toolbar above the first section
check('each section has an Excel button (four sections, not the store window)', d.querySelectorAll('.sx-one').length === 4, `${d.querySelectorAll('.sx-one').length}`);
check('the toolbar sits above the first section', d.querySelector('#sx-bar') && d.querySelector('#sx-bar').nextElementSibling === d.querySelector('section.block'));
check('the store window has no Excel button', d.querySelectorAll('#ins-overlay .sx-one').length === 0);

// 2. all sections: one workbook, a sheet for each section
clickOn('[data-sx="all"]');
const allXml = w.__blobs[0] || '';
check('all sections: one download, named for all sections', w.__downloads.length === 1 && /^sales-all-sections-\d{4}-\d{2}-\d{2}\.xls$/.test(w.__downloads[0]), w.__downloads[0]);
check('all sections: four sheets (the store window is left out)', (allXml.match(/<Worksheet /g) || []).length === 4, `${(allXml.match(/<Worksheet /g) || []).length}`);
check('the sheet of the first section is named after its heading', allXml.includes('<Worksheet ss:Name="Monthly sales performance">'));
check('a heading with a colon: the colon is dropped from the sheet name, at most 31 characters', allXml.includes('<Worksheet ss:Name="SSSG% Nov 2026 against Nov 2025">'));
check('an ampersand in the sheet name is escaped', allXml.includes('<Worksheet ss:Name="A &amp; B test">'));
check('numbers are numbers: ₹4,10,000 becomes 410000', allXml.includes('<Data ss:Type="Number">410000</Data>'));
check('a minus sign is read: −12.8% becomes -12.8', allXml.includes('<Data ss:Type="Number">-12.8</Data>'));
check('a plus sign is read: +5.1% becomes 5.1, and -20.0% becomes -20', allXml.includes('<Data ss:Type="Number">5.1</Data>') && allXml.includes('<Data ss:Type="Number">-20</Data>'));
check('the headings are bold, and the table headers are shaded', allXml.includes('ss:StyleID="b"') && allXml.includes('ss:StyleID="h"'));
check('a table in a table: the inner text is kept in its cell', allXml.includes('Madno nested cell'));
check('the store window text is not in the file', !allXml.includes('OVERLAY-TEXT'));

// 3. one section: its own workbook
clickOn('[data-sx-one="1"]');
const oneXml = w.__blobs[1] || '';
check('one section: its own download, with one sheet, named after the section', w.__downloads.length === 2 && (oneXml.match(/<Worksheet /g) || []).length === 1 && oneXml.includes('<Worksheet ss:Name="SSSG% Nov 2026 against Nov 2025">'), w.__downloads[1]);

// 4. print
clickOn('[data-sx="print"]');
check('print opens the print dialog', w.__prints === 1);

// 5. redraw: the buttons are not added twice
w.render();
check('after a redraw the buttons are not doubled', d.querySelectorAll('.sx-one').length === 4 && d.querySelectorAll('#sx-bar').length === 1);

// 6. the numbers as text
const N = w.FB_SX.sxNumber;
check('₹4,10,000 is 410000', N('₹4,10,000') === 410000);
check('+7.9% is 7.9', N('+7.9%') === 7.9);
check('−12.8% is -12.8', N('−12.8%') === -12.8);
check('2,75,221 is 275221', N('2,75,221') === 275221);
check('0.0% is 0', N('0.0%') === 0);
check('text stays text: Nov-26, ₹4.10 L, and the dash', N('Nov-26') === null && N('₹4.10 L') === null && N('—') === null);

// 7. the escaping
const x = w.FB_SX.sxXml([{ name: 'a<b', rows: [{ cells: [{ text: 'x & y' }] }] }]);
check('markup in a sheet name and in a cell is escaped', x.includes('a&lt;b') && x.includes('x &amp; y'));

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
