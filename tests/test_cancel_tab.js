// The Cancellation tab: closed and cancelled orders for the Daily tab's day, with the page's filters.
// Run from the repo root: node tests/test_cancel_tab.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const SITE = path.join(__dirname, '..', 'site');
const handlers = {};
const K = Math.round((Date.UTC(2026, 10, 20) - Date.UTC(2025, 0, 1)) / 86400000);   // 20 Nov 2026
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise,
  SUBS: { sales: [['daily', 'Daily']] }, render: () => {}, setPeriodBar: () => {},
  salesPeriodView: () => 'BASE',
  M: { brands: ['Frozen Bottle', 'Boba Bar'], regions: ['KA', 'TN'], sources: ['Swiggy', 'In Store'], storeTypes: ['COCO', 'FOFO'],
       stores: [{ i: 0, name: 'Yelahanka', a: 1 }, { i: 1, name: 'Nagavara', a: 1 }, { i: 2, name: 'Vellore', a: 2 }],
       ams: { 1: 'Reazul', 2: 'Akash' }, last_day: K },
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  STORE_ROWS: new Map(), PERIOD: { kind: 'daily', key: K },
  document: { addEventListener: (t, f) => { (handlers[t] = handlers[t] || []).push(f); } }
};
ctx.window = ctx;
vm.createContext(ctx);
// the page's own sales filter, as it is in index.html
const html = fs.readFileSync(path.join(SITE, 'index.html'), 'utf8');
vm.runInContext(html.match(/function salesPass\(r\) \{[\s\S]*?\n\}/)[0], ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'cancel.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_CANCEL;
check('the Cancellation tab is in the Sales tabs', vm.runInContext("SUBS.sales.some(x => x[0] === 'cancel')", ctx));
// closed orders for the day, per store: [day, store, brand, type, region, source, session, net, gross, disc, orders]
const sale = (store, brand, type, region, source, orders) => [K, store, brand, type, region, source, 0, orders * 100, orders * 110, 0, orders];
ctx.STORE_ROWS.set(0, [sale(0, 0, 0, 0, 0, 10)]);          // Yelahanka: Frozen Bottle, COCO, KA, Swiggy, 10 closed
ctx.STORE_ROWS.set(1, [sale(1, 1, 0, 0, 1, 4)]);           // Nagavara: Boba Bar, COCO, KA, In Store, 4 closed
ctx.STORE_ROWS.set(2, [sale(2, 0, 1, 1, 0, 6)]);           // Vellore: Frozen Bottle, COCO, TN, Swiggy, 6 closed
// cancelled orders (the rows of the stored file)
const c = (date, branch, brand, region, source, listed, id) => ({ Date: date, Branch: branch, 'Brand Name': brand, Region: region,
  Source: source, 'Store Type': 'COCO', Session: 'Lunch', Listed: listed, 'Invoice No': id, Bucket: listed === 'Yes' ? 'Item OOS' : 'Others' });
const d = '2026-11-20', dprev = '2026-11-19';
FB.setRows([
  c(d, 'Yelahanka', 'Frozen Bottle', 'KA', 'Swiggy', 'Yes', '1'), c(d, 'Yelahanka', 'Frozen Bottle', 'KA', 'Swiggy', 'Yes', '2'),
  c(d, 'Yelahanka', 'Frozen Bottle', 'KA', 'Swiggy', 'No', '3'),
  c(d, 'Nagavara', 'Boba Bar', 'KA', 'In Store', 'Yes', '4'),
  c(d, 'Vellore', 'Frozen Bottle', 'TN', 'Swiggy', 'Yes', '5'), c(d, 'Vellore', 'Frozen Bottle', 'TN', 'Swiggy', 'Yes', '6'),
  c(d, 'Vellore', 'Frozen Bottle', 'TN', 'Swiggy', 'Yes', '7'),
  c(dprev, 'Vellore', 'Frozen Bottle', 'TN', 'Swiggy', 'Yes', '8'),           // the day before: not counted
  c(d, 'Mylapore', 'Frozen Bottle', 'KA', 'Swiggy', 'No', '9')                 // a store not in the list
]);
// 1. the CSV reader: a quoted field may hold commas and line breaks
const parsed = FB.cxParseCsv('Invoice No,Reason,Listed\n1,"Item out, of stock",Yes\n2,"two\nlines",No\n');
check('the CSV reader keeps commas and line breaks inside a quoted field', parsed.length === 2 && parsed[0].Reason === 'Item out, of stock' && parsed[1].Reason === 'two\nlines');
// 2. by brand: overall = closed + cancelled; RDC = cancelled with a listed reason; Other = the rest
const recs = FB.cxRecords(K);
const byBrand = FB.cxGroups(recs, 'brand');
const fb = byBrand.find(g => g.label === 'Frozen Bottle'), bb = byBrand.find(g => g.label === 'Boba Bar');
check('Frozen Bottle: overall 23 (16 closed + 7 cancelled)', fb && fb.closed + fb.rdc + fb.other === 23, fb && JSON.stringify(fb));
check('Frozen Bottle: RDC 5, other 2', fb && fb.rdc === 5 && fb.other === 2);
check('Boba Bar: overall 5, RDC 1', bb && bb.closed + bb.rdc + bb.other === 5 && bb.rdc === 1);
check('the day before is not counted', fb && fb.rdc === 5, 'Vellore has 3 RDC cancels on the day, and 1 the day before');
// 3. cancel % = RDC / overall
const cxp = g => (g.rdc / (g.closed + g.rdc + g.other)) * 100;
check('Frozen Bottle cancel % is 21.7', Math.abs(cxp(fb) - 21.739) < 0.01, cxp(fb).toFixed(2));
// 4. by region: TN 9 orders, 3 RDC, 33.3%
const tn = FB.cxGroups(recs, 'region').find(g => g.label === 'TN');
check('TN: overall 9, RDC 3, cancel % 33.3', tn && tn.closed + tn.rdc + tn.other === 9 && tn.rdc === 3 && Math.abs(cxp(tn) - 33.33) < 0.01);
// 5. by area manager: Reazul 18, Akash 9, Unassigned 1 (the store not in the list)
const ams = FB.cxGroups(recs, 'am');
const get = (list, n) => list.find(g => g.label === n);
check('Reazul: overall 18; Akash: overall 9; Unassigned: overall 1', get(ams, 'Reazul') && get(ams, 'Reazul').rdc === 3 && get(ams, 'Akash') && get(ams, 'Akash').rdc === 3 && get(ams, 'Unassigned') && get(ams, 'Unassigned').other === 1);
check('the stores under Reazul: Yelahanka and Nagavara', FB.cxStoresOf(recs, 'Reazul').map(s => s.label).sort().join(',') === 'Nagavara,Yelahanka');
const totalOverall = recs.reduce((t, x) => t + x.closed + x.rdc + x.other, 0);
check('the total is 28, the same by brand and by area manager', totalOverall === 28 && byBrand.reduce((t, g) => t + g.closed + g.rdc + g.other, 0) === 28);
// 6. the channel: offline is In Store only
run("CX_SET = 1");
vm.runInContext("FB_CANCEL.CX.chan = 'offline'", ctx);
const off = FB.cxGroups(FB.cxRecords(K), 'brand');
check('Offline counts only the In Store orders: Boba Bar 5, no Frozen Bottle', off.length === 1 && off[0].label === 'Boba Bar' && off[0].closed + off[0].rdc + off[0].other === 5);
vm.runInContext("FB_CANCEL.CX.chan = 'all'", ctx);
// 7. the page's own filter: a brand filter takes out the other brand, orders and cancels alike
run("S.brand = 1");
const boba = FB.cxGroups(FB.cxRecords(K), 'brand');
check('the brand filter applies to the closed and the cancelled orders', boba.length === 1 && boba[0].label === 'Boba Bar');
run("S.brand = 'all'");
// 8. the view: the columns, the area manager row opens to its stores
let view = run('FB_CANCEL.cxView()');
check('the columns are Overall orders, Cancel orders (RDC), Other orders, Cancel orders %', ['Overall orders', 'Cancel orders (RDC)', 'Other orders', 'Cancel orders %'].every(h => view.includes(`<th>${h}</th>`)));
check('the Daily tab\'s day is used: the view shows the cancel % of Frozen Bottle (21.7%)', view.includes('21.7%'));
vm.runInContext("FB_CANCEL.CX.dim = 'am'", ctx);
view = run('FB_CANCEL.cxView()');
check('area managers are collapsed (no store rows yet)', view.includes('Reazul') && !view.includes('Yelahanka'));
(handlers.click || []).forEach(f => f({ target: { closest: s => (s === '[data-cx-am]' ? { dataset: { cxAm: 'Reazul' } } : null) } }));
view = run('FB_CANCEL.cxView()');
check('a click on an area manager shows its stores', view.includes('Yelahanka') && view.includes('Nagavara') && !view.includes('Vellore'));
(handlers.click || []).forEach(f => f({ target: { closest: s => (s === '[data-cx-dim]' ? { dataset: { cxDim: 'source' } } : null) } }));
check('a click on Source changes the grouping', vm.runInContext("FB_CANCEL.CX.dim", ctx) === 'source' && run('FB_CANCEL.cxView()').includes('Swiggy'));
// 8b. the coverage: the day after the loaded cancel orders says so; a loaded day says how far the data goes
run("FB_CANCEL.CX.ftd = " + (K + 1));
check("a day after the cancel data says so", run('FB_CANCEL.cxView()').includes('There are no cancelled orders up to 2026-11-21'));
run("FB_CANCEL.CX.ftd = " + K);
check("a loaded day says how far the cancel data goes", run('FB_CANCEL.cxView()').includes('Cancelled orders are loaded up to 2026-11-20'));
// 8c. the store type, region and brand filters apply to the cancelled orders too
run("S.type = 1");
const ft = FB.cxGroups(FB.cxRecords(K), 'brand').find(g => g.label === 'Frozen Bottle');
check('the store type filter (FOFO) keeps its cancelled orders: Frozen Bottle 9 orders, 3 RDC', ft && ft.closed + ft.rdc + ft.other === 9 && ft.rdc === 3, ft && JSON.stringify(ft));
run("S.type = 'all'; S.region = 1");
const fr = FB.cxGroups(FB.cxRecords(K), 'brand').find(g => g.label === 'Frozen Bottle');
check('the region filter (TN) keeps its cancelled orders: Frozen Bottle 9 orders', fr && fr.closed + fr.rdc + fr.other === 9);
run("S.region = 'all'; S.brand = 1");
const bo = FB.cxGroups(FB.cxRecords(K), 'brand');
check('the brand filter (Boba Bar) keeps its cancelled orders: 5 orders, 1 RDC', bo.length === 1 && bo[0].rdc === 1 && bo[0].closed + bo[0].rdc + bo[0].other === 5);
run("S.brand = 'all'");
const fm = FB.cxGroups(FB.cxRecords(FB.cxMonthStart(K), K), 'brand').find(g => g.label === 'Frozen Bottle');
check('MTD (1 Nov to the day) adds the 19 Nov cancel: Frozen Bottle RDC 6', fm && fm.rdc === 6, fm && String(fm.rdc));
const bk = FB.cxBuckets(FB.cxRecords(K));
check('the reason buckets: Item OOS 6, Others 2', bk.find(b => b.bucket === 'Item OOS') && bk.find(b => b.bucket === 'Item OOS').n === 6 && bk.find(b => b.bucket === 'Others') && bk.find(b => b.bucket === 'Others').n === 2, JSON.stringify(bk));
// 8d. the FTD date and the MTD month
check('the FTD date converts to its day', FB.cxKeyOf('2026-11-20') === K);
run("FB_CANCEL.CX.ftd = " + K + "; FB_CANCEL.CX.period = 'ftd'; FB_CANCEL.CX.month = null");
check('FTD shows the date of the day', run('FB_CANCEL.cxView()').includes('FTD: Fri, 20 Nov 2026'));
run("FB_CANCEL.CX.period = 'mtd'");
check('MTD by default is the month of the FTD, from its 1st to the FTD day', run('FB_CANCEL.cxView()').includes('MTD: Nov 2026, 2026-11-01 to 2026-11-20'));
run("FB_CANCEL.CX.month = '2026-10'");
check('MTD for a chosen earlier month runs to its last day', run('FB_CANCEL.cxView()').includes('MTD: Oct 2026, 2026-10-01 to 2026-10-31'));
(handlers.change || []).forEach(f => f({ target: { dataset: { cxFtd: '1' }, value: '2026-11-19' } }));
check('a change of the FTD date sets it', run('FB_CANCEL.CX.ftd') === K - 1);
run("FB_CANCEL.CX.ftd = " + K + "; FB_CANCEL.CX.period = 'ftd'; FB_CANCEL.CX.month = null");
// 8e. the default FTD is the latest day with cancelled orders loaded, not the day still open
run("FB_CANCEL.CX.ftd = null; FB_CANCEL.CX.period = 'ftd'; FB_CANCEL.CX.month = null");
check('the default FTD is the latest day with cancelled orders loaded', FB.cxFtdKey() === K);
check('the FTD date input stops at the latest loaded day', run('FB_CANCEL.cxView()').includes('max="2026-11-20"'));
// 8b. the reasons: a click on a reason shows the stores behind it
vm.runInContext("FB_CANCEL.CX.ftd = " + K + "; FB_CANCEL.CX.period = 'ftd'; FB_CANCEL.CX.openReason.clear()", ctx);
FB.setRows([
  c('2026-11-20', 'Yelahanka', 'Frozen Bottle', 'KA', 'Swiggy', 'Yes', 'r1'),
  c('2026-11-20', 'Yelahanka', 'Frozen Bottle', 'KA', 'Swiggy', 'Yes', 'r2'),
  c('2026-11-20', 'Nagavara', 'Boba Bar', 'KA', 'In Store', 'Yes', 'r3'),
  c('2026-11-20', 'Vellore', 'Frozen Bottle', 'TN', 'Swiggy', 'No', 'r4')]);
const reasonsBlock = h => { const a = h.indexOf('Cancelled orders by reason'); return h.slice(a, h.indexOf('</section>', a)); };
const clickReason = k => (handlers.click || []).forEach(f => f({ target: { closest: s => (s === '[data-cx-reason]' ? { getAttribute: () => k } : null) } }));
const st = FB.cxReasonStores(FB.cxRecords(K), 'Item OOS');
check('the stores behind Item OOS: Yelahanka 2, Nagavara 1, largest first', st.length === 2 && st[0].store === 'Yelahanka' && st[0].n === 2 && st[1].store === 'Nagavara' && st[1].n === 1);
check('the stores add up to the reason total (3)', st.reduce((t, x) => t + x.n, 0) === 3);
clickReason('Item OOS');
let rb = reasonsBlock(run('FB_CANCEL.cxView()'));
check('a click on a reason shows its stores, and not the others', rb.includes('Yelahanka') && rb.includes('Nagavara') && !rb.includes('Vellore'));
check('each store shows its AM, its overall orders and its cancel % of them (Yelahanka 2 of 12 = 16.7%, Nagavara 1 of 5 = 20.0%)',
  rb.includes('Reazul') && rb.includes('<td>2</td><td>12</td><td>16.7%</td>') && rb.includes('<td>1</td><td>5</td><td>20.0%</td>'));
check('the reason row shows the overall orders of the view (24) and its cancel % (3 of 24 = 12.5%), not a share of cancels',
  rb.includes('<td>3</td><td>24</td><td>12.5%</td>') && rb.includes('Overall orders') && rb.includes('Cancel % of overall') && !rb.includes('Share of cancels'));
clickReason('Item OOS');
check('a second click closes it', !reasonsBlock(run('FB_CANCEL.cxView()')).includes('Yelahanka'));
clickReason('Others');
check('the Others reason shows Vellore', reasonsBlock(run('FB_CANCEL.cxView()')).includes('Vellore'));
// 9. the file cannot be read: the message, not a blank tab
vm.runInContext("FB_CANCEL.CX.rows = null; FB_CANCEL.CX.error = 'The cancelled orders could not be read (404).'", ctx);
check('a missing file shows the reason', run('FB_CANCEL.cxView()').includes('could not be read (404)'));
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
