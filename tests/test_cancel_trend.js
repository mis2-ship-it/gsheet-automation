// The Cancellation tab: the day-level trend (30 days), cancellation by brand, region, source or store, the month to date and
// the monthly performance. Hand-worked figures. Run from the repo root: node tests/test_cancel_trend.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const SITE = path.join(__dirname, '..', 'site');
const handlers = {};
const K = Math.round((Date.UTC(2026, 10, 20) - Date.UTC(2025, 0, 1)) / 86400000);   // Fri 20 Nov 2026
const K7 = K - 7;                                                                    // Fri 13 Nov 2026
const iso = d => new Date(Date.UTC(2025, 0, 1) + d * 86400000).toISOString().slice(0, 10);
const ctx = { console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error, Promise,
  SUBS: { sales: [['daily', 'Daily'], ['cancel', 'Cancellation']] }, render: () => {}, setPeriodBar: () => {}, salesPeriodView: () => 'BASE',
  M: { brands: ['Frozen Bottle', 'Boba Bar'], regions: ['KA', 'TN'], sources: ['Swiggy', 'In Store'], storeTypes: ['COCO', 'FOFO'],
       stores: [{ i: 0, name: 'Yelahanka', a: 1 }, { i: 1, name: 'Nagavara', a: 1 }, { i: 2, name: 'Vellore', a: 2 }],
       ams: { 1: 'Reazul', 2: 'Akash' }, last_day: K },
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  STORE_ROWS: new Map(), PERIOD: { kind: 'daily', key: K },
  document: { addEventListener: (t, f) => { (handlers[t] = handlers[t] || []).push(f); } } };
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'index.html'), 'utf8').match(/function salesPass\(r\) \{[\s\S]*?\n\}/)[0], ctx);
vm.runInContext(fs.readFileSync(path.join(SITE, 'cancel.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_CANCEL;
// closed orders: [day, store, brand, type, region, source, session, net, gross, disc, orders]
const sale = (d, store, brand, region, source, orders) => [d, store, brand, 0, region, source, 0, orders * 100, orders * 110, 0, orders];
ctx.STORE_ROWS.set(0, [sale(K, 0, 0, 0, 0, 8), sale(K7, 0, 0, 0, 0, 5)]);   // Yelahanka: Frozen Bottle, KA, Swiggy
ctx.STORE_ROWS.set(1, [sale(K, 1, 0, 0, 1, 4), sale(K7, 1, 0, 0, 1, 5)]);   // Nagavara: Frozen Bottle, KA, In Store
ctx.STORE_ROWS.set(2, [sale(K, 2, 1, 1, 0, 6), sale(K7, 2, 1, 1, 0, 5)]);   // Vellore: Boba Bar, TN, Swiggy
const cancel = (inv, branch, d, source) => ({ 'Invoice No': inv, Branch: branch, Date: iso(d), 'Brand Name': 'Frozen Bottle', Region: 'KA',
  Source: source, 'Store Type': 'COCO', Listed: 'No', Bucket: 'Item OOS' });
FB.CX.rows = [cancel('A1', 'Yelahanka', K, 'Swiggy'), cancel('A2', 'Yelahanka', K, 'Swiggy'),
              cancel('A3', 'Nagavara', K, 'In Store'), cancel('A4', 'Nagavara', K7, 'In Store')];
const rowOf = (s, label) => { const a = s.indexOf('<td>' + label + '</td>'); return a < 0 ? '' : s.slice(a, s.indexOf('</tr>', a)); };

const html = FB.cxView();
const sect = html.slice(html.indexOf('Day-level cancellation trend'));
const dayK = rowOf(sect, '20 Nov 2026'), dayK7 = rowOf(sect, '13 Nov 2026');
check('the new sections are on the Cancellation tab', html.includes('Day-level cancellation trend') && html.includes('Month to date') && html.includes('Monthly performance'));
check('20 Nov: 21 overall, 3 cancelled, 14.3%, up 8.0 points on last Friday', dayK.includes('<td>21</td>') && dayK.includes('<td>3</td>') && dayK.includes('14.3%') && dayK.includes('+8.0 pts'), dayK);
check('13 Nov: 16 overall, 1 cancelled, 6.3%', dayK7.includes('<td>16</td>') && dayK7.includes('<td>1</td>') && dayK7.includes('6.3%'), dayK7);
const trend = sect.slice(0, sect.indexOf('<h2>Cancellation by'));
check('the day trend has 30 days', (trend.match(/<tr><td>[A-Z][a-z]{2}<\/td>/g) || []).length === 30);

// by brand (the default): Frozen Bottle 26 overall, 4 cancelled, 15.4% MTD; last 7 days 20.0% on 20 Nov and 9.1% on 13 Nov
const grp = sect.slice(sect.indexOf('<h2>Cancellation by brand'), sect.indexOf('<h2>Month to date'));
const fb = rowOf(grp, 'Frozen Bottle'), boba = rowOf(grp, 'Boba Bar');
check('by brand: Frozen Bottle 26 overall, 4 cancelled, 15.4% month to date', fb.includes('<td>26</td>') && fb.includes('<td>4</td>') && fb.includes('15.4%'), fb);
check('by brand: Frozen Bottle 20.0% on 20 Nov; the 7-day columns end on 14 Nov, so 13 Nov is not shown', fb.includes('20.0%') && !fb.includes('9.1%'));
check('by brand: Boba Bar has no cancellations (0.0%)', boba.includes('0.0%'), boba);

// group by store
ctx.handlers = handlers;
(handlers.change || []).forEach(f => f({ target: { dataset: { cxTdim: '' }, value: 'store' } }));
const storeSect = FB.cxView();
const sGrp = storeSect.slice(storeSect.indexOf('<h2>Cancellation by store'), storeSect.indexOf('<h2>Month to date'));
check('by store: Yelahanka 13.3% month to date, Nagavara 18.2%, Vellore 0.0%',
  rowOf(sGrp, 'Yelahanka').includes('13.3%') && rowOf(sGrp, 'Nagavara').includes('18.2%') && rowOf(sGrp, 'Vellore').includes('0.0%'), sGrp.slice(0, 300));
check('by store: Yelahanka is 20.0% on 20 Nov', rowOf(sGrp, 'Yelahanka').includes('20.0%'));

// the page filter: region KA only, so 15 overall on 20 Nov and 20.0%
(handlers.change || []).forEach(f => f({ target: { dataset: { cxTdim: '' }, value: 'brand' } }));
ctx.S.region = '0';
const kaHtml = FB.cxView(); const kaSect = kaHtml.slice(kaHtml.indexOf('Day-level cancellation trend'));
const kaDay = rowOf(kaSect, '20 Nov 2026');
check('region KA: 20 Nov is 15 overall, 3 cancelled, 20.0%', kaDay.includes('<td>15</td>') && kaDay.includes('20.0%'), kaDay);
ctx.S.region = 'all';

// month to date: 33 closed and 4 cancelled = 37, 10.8%; last month has no orders in the data
const mtd = sect.slice(sect.indexOf('<h2>Month to date'), sect.indexOf('<h2>Monthly performance'));
check('month to date: 37 overall, 4 cancelled, 10.8%, and no last month', mtd.includes('<td>37</td>') && mtd.includes('<td>4</td>') && mtd.includes('10.8%') && mtd.includes('Last month, same days'), mtd.slice(0, 200));

// monthly: November 2026
const mon = sect.slice(sect.indexOf('<h2>Monthly performance'));
check('monthly: Nov 2026 with 37 overall and 10.8%', mon.includes('Nov 2026') && mon.includes('<td>37</td>') && mon.includes('10.8%'), mon.slice(0, 200));

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
