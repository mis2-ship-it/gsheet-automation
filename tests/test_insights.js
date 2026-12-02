// The Daily, Weekly and Monthly insights: the comparison columns of each tab, the Monthly trailing periods, and the
// figures. The page's helpers are stubbed: days are counted from 1 Jan 2025. Run from the repo root: node tests/test_insights.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const key = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const dt = k => new Date(BASE + k * DAY);
const monIdx = k => (dt(k).getUTCFullYear() - 2025) * 12 + dt(k).getUTCMonth();
const monStartK = mi => Math.round((Date.UTC(2025 + Math.floor(mi / 12), mi % 12, 1) - BASE) / DAY);
const monEndK = mi => Math.round((Date.UTC(2025 + Math.floor(mi / 12), mi % 12 + 1, 0) - BASE) / DAY);
const shiftMonthsK = (k, n) => {
  const d = dt(k), y = d.getUTCFullYear(), m = d.getUTCMonth() + n;
  const last = new Date(Date.UTC(y, m + 1, 0)).getUTCDate();
  return Math.round((Date.UTC(y, m, Math.min(d.getUTCDate(), last)) - BASE) / DAY);
};
const K = key(2026, 11, 15);            // a day in November 2026 (the Monthly tab)
const Kd = key(2026, 11, 20);           // the Daily tab
const Kw = key(2026, 11, 16);           // the Weekly tab

// Stores: 0 and 1 in Reazul's area (KA); 2 and 3 in Akash's (TN). Net is in paise, one row per month, on the 15th.
const M = {
  stores: [{ i: 0, name: 'Yelahanka', a: 0, region: 'KA' }, { i: 1, name: 'Nagavara', a: 0, region: 'KA' },
           { i: 2, name: 'Vellore', a: 1, region: 'TN' }, { i: 3, name: 'Hosur', a: 1, region: 'TN' }],
  ams: ['Reazul', 'Akash'], sources: ['Swiggy', 'In Store'], brands: ['Frozen Bottle', 'Madno'], regions: ['KA', 'TN'],
  last_day: key(2026, 12, 31), has_live: false
};
const netOf = { 0: mi => 1000 * mi, 1: mi => 500 * mi, 2: () => 2000, 3: mi => (mi >= 21 ? 3000 : null) };
const STORE_ROWS = new Map();
for (const st of M.stores) {
  const rows = [];
  for (let mi = 10; mi <= 22; mi++) {
    const net = netOf[st.i](mi);
    if (net === null) continue;
    const d = key(2025 + Math.floor(mi / 12), mi % 12 + 1, 15);
    rows.push([d, st.i, 0, 0, 0, 0, 0, net, net, 0, 1]);     // [day, store, brand, type, region, source, session, net, gross, disc, orders]
  }
  STORE_ROWS.set(st.i, rows);
}
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Infinity, isFinite, RegExp, Error,
  M, STORE_ROWS, ROLL: null, PERIOD: { key: K }, S: {},
  num: v => Math.round(v).toLocaleString('en-IN'),
  toDate: k => dt(k), monStart: monStartK, monEnd: monEndK, shiftMonths: shiftMonthsK,
  windowOf: (kind, k) => (kind === 'daily' ? [k, k] : kind === 'weekly' ? [k, k + 6] : [monStartK(monIdx(k)), monEndK(monIdx(k))]),
  salesPass: () => true, salesPeriodView: () => '', render: () => {}, loadGz: () => Promise.reject(new Error('no')),
  setTimeout: () => {},
  document: { addEventListener() {}, getElementById: () => null, createElement: () => ({ style: {}, remove() {} }),
              head: { appendChild() {} }, body: { appendChild() {} } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'insights.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
const FB = ctx.window.FB_INS;
FB.INS.loaded = true;

// 1. the comparison windows of each tab
const kd = FB.insKeys('daily', Kd);
check('Daily: WoW, L2W, MoM and YoY, and no L3W', kd.wow === Kd - 7 && kd.l2w === Kd - 14 && kd.l3w === undefined && kd.mom !== undefined && kd.yoy !== undefined);
const kw = FB.insKeys('weekly', Kw);
check('Weekly: L3W is three weeks back', kw.l3w === Kw - 21 && kw.l2w === Kw - 14);
const km = FB.insKeys('monthly', K);
check('Monthly: MoM is the previous month, same day', km.mom === key(2026, 10, 15), `${km.mom}`);
check('Monthly: YoY is the same month last year (not 12 days back)', km.yoy === key(2025, 11, 15), `${km.yoy}`);

// 2. the Monthly trailing periods are whole months
const tr = FB.insTrailing(K);
check('Last Month is October 2026', tr.lm.base[0] === monStartK(21) && tr.lm.base[1] === monEndK(21));
check('Last Month is compared with September 2026', tr.lm.prev[0] === monStartK(20) && tr.lm.prev[1] === monEndK(20));
check('L6M is the six months to October, against May to October last year', tr.l6m.base[0] === monStartK(16) && tr.l6m.prev[1] === monEndK(15));

// 3. the figures of each store (rupees; each month is 10 x month index for Yelahanka)
const list = FB.insStores('monthly', K, 'all');
const yel = list.find(s => s.name === 'Yelahanka'), hos = list.find(s => s.name === 'Hosur');
check('Yelahanka Last Month: 210 against 200 (+5.0%)', yel.trail.lm.base === 210 && yel.trail.lm.prev === 200);
check('Yelahanka L2M: 410 against 370', yel.trail.l2m.base === 410 && yel.trail.l2m.prev === 370);
check('Yelahanka L4M: 780 against 620', yel.trail.l4m.base === 780 && yel.trail.l4m.prev === 620);
check('Yelahanka L6M: 1,110 against 750', yel.trail.l6m.base === 1110 && yel.trail.l6m.prev === 750);
check('Hosur has no September: its Last Month has no comparison', hos.trail.lm.base === 30 && hos.trail.lm.prev === null);
check('the store MoM is October (210) against November (220)', yel.momN === 210 && yel.cur === 220, `${yel.momN} ${yel.cur}`);

// 4. the area managers: only the stores with both figures are compared
const ams = FB.insAmRows(list, FB.INS_IDS.monthly);
const reazul = ams.find(a => a.name === 'Reazul'), akash = ams.find(a => a.name === 'Akash');
check('Reazul Last Month: 315 against 300', reazul.cmp.lm.base === 315 && reazul.cmp.lm.prev === 300);
check('Akash Last Month uses only Vellore (Hosur has no September): 20 against 20', akash.cmp.lm.base === 20 && akash.cmp.lm.prev === 20);

// 5. the pages: the columns of each tab
run("PERIOD.key = " + K);
const mhtml = vm.runInContext("salesPeriodView('monthly')", ctx);
check('Monthly tab: Last Month, L2M, L4M and L6M are on the page', mhtml.includes('>LM<') && mhtml.includes('>L2M<') && mhtml.includes('>L4M<') && mhtml.includes('>L6M<'));
check('Monthly tab: MoM and YoY are on the page', mhtml.includes('>MoM<') && mhtml.includes('>YoY<'));
check('Monthly tab: no WoW and no L2W anywhere', !mhtml.includes('WoW') && !mhtml.includes('L2W'));
run("PERIOD.key = " + Kw);
const whtml = vm.runInContext("salesPeriodView('weekly')", ctx);
check('Weekly tab: L2W and L3W are on the page', whtml.includes('L2W') && whtml.includes('L3W'));
check('Weekly tab: WoW is on the page too', whtml.includes('>WoW<') || whtml.includes('WoW'));
run("PERIOD.key = " + Kd);
const dhtml = vm.runInContext("salesPeriodView('daily')", ctx);
check('Daily tab: L2W is on the page, with no L3W', dhtml.includes('L2W') && !dhtml.includes('L3W'));
run("PERIOD.key = " + K);

// 6. the region table: the LM chip shows the last month's own sales and the growth
FB.REG.metric = 'lm';
const lmHtml = vm.runInContext("salesPeriodView('monthly')", ctx);
check('region chip LM: its own sales and the growth are the columns', lmHtml.includes('<th>LM sales</th>') && lmHtml.includes('<th>LM%</th>'));
FB.REG.metric = 'all';

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
