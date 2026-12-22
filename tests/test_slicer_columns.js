// The summary tables (By brand / region / source / session) on the Daily and Weekly tabs: the comparison columns, with
// hand-worked figures. Run from the repo root: node tests/test_slicer_columns.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAYMS = 864e5, BASE = Date.UTC(2025, 0, 1);
const toDate = d => new Date(BASE + d * DAYMS);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAYMS);
const shiftMonths = (d, n) => { const t = toDate(d); return Math.round((Date.UTC(t.getUTCFullYear(), t.getUTCMonth() + n, t.getUTCDate()) - BASE) / DAYMS); };
// row: [day, store, brand, type, region, source, session, net (rupees here), gross, disc, orders]
const sumOver = (rows, from, to, pass) => {
  const m = new Map();
  for (const r of rows) {
    if (r[0] < from || r[0] > to || !pass(r)) continue;
    const a = m.get(r[2]) || { net: 0, gross: 0, disc: 0, orders: 0 };
    a.net += r[7]; a.gross += r[8]; a.disc += r[9]; a.orders += r[10];
    m.set(r[2], a);
  }
  return m;
};
const total = (rows, from, to, pass) => rows.reduce((a, r) => (r[0] >= from && r[0] <= to && pass(r)
  ? { net: a.net + r[7], gross: a.gross + r[8], disc: a.disc + r[9], orders: a.orders + r[10] } : a), { net: 0, gross: 0, disc: 0, orders: 0 });
// The daily and weekly checks use separate rows, so a day in one window cannot also fall in the other.
let CURRENT = [];
const dailyRows = [], weeklyRows = [];
let rows = dailyRows;
const add = (day, brand, net, into) => into.push([day, 0, brand, 0, 0, 0, 0, net, net, 0, 1]);
const D = dayOf(2026, 12, 10), W = dayOf(2026, 12, 7);
// Daily: today, a week, two weeks, three weeks back, and the same date last month
add(D, 1, 1000, dailyRows); add(D, 2, 500, dailyRows);
add(D - 7, 1, 800, dailyRows); add(D - 7, 2, 400, dailyRows);
add(D - 14, 1, 700, dailyRows); add(D - 14, 2, 300, dailyRows);
add(D - 21, 1, 600, dailyRows); add(D - 21, 2, 200, dailyRows);
// Last month, the same weekday: Thu 5 Nov 2026 (not the same date, Thu 10 Nov, which must be ignored)
add(dayOf(2026, 11, 5), 1, 900, dailyRows); add(dayOf(2026, 11, 5), 2, 450, dailyRows);
add(shiftMonths(D, -1), 1, 5000, dailyRows); add(shiftMonths(D, -1), 2, 5000, dailyRows);
// Weekly: this week (7 to 13 Dec), the week before, and the two before that
add(W + 1, 1, 1000, weeklyRows);
add(W - 3, 1, 800, weeklyRows);
add(W - 10, 1, 700, weeklyRows);
add(W - 18, 1, 600, weeklyRows);
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error,
  EMPTY_A: { net: 0, gross: 0, disc: 0, orders: 0 },
  sumWins: (kind, key) => kind === 'daily'
    ? { c: 'Today', p: 'LW', cur: [key, key], prev: [key - 7, key - 7] }
    : { c: 'This Week', p: 'LW', cur: [key, key + 6], prev: [key - 7, key - 1] },
  baseSales: () => CURRENT, salesPass: () => true,
  aggByDim: (rs, from, to, pos, pass) => sumOver(rs, from, to, pass),
  aggFor: (rs, from, to, pass) => total(rs, from, to, pass),
  metrics: a => ({ net: a.net, txn: a.orders, discPct: a.gross ? (a.disc / a.gross) * 100 : 0, aov: a.orders ? a.net / a.orders : 0 }),
  rel: (c, p) => (p ? (c / p - 1) * 100 : null), pts: (c, p) => c - p,
  dlt: (g, unit) => (g === null ? '—' : g.toFixed(1) + unit),
  num: x => Math.round(x).toLocaleString('en-IN'), inr: x => '₹' + Math.round(x).toLocaleString('en-IN'),
  nameOf: (pos, k) => ({ 1: 'Frozen Bottle', 2: 'Madno' })[k] || '?',
  shiftMonths, render: () => {},
  FB_INS: { lmDay: () => dayOf(2026, 11, 5) },
  document: { addEventListener() {} }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'slicer.js'), 'utf8'), ctx);
const cellsOf = (html, name) => {
  const m = html.match(new RegExp('<tr[^>]*><td>' + name + '</td>([\\s\\S]*?)</tr>'));
  return m ? [...m[1].matchAll(/<td>([^<]*)<\/td>/g)].map(x => x[1]) : null;
};
const headsOf = html => [...html.matchAll(/<th>([^<]*)<\/th>/g)].map(x => x[1]);

CURRENT = dailyRows;
const daily = ctx.summaryTable('daily', D, 2);
const dHeads = headsOf(daily);
check('Daily headers: Today, LW, growth, then L2W, L3W and LM pairs',
  JSON.stringify(dHeads) === JSON.stringify(['', 'Today Net Rev', 'LW Net Rev', 'Growth %', 'L2W Net Rev', 'L2W %', 'L3W Net Rev', 'L3W %', 'LM Net Rev', 'LM %']), dHeads.join(' | '));
const fb = cellsOf(daily, 'Frozen Bottle');
check('Daily, Frozen Bottle: today 1,000; LW 800 (25.0%); L2W 700 (42.9%); L3W 600 (66.7%); LM 900 (11.1%)',
  JSON.stringify(fb) === JSON.stringify(['1,000', '800', '25.0%', '700', '42.9%', '600', '66.7%', '900', '11.1%']), (fb || []).join(' | '));
const md = cellsOf(daily, 'Madno');
check('Daily, Madno: today 500; LW 400 (25.0%); L3W 200 (150.0%); LM 450 (11.1%)',
  md && md[0] === '500' && md[2] === '25.0%' && md[5] === '200' && md[6] === '150.0%' && md[7] === '450' && md[8] === '11.1%', (md || []).join(' | '));
const tot = cellsOf(daily, 'Total');
check('Daily total: today 1,500, L3W 800 (87.5%), LM 1,350 on the same weekday last month', tot && tot[0] === '1,500' && tot[5] === '800' && tot[6] === '87.5%' && tot[7] === '1,350', (tot || []).join(' | '));

CURRENT = weeklyRows;
const weekly = ctx.summaryTable('weekly', W, 2);
const wHeads = headsOf(weekly);
check('Weekly headers: This Week, LW, growth, then L2W and L3W pairs (no LM)',
  JSON.stringify(wHeads) === JSON.stringify(['', 'This Week Net Rev', 'LW Net Rev', 'Growth %', 'L2W Net Rev', 'L2W %', 'L3W Net Rev', 'L3W %']), wHeads.join(' | '));
const wfb = cellsOf(weekly, 'Frozen Bottle');
check('Weekly, Frozen Bottle: this week 1,000; LW 800 (25.0%); L2W 700 (42.9%); L3W 600 (66.7%)',
  JSON.stringify(wfb) === JSON.stringify(['1,000', '800', '25.0%', '700', '42.9%', '600', '66.7%']), (wfb || []).join(' | '));

CURRENT = dailyRows;
vm.runInContext("SLICER.metric = 'dis'", ctx);
const dis = ctx.summaryTable('daily', D, 2);
const disHeads = headsOf(dis);
check('Dis % view: the comparison columns say "change" and the L3W pair is there',
  disHeads.includes('L3W Dis %') && disHeads.includes('L3W change') && disHeads.includes('LM change'), disHeads.join(' | '));
vm.runInContext("SLICER.metric = 'net'", ctx);
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
