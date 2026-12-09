// Today's target on the Live tab: all sales, offline and online, one card each. Hand-worked figures (paise in the hourly rows).
// Run from the repo root: node tests/test_live_target.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const idx = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const iso = k => new Date(BASE + k * DAY).toISOString().slice(0, 10);
const DAYK = idx(2026, 12, 9), LW = DAYK - 7;
let targetRows = [{ date: '2026-12-09', total: 1000, off: 500, on: 500 }];
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, RegExp, Error, isFinite, Promise, Infinity,
  salesPeriodView: () => 'BASE', setPeriodBar: () => {}, render: () => {}, loadGz: () => Promise.reject(new Error('no')),
  inr: v => '₹' + Math.round(v), num: v => String(Math.round(v)), dlt: () => '', rel: () => 0, metrics: () => ({ net: 0, orders: 0, aov: 0, discPct: 0 }),
  S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
  M: { sources: ['In Store', 'Swiggy'], live_day: DAYK, has_live: true, live_as_of: '2026-12-09T09:00:00+05:30', stores: [], last_day: DAYK - 1 },
  FB_TARGET: {
    dtState: () => ({ rows: targetRows, error: null }),
    dtEnsure: () => Promise.resolve(targetRows),
    dtIso: k => iso(k)
  },
  document: { addEventListener: () => {} }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'live.js'), 'utf8'), ctx);
const run = s => vm.runInContext(s, ctx);
// hourly rows: [day, store, brand, type, region, source, session, hour, net paise, gross, disc, orders]
run(`HOURLY = [
  [${DAYK}, 0, 0, 0, 0, 1, 0, 0, 10000, 10000, 0, 1],   // today, hour 0: Swiggy ₹100
  [${DAYK}, 0, 0, 0, 0, 0, 0, 1, 20000, 20000, 0, 2],   // today, hour 1: In Store ₹200
  [${LW}, 0, 0, 0, 0, 0, 0, 0, 5000, 5000, 0, 1],       // last week, hour 0: In Store ₹50
  [${LW}, 0, 0, 0, 0, 0, 0, 1, 10000, 10000, 0, 2],     // last week, hour 1: In Store ₹100
  [${LW}, 0, 0, 0, 0, 0, 0, 2, 8000, 8000, 0, 2],       // last week, hour 2: In Store ₹80
  [${LW}, 0, 0, 0, 0, 0, 0, 3, 4000, 4000, 0, 1]        // last week, hour 3: In Store ₹40
];`);
const cut = 2, frac = 0.5;
const today = run(`liveNetByHour(${DAYK}, 'all')`), off = run(`liveNetByHour(${DAYK}, 'off')`), on = run(`liveNetByHour(${DAYK}, 'on')`);
check('the hour-by-hour net of today: all sales ₹100 then ₹200', today[0] === 10000 && today[1] === 20000);
check('offline is the In Store hours, online the other source', off[0] === 0 && off[1] === 20000 && on[0] === 10000 && on[1] === 0);

const lw = run(`liveNetByHour(${LW}, 'all')`);
const e = run(`liveEod(liveNetByHour(${DAYK}, 'all'), liveNetByHour(${LW}, 'all'), ${cut}, ${frac})`);
// so far ₹300 (₹100 + ₹200); last week's first two hours ₹150, so today runs at 2x; the rest is 2x last week's hour 2 (half of it, the hour in progress) and hour 3
check('end of day forecast of all sales: ₹460, net so far ₹300, last week ₹270', e.eod === 46000 && e.soFar === 30000 && e.lwDay === 27000, JSON.stringify(e));

const html = run(`liveTargetCards(${DAYK}, ${cut}, ${frac})`);
check('three cards: all sales, offline and online', html.includes('All sales:') && html.includes('Offline (in store):') && html.includes('Online:'));
check('all sales card: Achievable 46.0% of ₹1000; net so far ₹300 is 30.0% of target', html.includes('46.0%') && html.includes('₹300') && html.includes('30.0% of target'));
check('offline card: target ₹500, achievable 61.3% (forecast ₹306.67)', html.includes('Offline (in store): today\'s target ₹500') && html.includes('61.3%'));
check('online card: no online sales last week, so the forecast is what is sold (₹100), 20.0%', html.includes('Online: today\'s target ₹500') && html.includes('20.0%'));

// no target for the day
targetRows = [{ date: '2026-12-08', total: 1000, off: 500, on: 500 }];
check('no target for today says so', run(`liveTargetCards(${DAYK}, ${cut}, ${frac})`).includes('There is no target for 2026-12-09'));
targetRows = [{ date: '2026-12-09', total: 1000, off: 500, on: 500 }];

// with a filter set the target is not compared
ctx.S.brand = '1';
check('with a filter set, today\'s target says it is for all stores', run(`liveTargetCards(${DAYK}, ${cut}, ${frac})`).includes('shows only with no filter set'));
ctx.S.brand = 'all';

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
