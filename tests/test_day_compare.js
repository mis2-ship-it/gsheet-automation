// Same weekday, not same date: last year (Mon to Mon) and last month. Hand-worked example: Mon 21 Dec 2026 is compared with
// Mon 22 Dec 2025 (last year) and Mon 16 Nov 2026 (last month). Plus every day of 2026 for the weekday and month rules.
// Run from the repo root: node tests/test_day_compare.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x.slice(0, 160) + ']' : '')); };
const DAYMS = 864e5, BASE = Date.UTC(2025, 0, 1);
const toDate = d => new Date(BASE + d * DAYMS);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAYMS);
const monthKey = d => (toDate(d).getUTCFullYear() - 2025) * 12 + toDate(d).getUTCMonth();
const monStart = mk => Math.round((Date.UTC(2025 + Math.floor(mk / 12), ((mk % 12) + 12) % 12, 1) - BASE) / DAYMS);
const monEnd = mk => monStart(mk + 1) - 1;
const shiftMonths = (d, n) => { const t = toDate(d); return Math.round((Date.UTC(t.getUTCFullYear(), t.getUTCMonth() + n, t.getUTCDate()) - BASE) / DAYMS); };
const ctx = {
  console, Math, Number, String, Array, Object, Map, Set, JSON, Date, Intl, Error, isFinite,
  M: { stores: [], sources: ['Swiggy', 'In Store'], last_day: dayOf(2026, 12, 31) }, STORE_ROWS: new Map(), PERIOD: { key: null },
  render: () => {}, salesPeriodView: () => '', salesPass: () => true, toDate, monStart, monEnd, shiftMonths,
  windowOf: () => [0, 0], num: x => String(Math.round(x)),
  setTimeout: () => 0, clearTimeout: () => {}, fetch: () => new Promise(() => {}),
  document: { addEventListener() {}, getElementById() { return null; }, createElement() { return { textContent: '', id: '' }; }, head: { appendChild() {} } }
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', 'site', 'insights.js'), 'utf8'), ctx);
const FB = ctx.FB_INS;
const wd = d => toDate(d).getUTCDay();                               // 0 Sunday ... 6 Saturday
const ymd = d => toDate(d).toISOString().slice(0, 10);
const ly = dayOf(2026, 12, 21), lmK = dayOf(2026, 12, 21);
check('21 Dec 2026 (Mon) vs last year: 22 Dec 2025, a Monday', FB.lyDay(lmK) === dayOf(2025, 12, 22) && wd(FB.lyDay(lmK)) === 1, ymd(FB.lyDay(lmK)));
check('21 Dec 2026 (Mon) vs last month: 16 Nov 2026, a Monday', FB.lmDay(lmK) === dayOf(2026, 11, 16) && wd(FB.lmDay(lmK)) === 1, ymd(FB.lmDay(lmK)));
check('the old same-date comparison was 21 Dec 2025, a Sunday (not used now)', wd(dayOf(2025, 12, 21)) === 0);

let bad = [], maxLy = 0, maxLm = 0;
for (let d = dayOf(2026, 1, 1); d <= dayOf(2026, 12, 31); d++) {
  const a = FB.lyDay(d), b = FB.lmDay(d);
  if (wd(a) !== wd(d) || wd(b) !== wd(d)) bad.push(ymd(d) + ' weekday');
  if (monthKey(a) !== monthKey(d) - 12) bad.push(ymd(d) + ' LY month');
  if (monthKey(b) !== monthKey(d) - 1) bad.push(ymd(d) + ' LM month');
  if (!Number.isFinite(a) || !Number.isFinite(b)) bad.push(ymd(d) + ' NaN');
  maxLy = Math.max(maxLy, Math.abs(a - shiftMonths(d, -12)));
  maxLm = Math.max(maxLm, Math.abs(b - shiftMonths(d, -1)));
}
check('every day of 2026: the comparison day is the same weekday, in the right month', bad.length === 0, bad.slice(0, 3).join('; '));
check('every day of 2026: the comparison day is within 7 days of the same date (last year and last month)', maxLy <= 7 && maxLm <= 7, 'max LY ' + maxLy + ', max LM ' + maxLm);
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
