// index.html: Last Month and Last Year on the same weekday. Hand-worked: Mon 21 Dec 2026 is compared with Mon 22 Dec 2025
// (last year) and Mon 16 Nov 2026 (last month). Plus every day of 2026 for the weekday and the month. Run: node tests/test_same_weekday.js
const fs = require('fs'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const html = fs.readFileSync(path.join(__dirname, '..', 'site', 'index.html'), 'utf8');
const EPOCH = Date.UTC(2025, 0, 1), DAY = 864e5;
const src = html.slice(html.indexOf('function sameWeekdayShift'), html.indexOf('function buildDayTables'));
const sameWeekdayShift = new Function('toDate', 'dayOf', src + '; return sameWeekdayShift;')(
  i => new Date(EPOCH + i * DAY), ms => Math.round((ms - EPOCH) / DAY));
const toDate = i => new Date(EPOCH + i * DAY);
const dayOf = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - EPOCH) / DAY);
const wd = i => toDate(i).getUTCDay();
const ymd = i => toDate(i).toISOString().slice(0, 10);
const d21 = dayOf(2026, 12, 21);
check('21 Dec 2026 (Mon) vs last year: 22 Dec 2025, a Monday', sameWeekdayShift(d21, -12) === dayOf(2025, 12, 22) && wd(sameWeekdayShift(d21, -12)) === 1, ymd(sameWeekdayShift(d21, -12)));
check('21 Dec 2026 (Mon) vs last month: 16 Nov 2026, a Monday', sameWeekdayShift(d21, -1) === dayOf(2026, 11, 16) && wd(sameWeekdayShift(d21, -1)) === 1, ymd(sameWeekdayShift(d21, -1)));
check('Sun 27 Dec 2026 vs last year: a Sunday (27 Dec 2025 was a Saturday, not used)', wd(sameWeekdayShift(dayOf(2026, 12, 27), -12)) === 0 && ymd(sameWeekdayShift(dayOf(2026, 12, 27), -12)) === '2025-12-28', ymd(sameWeekdayShift(dayOf(2026, 12, 27), -12)));
let badWd = [], badMonth = [], maxLy = 0, maxLm = 0;
for (let d = dayOf(2026, 1, 1); d <= dayOf(2026, 12, 31); d++) {
  const a = sameWeekdayShift(d, -12), b = sameWeekdayShift(d, -1);
  if (wd(a) !== wd(d) || wd(b) !== wd(d)) badWd.push(ymd(d));
  if (toDate(a).getUTCFullYear() !== 2025) badMonth.push(ymd(d) + ' LY year');
  if (toDate(b).getUTCMonth() !== (toDate(d).getUTCMonth() + 11) % 12) badMonth.push(ymd(d) + ' LM month');
  const td = toDate(d);
  const sameLy = dayOf(td.getUTCFullYear() - 1, td.getUTCMonth() + 1, td.getUTCDate());
  const sameLm = Math.round((Date.UTC(td.getUTCFullYear(), td.getUTCMonth() - 1, td.getUTCDate()) - EPOCH) / DAY);
  maxLy = Math.max(maxLy, Math.abs(a - sameLy)); maxLm = Math.max(maxLm, Math.abs(b - sameLm));
}
check('every day of 2026: same weekday last year and last month', badWd.length === 0, badWd.slice(0, 3).join(' '));
check('every day of 2026: last year is in 2025 and last month is in the month before', badMonth.length === 0, badMonth.slice(0, 3).join(' '));
check('every day of 2026: the weekday-matched day is within 7 days of the same calendar date (last year and last month)', maxLy <= 7 && maxLm <= 7, 'max LY ' + maxLy + ', max LM ' + maxLm);
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
