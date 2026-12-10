// Daily tab: the hourly sales trend, with its date filter, above the day table. Live tab: the same hour table.
// Hand-worked figures (paise in the rows). Run from the repo root: node tests/test_hourly_table.js
const fs = require('fs'), vm = require('vm'), path = require('path');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };
const DAY = 864e5, BASE = Date.UTC(2025, 0, 1);
const idx = (y, m, d) => Math.round((Date.UTC(y, m - 1, d) - BASE) / DAY);
const E = idx(2026, 12, 9), E7 = E - 7;
const page = fs.readFileSync(path.join(__dirname, 'fixtures', 'page_helpers.js'), 'utf8');
const dt = fs.readFileSync(path.join(__dirname, '..', 'site', 'daily-table.js'), 'utf8');
const live = fs.readFileSync(path.join(__dirname, '..', 'site', 'live.js'), 'utf8');
// hourly rows: [day, store, brand, type, region, source, session, hour, net, gross, disc, orders], paise. store 0 is In Store, store 1 Swiggy.
const HOURLY_ROWS = [
  [E, 0, 0, 0, 0, 0, 0, 0, 200000, 200000, 0, 1], [E, 0, 0, 0, 0, 0, 0, 1, 1000000, 1100000, 100000, 2], [E, 1, 0, 0, 0, 1, 0, 1, 500000, 500000, 0, 1],
  [E, 0, 0, 0, 0, 0, 0, 2, 900000, 900000, 0, 2], [E, 1, 0, 0, 0, 1, 0, 2, 400000, 400000, 0, 1], [E, 0, 0, 0, 0, 0, 0, 3, 300000, 300000, 0, 1],
  [E7, 0, 0, 0, 0, 0, 0, 0, 150000, 150000, 0, 1], [E7, 0, 0, 0, 0, 0, 0, 1, 800000, 800000, 0, 2], [E7, 1, 0, 0, 0, 1, 0, 1, 400000, 400000, 0, 1],
  [E7, 0, 0, 0, 0, 0, 0, 2, 800000, 800000, 0, 2], [E7, 1, 0, 0, 0, 1, 0, 2, 300000, 300000, 0, 1], [E7, 0, 0, 0, 0, 0, 0, 3, 300000, 300000, 0, 1],
  [E7, 1, 0, 0, 0, 1, 0, 3, 200000, 200000, 0, 1]];

function world(withLive) {
  const handlers = {};
  const ctx = {
    console, Math, Number, String, Array, Object, Map, Set, JSON, Date, RegExp, Error, isFinite, Promise, Infinity,
    salesPeriodView: kind => 'BASE:' + kind, render: () => {}, setPeriodBar: () => {}, fmtLong: () => 'Wed, 9 Dec, 2026',
    ensureHourly: () => Promise.resolve(),
    S: { type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', store: 'all' },
    M: { sources: ['In Store', 'Swiggy'], regions: ['KA', 'TN'], sessions: ['Lunch', 'Dinner'], stores: [], brands: ['Frozen Bottle'],
         last_day: E, has_live: !!withLive, live_day: E, live_as_of: '2026-12-09T10:15:00+05:30' },
    PERIOD: { kind: 'daily', key: E }, ROLL: { rows: [] }, STORE_ROWS: new Map(),
    document: { addEventListener: (t, f) => { handlers[t] = f; } }
  };
  ctx.window = ctx;
  vm.createContext(ctx);
  vm.runInContext(page, ctx);
  vm.runInContext(dt, ctx);
  if (withLive) vm.runInContext(live, ctx);
  vm.runInContext('HOURLY = ' + JSON.stringify(HOURLY_ROWS) + ';', ctx);
  return { ctx, handlers, run: s => vm.runInContext(s, ctx) };
}
const rowIn = (html, label) => { const a = html.indexOf('<td>' + label + '</td>'); return a < 0 ? '' : html.slice(a, html.indexOf('</tr>', a)); };

// ---- Daily tab ----
const w = world(false);
const html = w.run(`salesPeriodView('daily')`);
const hrStart = html.indexOf('Hourly sales trend'), dayStart = html.indexOf('Day-level performance');
const hr = html.slice(hrStart, dayStart);
check('the hourly trend comes first, above the day table', hrStart > -1 && hrStart < dayStart);
check('its date filter is set to the selected day', hr.includes('value="2026-12-09"') && hr.includes('data-hr-day'));
check('a chart of the hours is drawn', hr.includes('<svg') && hr.includes('Dashed line: the same hours last week'));
const h10 = rowIn(hr, '10 AM');
check('10 AM: sales ₹15,000, up 25.0% on last week', h10.includes('₹15,000') && h10.includes('25.0%'), h10);
check('10 AM: offline ₹10,000 and online ₹5,000', h10.includes('₹10,000') && h10.includes('₹5,000'));
check('10 AM: discount ₹1,000, Dis 6.3%', h10.includes('₹1,000') && h10.includes('6.3%'));
check('10 AM: 2 stores selling, 2 last week', h10.includes('<td>2 <span') && h10.includes('(LW 2)'));
check('the times read 10:00–11:00 for 10 AM', h10.includes('10:00–11:00'));
const h12 = rowIn(hr, '12 PM');
check('12 PM: ₹3,000, down 40.0%; 1 store selling against 2 last week', h12.includes('₹3,000') && h12.includes('40.0%') && h12.includes('<td>1 <span') && h12.includes('(LW 2)'), h12);
check('the hour table has 20 hours', (hr.match(/<tr><td>/g) || []).length === 20);
const tot = hr.slice(hr.indexOf('<tr class="tot">'));
check('total: ₹33,000 today and 11.9% up on last week (₹29,500)', tot.includes('₹33,000') && tot.includes('11.9%'), tot.slice(0, 200));
check('the total of stores selling is not added up', tot.includes('<td>—</td></tr>'));

// the date filter: another day, then a day with no hourly sales
w.handlers.change({ target: { dataset: { hrDay: '' }, value: '2026-12-02' } });
const other = w.run(`salesPeriodView('daily')`);
check('the date filter shows the chosen day: 2 Dec 2026, 10 AM ₹12,000', other.includes('value="2026-12-02"') && other.includes('₹12,000'));
w.handlers.change({ target: { dataset: { hrDay: '' }, value: '2026-12-08' } });
check('a day with no hourly sales says so', w.run(`salesPeriodView('daily')`).includes('There are no hourly sales for 8 Dec 2026.'));
w.handlers.change({ target: { dataset: { hrDay: '' }, value: '2026-12-09' } });

// the page filters: store 0 only
w.ctx.S.store = '0';
const sf = w.run(`salesPeriodView('daily')`);
const sh = sf.slice(sf.indexOf('Hourly sales trend'), sf.indexOf('Day-level performance'));
const s10 = rowIn(sh, '10 AM');
check('store filter: 10 AM is that store alone (₹10,000), 1 store selling', s10.includes('₹10,000') && s10.includes('<td>1 <span'), s10);
check('a filter is shown as a note', sf.includes('Filtered by the filters at the top of the page'));
w.ctx.S.store = 'all';

// ---- Live tab: the same hour table, stopping at the hour in progress ----
const tbl = w.run(`FB_DAYTABLE.hourTable(${E}, 1)`);
check('the live hour table stops at the hour in progress, and marks it', tbl.includes('(in progress)') && tbl.includes('10 AM') && !tbl.includes('12 PM'));
check('the hour in progress has no week-on-week change', rowIn(tbl, '10 AM').includes('(in progress)') && rowIn(tbl, '10 AM').includes('—'));

const L = world(true);
const lv = L.run(`salesLiveView()`);
check('the Live tab has the hourly sales in the same format', lv.includes('Hourly sales') && lv.includes('Stores selling') && lv.includes('Hour by hour'));
check('the Live hourly table stops at the hour in progress', lv.includes('(in progress)'));

console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
