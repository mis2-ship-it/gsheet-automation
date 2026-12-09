const fs = require('fs'), vm = require('vm');
const helpers = fs.readFileSync('/tmp/sales5/tests/page_helpers.js', 'utf8');
const trend = fs.readFileSync('/tmp/sales5/site/trend.js', 'utf8');
let pass = 0, fail = 0;
const check = (n, c, x = '') => { c ? pass++ : fail++; console.log((c ? 'PASS ' : 'FAIL ') + n + (x ? '  [' + x + ']' : '')); };

// ---- a small DOM with the parts the chart uses ----
function node(tag) {
  const n = { tagName: tag, id: '', className: '', innerHTML: '', children: [], parentNode: null, attrs: {}, textContent: '', style: {} };
  n.setAttribute = (k, v) => { n.attrs[k] = String(v); if (k === 'id') n.id = String(v); };
  n.getAttribute = k => (k in n.attrs ? n.attrs[k] : null);
  n.appendChild = c => { n.children.push(c); c.parentNode = n; return c; };
  n.insertBefore = (c, ref) => { if (c.parentNode) c.parentNode.removeChild(c); const i = ref ? n.children.indexOf(ref) : -1; if (i < 0) n.children.push(c); else n.children.splice(i, 0, c); c.parentNode = n; return c; };
  n.removeChild = c => { const i = n.children.indexOf(c); if (i >= 0) n.children.splice(i, 1); c.parentNode = null; return c; };
  Object.defineProperty(n, 'firstChild', { get() { return n.children[0] || null; } });
  n.classList = { toggle() {}, contains() { return false; } };
  return n;
}
const docEl = node('html'), head = node('head'), app = node('div');
app.className = 'app';
const listeners = {};
const store = new Map();
const ctx = { console, Intl, Date, Math, Map, Number, String, Array, JSON, Set, Object,
  S: { store: 'all', type: 'all', brand: 'all', region: 'all', source: 'all', session: 'all', sel: null },
  M: { last_day: 0 }, ROLL: { rows: [] }, STORE_ROWS: new Map(), renders: 0, innerWidth: 1400 };
ctx.render = () => { ctx.renders++; };
ctx.salesPeriodView = kind => 'BASE:' + kind;
ctx.localStorage = { getItem: k => (store.has(k) ? store.get(k) : null), setItem: (k, v) => store.set(k, String(v)) };
ctx.window = ctx;
ctx.matchMedia = q => ({ matches: q.indexOf('900') >= 0 ? ctx.innerWidth >= 900 : false, addEventListener() {} });
ctx.document = {
  documentElement: docEl, head,
  addEventListener(t, f) { (listeners[t] = listeners[t] || []).push(f); },
  createElement: tag => node(tag),
  getElementById(id) {
    const find = n => { if (n.id === id) return n; for (const c of n.children) { const r = find(c); if (r) return r; } return null; };
    return find(app) || find(head);
  },
  querySelector: sel => (sel === '.app' ? app : null),
};
const fire = (t, ev) => (listeners[t] || []).forEach(f => f(ev));
// A click or change target, with its data attributes (dataset names as the browser makes them)
function target(attrs, value) {
  const t = { attrs, value, dataset: {}, getAttribute: k => (k in attrs ? attrs[k] : null) };
  for (const k of Object.keys(attrs)) if (k.startsWith('data-')) t.dataset[k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase())] = attrs[k];
  t.closest = sel => { const m = sel.match(/^\[(data-[a-z-]+)\]$/); return m && m[1] in attrs ? t : null; };
  return { target: t };
}

vm.createContext(ctx);
vm.runInContext(helpers, ctx);
// ---- data: one row a day, 1 Jan 2025 to 7 Nov 2026 ----
const EPOCH = Date.UTC(2025, 0, 1), DAY = 86400000;
const last = Math.round((Date.UTC(2026, 10, 7) - EPOCH) / DAY);
const rows = [];
for (let d = 0; d <= last; d++) {
  const netR = 1000 + ((d * 37) % 500);
  rows.push([d, 0, d % 2, 0, 0, 0, 0, netR * 100, netR * 100 + 2000, ((d * 13) % 7) * 1000, 5 + (d % 4)]);
}
ctx.ROLL.rows = rows; ctx.M.last_day = last;
vm.runInContext(trend, ctx);
const run = s => vm.runInContext(s, ctx);
const netR = d => rows[d][7] / 100;
const day = (y, mo, d) => Math.round((Date.UTC(y, mo - 1, d) - EPOCH) / DAY);
const sumNet = (a, b) => { let t = 0; for (let d = a; d <= b; d++) t += netR(d); return t; };
const sumF = (a, b, i) => { let t = 0; for (let d = a; d <= b; d++) t += rows[d][i]; return t; };
const mk = (y, mo) => (y - 2025) * 12 + (mo - 1);
const NOV = mk(2026, 11), OCT = mk(2026, 10), SEP = mk(2026, 9), NOV25 = mk(2025, 11);
const close = (x, y, e = 1e-6) => Math.abs(x - y) <= e;
const pctDay = d => rows[d][9] / rows[d][8] * 100;

// ---- preferences: light is the default, layout Auto ----
run('chgApplyPrefs()');
check('light is the default theme', docEl.getAttribute('data-theme') === 'light');
check('layout defaults to Auto', docEl.getAttribute('data-layout') === 'auto');
// the switch is at the top, above the header
run('chgPrefBar()');
const bars = app.children.filter(c => c.id === 'fb-prefs');
check('the Light / Dark and layout switch is added once, above the header', bars.length === 1 && app.children[0] === bars[0]);
check('the switch shows Light selected', bars[0].innerHTML.includes('data-v="light" aria-pressed="true"'));
run('chgPrefBar()');
check('the switch is not duplicated when it is rebuilt', app.children.filter(c => c.id === 'fb-prefs').length === 1);
// dark, then back to light, is remembered
fire('click', target({ 'data-pref': 'theme', 'data-v': 'dark' }));
check('choosing Dark switches the theme and remembers it', docEl.getAttribute('data-theme') === 'dark' && store.get('fb-sales-theme-v2') === 'dark');
check('the switch shows Dark selected after the change', app.children[0].innerHTML.includes('data-v="dark" aria-pressed="true"'));
const rendersAfterDark = ctx.renders;
check('the page is redrawn when the theme changes', rendersAfterDark > 0);
fire('click', target({ 'data-pref': 'theme', 'data-v': 'light' }));
check('choosing Light switches back', docEl.getAttribute('data-theme') === 'light' && store.get('fb-sales-theme-v2') === 'light');

// ---- size: desktop and mobile ----
fire('click', target({ 'data-pref': 'layout', 'data-v': 'desktop' }));
check('layout Desktop is remembered', docEl.getAttribute('data-layout') === 'desktop' && store.get('fb-sales-layout') === 'desktop');
check('desktop: the chart is drawn 960 wide', chgSizeW() === 960, String(chgSizeW()));
run(`CHG_STATE.a = ${NOV}; CHG_STATE.b = ${OCT}`);
const desk = run(`chgBlock()`);
check('desktop: the block is full width (chg-wide)', desk.startsWith('<section class="chg chg-wide">'));
check('desktop: the chart viewBox is 960 wide', desk.includes('viewBox="0 0 960 340"'));
check('desktop: chart text is larger (12 for axis labels)', desk.includes('font-size="12"'));
fire('click', target({ 'data-pref': 'layout', 'data-v': 'mobile' }));
const mob = run(`chgBlock()`);
check('mobile: the block is capped at 420px (no chg-wide)', mob.startsWith('<section class="chg">'));
check('mobile: the chart viewBox is 360 wide', mob.includes('viewBox="0 0 360 210"'));
check('mobile: chart text is 8 for axis labels', mob.includes('font-size="8"'));
fire('click', target({ 'data-pref': 'layout', 'data-v': 'auto' }));
ctx.innerWidth = 1200;
check('auto: a wide screen gets the desktop size', chgSizeW() === 960);
ctx.innerWidth = 400;
check('auto: a phone gets the mobile size', chgSizeW() === 360);
function chgSizeW() { return run('chgSize().W'); }
ctx.innerWidth = 1400;

// ---- Month A and Month B ----
run('CHG_STATE.a = null; CHG_STATE.b = null; CHG_STATE.cmp = "dod"; CHG_STATE.metric = "sales"; CHG_STATE.wd = [0,1,2,3,4,5,6]');
run('chgBlock()');
check('Month A defaults to the month in progress (Nov 2026)', run('CHG_STATE.a') === NOV);
check('Month B defaults to the month before Month A (Oct 2026)', run('CHG_STATE.b') === OCT);
const gDef = run(`chgModel(${NOV}, ${OCT})`);
check('Nov to date: 7 actual days, the rest forecast', gDef.lastIdx === 6 && gDef.cur.slice(7).every(v => v === null));
// Month B chosen from the dropdown, not the previous month
fire('change', target({ 'data-chg-b': '' }, String(SEP)));
check('Month B can be chosen from the dropdown (September)', run('CHG_STATE.b') === SEP);
fire('change', target({ 'data-chg-b': '' }, String(OCT)));
// MoM and YoY buttons set Month B
run(`CHG_STATE.b = ${SEP}`);
fire('click', target({ 'data-chg': 'cmp', 'data-v': 'mom' }));
check('MoM button sets Month B to the month before Month A (Oct 2026)', run('CHG_STATE.b') === OCT && run('CHG_STATE.cmp') === 'mom');
fire('click', target({ 'data-chg': 'cmp', 'data-v': 'yoy' }));
check('YoY button sets Month B to the same month last year (Nov 2025)', run('CHG_STATE.b') === NOV25 && run('CHG_STATE.cmp') === 'yoy');
fire('click', target({ 'data-chg': 'cmp', 'data-v': 'dod' }));
run(`CHG_STATE.b = ${OCT}`);
check('DoD does not change Month B', run('CHG_STATE.b') === OCT);
// Month A picked from the dropdown
fire('change', target({ 'data-chg-a': '' }, String(OCT)));
check('Month A can be changed too (October, complete)', run('CHG_STATE.a') === OCT);
fire('change', target({ 'data-chg-a': '' }, String(NOV)));

// ---- growth labels on both lines ----
const gN = run(`chgModel(${NOV}, ${OCT})`);
check('DoD label on Month A: 3 Nov vs 27 Oct', close(gN.labA[2], (netR(day(2026, 11, 3)) / netR(day(2026, 10, 27)) - 1) * 100, 1e-6));
check('DoD label on Month B: 8 Oct vs 1 Oct (its own week before)', close(gN.labB[7], (netR(day(2026, 10, 8)) / netR(day(2026, 10, 1)) - 1) * 100, 1e-6));
check('Month B carries growth labels (count > 20 of 31 days)', gN.labB.filter(v => v !== null).length >= 20, String(gN.labB.filter(v => v !== null).length));
run(`CHG_STATE.cmp = "mom"`);
const gM = run(`chgModel(${NOV}, ${OCT})`);
check('MoM label on Month A: 4 Nov vs the same day of Oct', close(gM.labA[3], (netR(day(2026, 11, 4)) / netR(day(2026, 10, 4)) - 1) * 100, 1e-6));
check('MoM label on Month B: 4 Oct vs 4 Sep (its month before)', close(gM.labB[3], (netR(day(2026, 10, 4)) / netR(day(2026, 9, 4)) - 1) * 100, 1e-6));
run(`CHG_STATE.cmp = "wow"`);
const gW = run(`chgModel(${NOV}, ${OCT})`);
check('WoW labels on Month A only on Sundays (1 Nov, the week 26 Oct–1 Nov)', gW.labA[0] !== null && gW.labA.slice(1).every(v => v === null));
const wkEnd = day(2026, 10, 4);
check('WoW labels on Month B: 4 Oct is the week 28 Sep–4 Oct against 21–27 Sep', close(gW.labB[3], (sumNet(wkEnd - 6, wkEnd) / sumNet(wkEnd - 13, wkEnd - 7) - 1) * 100, 1e-6));
check('WoW labels on Month B are on its Sundays (4, 11, 18, 25 Oct)', gW.labB.filter(v => v !== null).length === 4);
run(`CHG_STATE.cmp = "dod"`);

// ---- forecast: same day of Month B × (1 + growth so far) ----
const g = run(`chgModel(${NOV}, ${OCT})`);
const growth = (sumNet(day(2026, 11, 1), day(2026, 11, 7)) / sumNet(day(2026, 10, 1), day(2026, 10, 7)) - 1);
check('forecast: 8 Nov = 8 Oct × (1 + Nov growth so far)', close(g.fc[7], netR(day(2026, 10, 8)) * (1 + growth), 1e-6));
check('forecast: 30 Nov = 30 Oct × (1 + growth so far)', close(g.fc[29], netR(day(2026, 10, 30)) * (1 + growth), 1e-6));
check('forecast: growth so far is shown as +x% (matches the data)', close(g.growthSoFar, growth * 100, 1e-6), g.growthSoFar.toFixed(2) + '%');
const restSum = g.fc.slice(7).reduce((s, v) => s + v, 0);
check('forecast month = to date + forecast days', close(g.fcTotal, sumNet(day(2026, 11, 1), day(2026, 11, 7)) + restSum, 1e-6));
check('forecast growth is against the whole of Month B (October)', close(g.fcGrowth, (g.fcTotal / sumNet(day(2026, 10, 1), day(2026, 10, 31)) - 1) * 100, 1e-6));
const hF = run(`chgBlock()`);
check('forecast is drawn (dotted line and forecast card)', hF.includes('class="cs-fc"') && hF.includes('Forecast · month end'));
check('the growth used in the forecast is written on the chart note', hF.includes('is Nov 2026\'s growth') || hF.includes("growth so far against the same days"));

// ---- metrics ----
run(`CHG_STATE.metric = "discPct"; CHG_STATE.cmp = "dod"`);
const gP = run(`chgModel(${NOV}, ${OCT})`);
check('Dis %: each day shows its Dis % value on Month A (not a change)', gP.labA.slice(0, 7).every((v, i) => close(v, pctDay(day(2026, 11, 1) + i), 1e-9)));
const pctA = sumF(day(2026, 11, 1), day(2026, 11, 7), 9) / sumF(day(2026, 11, 1), day(2026, 11, 7), 8) * 100;
const pctB = sumF(day(2026, 10, 1), day(2026, 10, 7), 9) / sumF(day(2026, 10, 1), day(2026, 10, 7), 8) * 100;
run(`CHG_STATE.cmp = "mom"`);
const gPm = run(`chgModel(${NOV}, ${OCT})`);
check('Dis % forecast: 8 Oct Dis % + the to-date difference in points', close(gPm.fc[7], pctDay(day(2026, 10, 8)) + (pctA - pctB), 1e-6));
check('Dis %: no growth text on the cards', !run('chgBlock()').includes(' vs Oct'));
run(`CHG_STATE.metric = "sales"; CHG_STATE.cmp = "dod"`);
run(`CHG_STATE.metric = "txn"`);
check('Transactions: the month counts orders', close(run(`chgModel(${OCT}, ${SEP}).curTotal`), sumF(day(2026, 10, 1), day(2026, 10, 31), 10), 1e-9));
run(`CHG_STATE.metric = "sales"`);
// ---- weekday tabs ----
run(`CHG_STATE.wd = [0]`);
const gMon = run(`chgModel(${NOV}, ${OCT})`);
check('weekday Mon: only 2 Nov is selected so far', gMon.selSum.days === 1 && gMon.selSum.n === 1);
check('weekday Mon: 2 Nov against 26 Oct', close(gMon.selSum.growth, (netR(day(2026, 11, 2)) / netR(day(2026, 10, 26)) - 1) * 100, 1e-6));
run(`CHG_STATE.wd = [0,1,2,3,4,5,6]`);
check('weekday tabs appear only for DoD', run('chgBlock()').includes('data-chg="wd"'));
run(`CHG_STATE.cmp = "mom"`);
check('weekday tabs hidden for MoM', !run('chgBlock()').includes('data-chg="wd"'));
run(`CHG_STATE.cmp = "dod"`);

// ---- colours and the month dropdown ----
run(`CHG_STATE.a = ${NOV}; CHG_STATE.b = ${OCT}`);
const html = run('chgBlock()');
check('no fixed light-grey colours in the chart (text is set by class)', !/fill="#(94a3b8|64748b|cbd5e1|9AA8C2|5E6D6A)"/i.test(html) && !/stroke="#(cbd5e1|94a3b8|d5dfdc)"/i.test(html));
check('the chart text colours come from the theme variables', html.includes('class="cs-ax"') && html.includes('class="cs-day"'));
check('Month B\'s growth labels use the comparison colour class', (html.includes('class="cs-up"') || html.includes('class="cs-down"')));
const css = head.children.find(c => c.id === 'chg-style').textContent;
check('dropdowns use the theme colours (light text on the surface, not black on black)', css.includes('.chg select{background:var(--surface);color:var(--ink)'));
check('dark mode sets the page colour scheme to dark', css.includes('html[data-theme="dark"]{color-scheme:dark'));
check('desktop width rule is in the styles (Desktop layout uses the full width)', css.includes('html[data-layout="desktop"] .app{max-width:none !important;width:100% !important'));
check('the chart legend shows Month A, Month B and Forecast', html.includes('(Month A)') && html.includes('(Month B)') && html.includes('lg-cmp'));
check('the summary shows the Month B card', html.includes('Month B · ') && html.includes('same days:'));
check('week cards: one per Mon–Sun week of Month A', (html.match(/class="chg-card"/g) || []).length === gN.weeks.length);
// ---- the monthly view ----
check('the monthly view shows the block above its content', run('salesPeriodView("monthly")').startsWith('<section class="chg'));
check('other views are unchanged', run('salesPeriodView("daily")') === 'BASE:daily');
// ---- Light / Dark / Auto for the whole app ----
fire('click', target({ 'data-pref': 'theme', 'data-v': 'auto' }));
check('Auto theme is chosen and remembered', docEl.getAttribute('data-theme') === 'auto' && store.get('fb-sales-theme-v2') === 'auto');
check('the switch shows Auto selected for the theme', app.children[0].innerHTML.includes('data-pref="theme" data-v="auto" aria-pressed="true"'));
check('the switch offers three theme choices (Light, Dark, Auto)', (app.children[0].innerHTML.match(/data-pref="theme"/g) || []).length === 3);
fire('click', target({ 'data-pref': 'theme', 'data-v': 'light' }));
check('Light is forced even on a dark device (data-theme light)', docEl.getAttribute('data-theme') === 'light');
const cssAll = head.children.find(c => c.id === 'chg-style').textContent;
check('Auto follows the device: dark colours only when the device is dark', cssAll.includes('@media (prefers-color-scheme:dark){html[data-theme="auto"]'));
check('Auto sets the browser colour scheme to light dark', cssAll.includes('html[data-theme="auto"]{color-scheme:light dark}'));
check('the base colours are the light ones (chart colour for light)', cssAll.includes(':root{--cmp:#6D28D9'));
// Dark, then Auto: the stored choice changes each time
fire('click', target({ 'data-pref': 'theme', 'data-v': 'dark' }));
check('Dark is chosen after Light', docEl.getAttribute('data-theme') === 'dark');
console.log(pass + ' passed, ' + fail + ' failed');
process.exit(fail ? 1 : 0);
