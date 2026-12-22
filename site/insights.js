/* ============ Sales: top and bottom stores, area managers, and a store window (Daily, Weekly and Monthly tabs) ============
   Top and bottom stores come after the session table, with WoW, MoM and YoY growth.
   The area manager table lists each manager. Click a manager to open its stores.
   Click a store to open a window with its net sales by brand and source (against last week, or last month on the Monthly tab).
   Loaded last. It wraps salesPeriodView(). Everything is inside one function, so no name can clash with another script. */
(function () {
  const INS = { loaded: false, loading: false, error: null, amOpen: new Set(), store: null, channel: "all", done: 0, total: 0, cache: null };
  const INS_PARALLEL = 8;
  const insLoadingNote = () => `<span id="ins-progress">Loading store data${INS.total ? `: ${INS.done} of ${INS.total} stores` : ""}.</span>`;
  const INS_KINDS = ["daily", "weekly", "monthly"];
  const insEsc = s => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const insP = v => (v === null || !isFinite(v) ? "—" : (v >= 0 ? "+" : "−") + Math.abs(v).toFixed(1) + "%");
  const insC = v => (v === null || !isFinite(v) ? "var(--ink-2)" : v >= 0 ? "var(--up)" : "var(--down)");
  const insG = (cur, prev) => (cur === null || prev === null || !prev ? null : (cur / prev - 1) * 100);
  const insRs = v => (v === null ? "—" : "₹" + num(v));

  // Every store file, loaded once: several at a time, so the wait is not one file after another.
  // The channel chosen above the tables: all sources, Offline (In Store), or Online (every other source).
  const SALES_CH = { value: "all" };
  function chanOk(r) {
    const v = SALES_CH.value;
    if (v === "all") return true;
    const off = M.sources.indexOf("In Store");
    return v === "offline" ? r[5] === off : r[5] !== off;
  }
  function chanBar() {
    const btn = (v, label) => `<button data-chan="${v}" aria-pressed="${SALES_CH.value === v}">${label}</button>`;
    return `<div class="reg-filter chan-bar"><span class="muted">Channel:</span>${btn("all", "All sources")}` +
      `${btn("offline", "Offline (In Store)")}${btn("online", "Online (other sources)")}</div>`;
  }

  function insProgress() {
    const el = document.getElementById("ins-progress");
    if (el) el.textContent = `Loading store data: ${INS.done} of ${INS.total} stores.`;
  }
  async function insLoad() {
    if (INS.loaded || INS.loading || !M) return;
    INS.loading = true;
    INS.error = null;
    const todo = M.stores.filter(s => !STORE_ROWS.has(s.i));
    INS.total = todo.length;
    INS.done = 0;
    let next = 0;
    const worker = async () => {
      while (next < todo.length) {
        const s = todo[next++];
        const data = await loadGz(`data/stores/${s.i}.json.gz`);
        STORE_ROWS.set(s.i, data.rows);
        INS.done++;
        insProgress();
      }
    };
    try {
      await Promise.all(Array.from({ length: Math.min(INS_PARALLEL, todo.length) }, worker));
      INS.loaded = true;
    } catch (err) {
      INS.error = err.message;
    }
    INS.loading = false;
    if (typeof ROLL !== "undefined" && ROLL) render();
  }

  // Start the store files as soon as the page's main data is in, so they are ready when a table is opened.
  (function insPrefetch(tries) {
    if (typeof M !== "undefined" && M && M.stores && typeof ROLL !== "undefined" && ROLL) {
      insLoad();
      return;
    }
    if (tries < 600) setTimeout(() => insPrefetch(tries + 1), 100);
  })(0);

  // Same day: the same weekday in the same week of the month, `backMonths` months earlier.
  // Weeks run Monday to Sunday and week 1 is the week that holds the 1st. If that weekday falls outside the target
  // month, the nearest week inside it is used. Example: Thu 19 Nov 2026 (week 4) is Thu 20 Nov 2025, and Thu 22 Oct 2026.
  function insSameWeekday(d, backMonths) {
    const dt = toDate(d);
    const dom = dt.getUTCDate();
    const monIdx = v => (v + 6) % 7;                       // Monday = 0 ... Sunday = 6
    const offOf = key => monIdx(toDate(monStart(key)).getUTCDay());
    const curKey = insMonthKey(d), tKey = curKey - backMonths;
    const w = Math.floor((dom - 1 + offOf(curKey)) / 7);   // week of the month, from 0
    const wd = monIdx(dt.getUTCDay());
    const days = monEnd(tKey) - monStart(tKey) + 1;
    let day = 1 - offOf(tKey) + 7 * w + wd;
    if (day < 1) day += 7;
    if (day > days) day -= 7;
    return monStart(tKey) + day - 1;
  }

  // Comparison periods. Daily: last week (WoW), two weeks back (L2W), the same weekday last month (MoM) and last year (YoY).
  // Weekly: the same, and three weeks back (L3W). Monthly: last month (MoM) and the same month last year (YoY); the trailing
  // periods (Last Month, L2M, L4M, L6M) are in insTrailing.
  function insKeys(kind, key) {
    if (kind === "daily") return { wow: key - 7, l2w: key - 14, l3w: key - 21, mom: insSameWeekday(key, 1), yoy: insSameWeekday(key, 12) };
    if (kind === "weekly") return { wow: key - 7, l2w: key - 14, l3w: key - 21, mom: insSameWeekday(key, 1), yoy: insSameWeekday(key, 12) };
    return { wow: null, l2w: null, l3w: null, mom: insBack(key, 1), yoy: insBack(key, 12) };
  }
  // The comparison columns of each tab, in order. The Monthly tab has no week.
  const INS_IDS = {
    daily: ["wow", "l2w", "l3w", "mom", "yoy"],
    weekly: ["wow", "l2w", "l3w", "mom", "yoy"],
    monthly: ["mom", "yoy", "lm", "l2m", "l4m", "l6m"]
  };
  const REG_TRAIL = ["lm", "l2m", "l4m", "l6m"];
  const REG_LABEL = { wow: "WoW", l2w: "L2W", l3w: "L3W", mom: "MoM", yoy: "YoY", lm: "LM", l2m: "L2M", l4m: "L4M", l6m: "L6M" };

  // Net sales (rupees) over a range of days, with the page filters and an optional extra test; null when there are no rows.
  function insNet(rows, from, to, extra) {
    let t = 0, any = false;
    for (const r of rows) {
      if (r[0] < from || r[0] > to || !salesPass(r) || !chanOk(r)) continue;
      if (extra && !extra(r)) continue;
      t += r[7]; any = true;
    }
    return any ? t / 100 : null;
  }

  // Month to date: the 1st of the month up to the reference day (the selected day; the end of the week or month on
  // the Weekly and Monthly tabs, but never after the last day of data). MoM and YoY compare the same days last month and last year.
  const insMonthKey = d => (toDate(d).getUTCFullYear() - 2025) * 12 + toDate(d).getUTCMonth();
  const insIsMonthEnd = d => d === monEnd(insMonthKey(d));
  function insBack(ref, back) {
    if (insIsMonthEnd(ref)) return monEnd(insMonthKey(ref) - back);
    return shiftMonths(ref, -back);
  }
  function insMtdWindows(kind, key) {
    const ref0 = kind === "monthly" ? monEnd(insMonthKey(key)) : kind === "weekly" ? key + 6 : key;
    const ref = Math.min(ref0, M.last_day);
    const span = d => [monStart(insMonthKey(d)), d];
    return { cur: span(ref), mom: span(insBack(ref, 1)), yoy: span(insBack(ref, 12)) };
  }

  // The Monthly tab's trailing periods, from the selected month. Each has the base period and the period it is compared
  // with: Last Month is the month before the selected one, against the month before that; L2M, L4M and L6M are the last
  // 2, 4 and 6 months, against the 2, 4 and 6 months before them.
  function insTrailing(key) {
    const mi = insMonthKey(key);
    const span = (a, b) => [monStart(a), monEnd(b)];
    return {
      lm: { base: span(mi - 1, mi - 1), prev: span(mi - 2, mi - 2) },
      l2m: { base: span(mi - 2, mi - 1), prev: span(mi - 4, mi - 3) },
      l4m: { base: span(mi - 4, mi - 1), prev: span(mi - 8, mi - 5) },
      l6m: { base: span(mi - 6, mi - 1), prev: span(mi - 12, mi - 7) }
    };
  }

  // One line per store: the current period, its comparisons (the net sales and the previous figure of each), and the
  // month-to-date figures. channel: "all", "offline" (the In Store source) or "online" (every other source).
  function insStores(kind, key, channel) {
    const ck = `${kind}|${key}|${channel}`;
    if (INS.cache && INS.cache.has(ck)) return INS.cache.get(ck);
    const result = insStoresCalc(kind, key, channel);
    if (INS.cache) INS.cache.set(ck, result);
    return result;
  }
  function insStoresCalc(kind, key, channel) {
    const off = M.sources.indexOf("In Store");
    const pick = channel === "offline" ? (r => r[5] === off) : channel === "online" ? (r => r[5] !== off) : null;
    const chNet = (rows, from, to) => insNet(rows, from, to, pick);
    const K = insKeys(kind, key);
    const win = k => (k === null || k === undefined ? null : windowOf(kind, k));
    const cur = win(key), w = win(K.wow), w2 = win(K.l2w), w3 = win(K.l3w), m = win(K.mom), y = win(K.yoy);
    const mt = insMtdWindows(kind, key);
    const tr = kind === "monthly" ? insTrailing(key) : null;
    const out = [];
    for (const s of M.stores) {
      const rows = STORE_ROWS.get(s.i);
      if (!rows) continue;
      const c = chNet(rows, cur[0], cur[1]);
      if (c === null) continue;
      const trail = {};
      if (tr) for (const id of REG_TRAIL) {
        trail[id] = { base: chNet(rows, tr[id].base[0], tr[id].base[1]), prev: chNet(rows, tr[id].prev[0], tr[id].prev[1]) };
      }
      out.push({
        i: s.i, name: s.name, a: s.a, cur: c,
        wowN: w ? chNet(rows, w[0], w[1]) : null,
        l2wN: w2 ? chNet(rows, w2[0], w2[1]) : null,
        l3wN: w3 ? chNet(rows, w3[0], w3[1]) : null,
        momN: m ? chNet(rows, m[0], m[1]) : null,
        yoyN: y ? chNet(rows, y[0], y[1]) : null,
        mtdCur: chNet(rows, mt.cur[0], mt.cur[1]),
        mtdMom: chNet(rows, mt.mom[0], mt.mom[1]),
        mtdYoy: chNet(rows, mt.yoy[0], mt.yoy[1]),
        trail
      });
    }
    return out;
  }

  // The comparison of a store for the insights tables: the day (or the month) against its comparison period.
  function tblCmp(s, id) {
    if (REG_TRAIL.includes(id)) return s.trail[id];
    return { base: s.cur, prev: s[id + "N"] };
  }
  const rowCmp = (s, ids) => Object.fromEntries(ids.map(id => [id, tblCmp(s, id)]));
  // Sums for a list of stores, for each comparison: only the stores that have both figures, so the growth is like for like.
  // "shown" is the period's own total over every store that has it, so a trailing month shows its sales even when the
  // comparison month has no data; the growth still uses only the stores that have both figures.
  function insCmpSum(list, ids, cmpOf) {
    const out = {};
    for (const id of ids) {
      const all = list.map(s => cmpOf(s, id)).filter(c => c && c.base !== null);
      const pairs = all.filter(c => c.prev !== null);
      const shown = all.length ? all.reduce((t, c) => t + c.base, 0) : null;
      out[id] = pairs.length
        ? { base: pairs.reduce((t, c) => t + c.base, 0), prev: pairs.reduce((t, c) => t + c.prev, 0), shown }
        : { base: null, prev: null, shown };
    }
    return out;
  }
  // Top and bottom stores, ranked by WoW growth on the Daily and Weekly tabs, and by MoM growth on the Monthly tab.
  function insTopBottom(list, kind) {
    const id = kind === "monthly" ? "mom" : "wow";
    const g = s => { const c = tblCmp(s, id); return insG(c.base, c.prev); };
    const ranked = list.filter(s => s.cur > 0 && g(s) !== null).map(s => ({ s, g: g(s) })).sort((p, q) => q.g - p.g);
    return { cmp: kind === "monthly" ? "MoM" : "WoW", top: ranked.slice(0, 5), bottom: ranked.slice(5).slice(-5).reverse() };
  }
  // Totals per area manager, with its stores (largest first).
  function insAmRows(list, ids) {
    const out = [];
    (M.ams || []).forEach((name, a) => {
      const st = list.filter(s => s.a === a);
      if (!st.length) return;
      out.push({ a, name, cur: st.reduce((t, s) => t + (s.cur || 0), 0), cmp: insCmpSum(st, ids, tblCmp), stores: st.slice().sort((p, q) => q.cur - p.cur) });
    });
    return out.filter(x => x.cur > 0).sort((p, q) => q.cur - p.cur);
  }
  const insGrowthCell = g => `<td style="color:${insC(g)}">${insP(g)}</td>`;
  // One row: the net sales, then the growth of each comparison of the tab.
  function insCells(cur, cmp, ids) {
    return `<td>${insRs(cur)}</td>` + ids.map(id => {
      const c = cmp[id] || { base: null, prev: null };
      return insGrowthCell(insG(c.base, c.prev));
    }).join("");
  }
  function insTable(first, body, ids) {
    const heads = ids.map(id => `<th>${REG_LABEL[id]}</th>`).join("");
    return `<div class="scroll"><table class="tbl"><thead><tr><th>${first}</th><th>Net ₹</th>${heads}</tr></thead>` +
      `<tbody>${body}</tbody></table></div>`;
  }
  const insStoreRow = (x, ids) => `<tr><td>${insEsc(x.s.name)}</td>${insCells(x.s.cur, rowCmp(x.s, ids), ids)}</tr>`;

  // Area managers, with three column groups side by side: All sales, Offline (In Store) and Online (other sources).
  // Each group shows Net and the comparisons of the tab. Click a manager to see its stores.
  function insAmTable(kind, key, ids) {
    // One table, for the channel chosen above (All sales, Offline or Online).
    const ch = SALES_CH.value;
    const groups = [[ch, ch === "offline" ? "Offline (In Store)" : ch === "online" ? "Online (other sources)" : "All sales"]];
    const per = groups.map(([ch, label]) => {
      const list = insStores(kind, key, ch);
      return { ch, label, list, ams: insAmRows(list, ids) };
    });
    if (!per[0].ams.length) return `<p class="muted">No sales by area manager for this period.</p>`;
    const sumOf = list => ({ cur: list.reduce((t, s) => t + (s.cur || 0), 0), cmp: insCmpSum(list, ids, tblCmp) });
    const blank = `<td class="muted">—</td>`.repeat(1 + ids.length);
    const cellsOf = x => (x ? insCells(x.cur, x.cmp, ids) : blank);
    const storeCell = (list, i) => { const st = list.find(s => s.i === i); return st ? { cur: st.cur, cmp: rowCmp(st, ids) } : null; };
    const head1 = `<tr><th rowspan="2">Area manager</th>${per.map(p => `<th colspan="${1 + ids.length}">${p.label}</th>`).join("")}</tr>`;
    const head2 = `<tr>${per.map(() => `<th>Net ₹</th>` + ids.map(id => `<th>${REG_LABEL[id]}</th>`).join("")).join("")}</tr>`;
    const totals = per.map(p => (p.list.length ? sumOf(p.list) : null));
    let body = `<tr class="reg-total"><td>All areas</td>${totals.map(cellsOf).join("")}</tr>`;
    for (const x0 of per[0].ams) {
      const open = INS.amOpen.has(x0.a);
      const perAm = per.map(p => p.ams.find(x => x.a === x0.a) || null);
      body += `<tr class="ins-am"><td><button data-ins-am="${x0.a}">${open ? "▾" : "▸"} ${insEsc(x0.name)}</button></td>${perAm.map(cellsOf).join("")}</tr>`;
      if (open) {
        for (const s0 of x0.stores) {
          const perSt = per.map(p => storeCell(p.list, s0.i));
          body += `<tr class="ins-st"><td><button data-ins-store="${s0.i}">${insEsc(s0.name)}</button></td>${perSt.map(cellsOf).join("")}</tr>`;
        }
      }
    }
    return `<div class="scroll"><table class="tbl ins-groups"><thead>${head1}${head2}</thead><tbody>${body}</tbody></table></div>` +
      (M.sources.indexOf("In Store") < 0 ? `<p class="muted">The data has no In Store source, so the Offline columns are empty.</p>` : "");
  }

  // The store window: net sales by brand and source, with growth against the comparison period.
  function insDetail(kind, key) {
    if (INS.store === null) return "";
    const s = M.stores.find(x => x.i === INS.store);
    const rows = STORE_ROWS.get(INS.store);
    if (!s || !rows) return "";
    const K = insKeys(kind, key);
    const cmpKey = kind === "monthly" ? K.mom : K.wow;
    const cur = windowOf(kind, key), cmp = windowOf(kind, cmpKey);
    const sources = M.sources.map((_, j) => j);
    const cell = (b, j) => {
      const f = r => r[2] === b && r[5] === j;
      const c = insNet(rows, cur[0], cur[1], f), p = insNet(rows, cmp[0], cmp[1], f);
      if (c === null) return `<td class="muted">—</td>`;
      return `<td>${insRs(c)}<br><span style="color:${insC(insG(c, p))}">${insP(insG(c, p))}</span></td>`;
    };
    const body = M.brands.map((_, b) => {
      const any = sources.some(j => insNet(rows, cur[0], cur[1], r => r[2] === b && r[5] === j) !== null);
      return any ? `<tr><td>${insEsc(M.brands[b])}</td>${sources.map(j => cell(b, j)).join("")}</tr>` : "";
    }).join("");
    const vs = kind === "monthly" ? "last month" : "last week";
    return `<h2>${insEsc(s.name)}: by brand and source</h2>` +
      `<p class="sub">Net ₹ for this period, with growth against ${vs}.</p>` +
      `<div class="scroll"><table class="tbl"><thead><tr><th>Brand</th>${sources.map(j => `<th>${insEsc(M.sources[j] === "In Store" ? "Offline" : M.sources[j])}</th>`).join("")}</tr></thead>` +
      `<tbody>${body || `<tr><td colspan="${sources.length + 1}" class="muted">No sales for this store in this period.</td></tr>`}</tbody></table></div>`;
  }

  // The window is drawn over the page, so it is seen wherever the store was clicked. It is refreshed on every redraw.
  function insOverlay(kind, key) {
    let el = document.getElementById("ins-overlay");
    if (INS.store === null) {
      if (el && el.remove) el.remove();
      return;
    }
    if (!el) {
      el = document.createElement("div");
      el.id = "ins-overlay";
      document.body.appendChild(el);
    }
    el.innerHTML = `<div class="ins-backdrop" data-ins-close="1"></div>` +
      `<div class="ins-window" role="dialog" aria-modal="true"><button class="ins-close" data-ins-close="1">Close ×</button>` +
      `${insDetail(kind, key)}</div>`;
  }

  function insBlock(kind, key) {
    if (!M || !M.stores || !M.stores.length) {
      return `<section class="block"><h2>Top and bottom stores</h2><p class="muted">The store list is missing from the data. ` +
        `Rebuild the data with the new build_site.py, then reload.</p></section>`;
    }
    if (INS.error) {
      return `<section class="block"><h2>Top and bottom stores</h2><p class="muted">Store data could not be loaded: ${insEsc(INS.error)}. Reload the page.</p></section>`;
    }
    if (!INS.loaded) {
      insLoad();
      return `<section class="block"><h2>Top and bottom stores</h2><p class="muted">${insLoadingNote()}</p></section>`;
    }
    const ids = INS_IDS[kind];
    const list = insStores(kind, key);
    const tb = insTopBottom(list, kind);
    const topRows = tb.top.map(x => insStoreRow(x, ids)).join("");
    const bottomRows = tb.bottom.map(x => insStoreRow(x, ids)).join("");
    return `<section class="block"><h2>Top stores</h2>` +
      `<p class="sub">Ranked by ${tb.cmp} growth in net sales. Based on ${list.length} store(s) with sales in this period.</p>` +
      (topRows ? insTable("Store", topRows, ids) : `<p class="muted">No stores with sales in this period.</p>`) + `</section>` +
      `<section class="block"><h2>Bottom stores</h2><p class="sub">Ranked by ${tb.cmp} growth in net sales.</p>` +
      (bottomRows ? insTable("Store", bottomRows, ids) : `<p class="muted">Fewer than six stores have sales in this period.</p>`) + `</section>` +
      `<section class="block"><h2>By area manager</h2>` +
      `<p class="sub">Click a manager to see its stores. Click a store to see it by brand and source.</p>${insAmTable(kind, key, ids)}</section>`;
  }

  // Removes an older "By area manager" table from the page, so there is one table (this one).
  function insRemoveOldAm(html) {
    const idx = html.indexOf("By area manager");
    if (idx < 0) return html;
    const start = html.lastIndexOf("<section", idx);
    if (start < 0 || idx - start > 400) return html;
    const end = html.indexOf("</section>", idx);
    if (end < 0) return html;
    return html.slice(0, start) + html.slice(end + 10);
  }
  // Puts the block straight after the session table; at the end if the page has no session table.
  function insPlace(html, block) {
    const idx = html.indexOf("By session");
    if (idx < 0) return html + block;
    const end = html.indexOf("</section>", idx);
    if (end < 0) return html + block;
    return html.slice(0, end + 10) + block + html.slice(end + 10);
  }

  // Region and store performance. Daily: WoW and L2W. Weekly: WoW, L2W and L3W. Daily and Weekly also show MoM and YoY,
  // month to date (the 1st to the selected day) against the same days last month and last year. The Monthly tab has no
  // week: MoM and YoY, then the last month and the last 2, 4 and 6 months, each against the periods before it.
  const REG = { metric: "all" };
  // The comparison of a store for the region table: MoM and YoY are month to date against the same days.
  function regCmp(s, id) {
    if (REG_TRAIL.includes(id)) return s.trail[id];
    if (id === "mom" || id === "yoy") return { base: s.mtdCur, prev: id === "mom" ? s.mtdMom : s.mtdYoy };
    return { base: s.cur, prev: s[id + "N"] };
  }
  const regRow = (s, ids) => ({ cur: s.cur, mtdCur: s.mtdCur, cmp: Object.fromEntries(ids.map(id => [id, regCmp(s, id)])) });
  function regTotal(list, ids) {
    return { cur: list.reduce((t, s) => t + (s.cur || 0), 0), mtdCur: list.reduce((t, s) => t + (s.mtdCur || 0), 0), cmp: insCmpSum(list, ids, regCmp) };
  }
  // The columns for a choice: sales, month to date, and pairs (a comparison: the sales it is measured against, then the
  // growth). For the trailing periods the pair shows the period's own sales.
  function regLayout(kind, metric) {
    if (metric === "all") {
      if (kind === "monthly") return [{ t: "sales" }, ...INS_IDS.monthly.map(id => ({ t: "pair", id }))];
      const weeks = ["wow", "l2w", "l3w"];
      return [{ t: "sales" }, ...weeks.map(id => ({ t: "pair", id })), { t: "mtd" }, { t: "pair", id: "mom" }, { t: "pair", id: "yoy" }];
    }
    if (metric === "mom" || metric === "yoy") return kind === "monthly" ? [{ t: "sales" }, { t: "pair", id: metric }] : [{ t: "mtd" }, { t: "pair", id: metric }];
    return [{ t: "sales" }, { t: "pair", id: metric }];
  }
  function regHead(layout) {
    return layout.flatMap(c => (c.t === "sales" ? ["Sales"] : c.t === "mtd" ? ["MTD sales"] : [`${REG_LABEL[c.id]} sales`, `${REG_LABEL[c.id]}%`]));
  }
  function regCells(row, layout) {
    return layout.map(c => {
      if (c.t === "sales") return `<td>${insRs(row.cur)}</td>`;
      if (c.t === "mtd") return `<td>${insRs(row.mtdCur)}</td>`;
      const v = row.cmp[c.id] || { base: null, prev: null };
      const g = insG(v.base, v.prev);
      const shown = REG_TRAIL.includes(c.id) ? (v.shown !== undefined ? v.shown : v.base) : v.prev;
      return `<td>${insRs(shown)}</td><td style="color:${insC(g)}">${insP(g)}</td>`;
    }).join("");
  }
  function regBlock(kind, key) {
    if (!M || !M.stores || !M.stores.length) return "";
    if (!INS.loaded) return `<section class="block"><h2>Region and store performance</h2><p class="muted">${insLoadingNote()}</p></section>`;
    const ids = INS_IDS[kind];
    if (REG.metric !== "all" && !ids.includes(REG.metric)) REG.metric = "all";
    const regionOf = new Map(M.stores.map(s => [s.i, s.region || "Unmapped"]));
    const list = insStores(kind, key, SALES_CH.value).filter(s => s.cur > 0);
    const groups = new Map();
    for (const s of list) {
      const r = regionOf.get(s.i) || "Unmapped";
      if (!groups.has(r)) groups.set(r, []);
      groups.get(r).push(s);
    }
    const layout = regLayout(kind, REG.metric);
    const heads = regHead(layout);
    const span = 1 + heads.length;
    const regions = [...groups.entries()]
      .map(([name, rows]) => ({ name, rows: rows.slice().sort((p, q) => q.cur - p.cur), tot: regTotal(rows, ids) }))
      .sort((p, q) => q.tot.cur - p.tot.cur);
    const all = regTotal(list, ids);
    const headRow = `<tr><th>Store</th>${heads.map(h => `<th>${h}</th>`).join("")}</tr>`;
    const body = regions.map(g =>
      `<tr class="reg-head"><td colspan="${span}">${insEsc(g.name)}</td></tr>` +
      g.rows.map(s => `<tr><td>${insEsc(s.name)}</td>${regCells(regRow(s, ids), layout)}</tr>`).join("") +
      `<tr class="reg-total"><td>Total ${insEsc(g.name)}</td>${regCells(g.tot, layout)}</tr>`
    ).join("") + `<tr class="reg-total"><td>All regions</td>${regCells(all, layout)}</tr>`;
    const btn = (m, label) => `<button data-reg-metric="${m}" aria-pressed="${REG.metric === m}">${label}</button>`;
    const chips = ["all", ...ids].map(m => btn(m, m === "all" ? "All" : REG_LABEL[m])).join("");
    const sub = kind === "monthly"
      ? "MoM and YoY: the month against the previous month and the same month last year. Last Month, L2M, L4M and L6M: " +
        "the last 1, 2, 4 and 6 months, each against the periods before it."
      : `WoW, L2W and L3W: this period against the same period one, two and three weeks earlier. ` +
        `MoM and YoY: month to date (1st to the selected day) against the same days last month and last year.`;
    return `<section class="block"><h2>Region and store performance</h2>` +
      `<p class="sub">${sub}</p>` +
      `<div class="reg-filter">${chips}</div>` +
      `<div class="scroll"><table class="tbl"><thead>${headRow}</thead><tbody>${body || `<tr><td colspan="${span}" class="muted">No store sales in this period.</td></tr>`}</tbody></table></div>` +
      `</section>`;
  }

  const salesPeriodViewIns = salesPeriodView;
  salesPeriodView = function (kind) {
    const base = salesPeriodViewIns(kind);
    INS.cache = new Map();
    if (!INS_KINDS.includes(kind) || typeof PERIOD === "undefined" || !PERIOD || PERIOD.key == null) return base;
    let block;
    try {
      block = insBlock(kind, PERIOD.key) + regBlock(kind, PERIOD.key);
      insOverlay(kind, PERIOD.key);
    } catch (err) {
      block = `<section class="block"><h2>Top and bottom stores</h2><p class="muted">This block could not be built: ${insEsc(err.message)}</p></section>`;
    }
    return chanBar() + insPlace(insRemoveOldAm(base), block);
  };

  document.addEventListener("click", e => {
    const sc = e.target.closest && e.target.closest("[data-chan]");
    if (sc) {
      SALES_CH.value = sc.dataset.chan;
      render();
      return;
    }
    const ch = e.target.closest && e.target.closest("[data-ins-channel]");
    if (ch) {
      INS.channel = ch.dataset.insChannel;
      render();
      return;
    }
    const rm = e.target.closest && e.target.closest("[data-reg-metric]");
    if (rm) {
      REG.metric = rm.dataset.regMetric;
      render();
      return;
    }
    const close = e.target.closest && e.target.closest("[data-ins-close]");
    if (close) {
      INS.store = null;
      const el = document.getElementById("ins-overlay");
      if (el && el.remove) el.remove();
      render();
      return;
    }
    const am = e.target.closest && e.target.closest("[data-ins-am]");
    if (am) {
      const a = +am.dataset.insAm;
      if (INS.amOpen.has(a)) INS.amOpen.delete(a); else INS.amOpen.add(a);
      render();
      return;
    }
    const st = e.target.closest && e.target.closest("[data-ins-store]");
    if (st) {
      const i = +st.dataset.insStore;
      INS.store = INS.store === i ? null : i;
      render();
    }
  });

  (function insStyle() {
    if (document.getElementById("ins-style")) return;
    const st = document.createElement("style");
    st.id = "ins-style";
    st.textContent = `.ins-am button,.ins-st button{text-align:left;color:var(--brand);font-weight:600;padding:0}
.ins-st td:first-child{padding-left:18px}
.reg-filter{display:flex;gap:6px;flex-wrap:wrap;margin:8px 0 10px}
.reg-filter button{padding:6px 12px;border-radius:999px;border:1px solid var(--line);color:var(--ink-2);font-size:13px}
.reg-filter button[aria-pressed="true"]{background:var(--brand);border-color:var(--brand);color:#fff}
.reg-head td{background:var(--bg);font-weight:700;padding-top:12px}
.reg-total td{font-weight:700;border-top:2px solid var(--line)}
#ins-overlay{position:fixed;inset:0;z-index:50}
.ins-backdrop{position:absolute;inset:0;background:rgba(0,0,0,.45)}
.ins-window{position:absolute;left:50%;top:50%;transform:translate(-50%,-50%);width:min(960px,94vw);max-height:86vh;overflow:auto;background:var(--surface);color:var(--ink);border:1px solid var(--line);border-radius:14px;padding:16px 18px}
.ins-close{position:sticky;top:0;float:right;padding:6px 12px;border-radius:999px;border:1px solid var(--line);background:var(--bg);color:var(--ink);font-size:13px}`;
    document.head.appendChild(st);
  })();

  // For checks in the browser console and in the tests.
  window.FB_CHAN_OK = chanOk;
  window.FB_CHAN_BAR = chanBar;
  window.FB_SALES_CH = SALES_CH;
  // The Area manager table, with a chart of the same numbers (net by manager, for the channel chosen above) on top.
  const insAmTableOne = insAmTable;
  insAmTable = function (kind, key, ids) {
    const table = insAmTableOne(kind, key, ids);
    const ch = SALES_CH.value;
    const label = ch === "offline" ? "Offline (In Store)" : ch === "online" ? "Online (other sources)" : "All sales";
    const ams = insAmRows(insStores(kind, key, ch), ids);
    const top = ams.length && window.FB_DIM_CHARTS && FB_DIM_CHARTS.topChart
      ? FB_DIM_CHARTS.topChart(ams.map(x => ({ name: x.name, cur: x.cur, prev: 0 })), "Net by area manager, " + label) : "";
    return top + table;
  };
  window.FB_INS = { INS, insSameWeekday, lyDay: key => insSameWeekday(key, 12), lmDay: key => insSameWeekday(key, 1), insKeys, insTrailing, insStores, insAmRows, insTopBottom, tblCmp, regCmp, insCmpSum, insAmTable, insDetail, insBlock, insOverlay, insRemoveOldAm, insPlace, insLoad, insNet, insMtdWindows, regLayout, regBlock, INS_IDS, REG_LABEL, REG };
})();
