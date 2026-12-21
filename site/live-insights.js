// The Live tab's insights, on top of the tab: how the day went, the good and bad places, the stores with zero sales, the
// stores doing less, the sources and sessions doing less, and where to focus. Complete hours only, against the same hours
// last week. It loads after live.js and am.js and wraps salesLiveView, so its blocks come before the tables.
(function () {
  if (typeof salesLiveView !== "function") return;
  const LI_DIMS = [[2, "Brand"], [4, "Region"], [5, "Source"], [6, "Session"]];
  const liGrowth = (now, before) => (before > 0 ? ((now - before) / before) * 100 : null);
  const liG = g => (g === null ? "—" : dlt(g, "%", true));
  const liRs = paise => "₹" + num(paise / 100);
  const liSigned = paise => (paise < 0 ? "−" : paise > 0 ? "+" : "") + liRs(Math.abs(paise));
  const storeName = i => { const s = M.stores.find(x => x.i === i); return s ? s.name : "Store " + i; };
  const storeAm = i => amName(amOfStore(i));
  const byGrowthAsc = (a, b) => (a.growth === null ? 1 : b.growth === null ? -1 : a.growth - b.growth);
  const tbl = (heads, body) => `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead><tbody>${body}</tbody></table></div>`;
  const sec = (title, sub, inner) => `<section class="block"><h2>${title}</h2>${sub ? `<p class="sub">${sub}</p>` : ""}${inner}</section>`;

  // The live stores: those with sales since the 1st of last month, from the page's own store history (STORE_ROWS). A store
  // with no sales since then is closed, and is left out of the zero-sales list. The 1st of the months comes from the page's
  // date label (fmtLong), so it stays right across month ends.
  const liDom = key => { const n = parseInt(String(fmtLong(key)).split(/[ ,]+/)[1], 10); return isNaN(n) ? null : n; };
  function liSince(day) {
    try {
      if (liDom(day) === null) return day - 31;
      let k = day;
      while (liDom(k) !== 1 && k > day - 40) k--;      // the 1st of this month
      k = k - 1;                                        // the last day of last month
      while (liDom(k) !== 1 && k > day - 80) k--;      // the 1st of last month
      return liDom(k) === 1 ? k : day - 31;
    } catch (e) {
      return day - 31;
    }
  }
  // A store's type and region, from its latest sales row, in the page's index numbers (the same as the sales rows).
  function liStoreAttr(i) {
    const rows = typeof STORE_ROWS !== "undefined" && STORE_ROWS ? STORE_ROWS.get(i) : null;
    if (!rows || !rows.length) return null;
    const last = rows.reduce((a, r) => (r[0] > a[0] ? r : a), rows[0]);
    return { type: last[3], region: last[4] };
  }
  // The store type and region filters apply to stores as they apply to sales: a store of another type or region is
  // not in the zero-sales list. Brand, source and session are sales filters, so a store with no sales of that brand is a zero.
  function liStoreOk(i) {
    if (S.type === "all" && S.region === "all") return true;
    const a = liStoreAttr(i);
    if (!a) return false;
    return (S.type === "all" || a.type === +S.type) && (S.region === "all" || a.region === +S.region);
  }
  const liDate = key => { try { return fmtLong(key); } catch (e) { return "day " + key; } };
  function liLive(day) {
    if (typeof STORE_ROWS === "undefined" || !STORE_ROWS || STORE_ROWS.size === 0) return null;
    const since = liSince(day), live = new Set();
    for (const [i, rows] of STORE_ROWS) if (rows.some(r => r[0] >= since && r[0] <= day && r[7] > 0)) live.add(i);
    return { live, since, loaded: STORE_ROWS.size, total: M.stores.length };
  }

  // One row per store (pos 1), brand, region, source or session: today's net and last week's, in the same complete hours.
  function liRows(pos, sa, sb) {
    const out = [];
    for (const k of new Set([...sa.keys(), ...sb.keys()])) {
      const a = sa.get(k) || blankA(), b = sb.get(k) || blankA();
      if (!a.net && !b.net) continue;
      out.push({ key: k, name: pos === 1 ? storeName(k) : nameOf(pos, k), net: a.net, lw: b.net, orders: a.orders,
                 growth: liGrowth(a.net, b.net), gap: a.net - b.net });
    }
    return out;
  }

  // Net by store and then by channel (source), for one day, in the same complete hours. Only the store type, brand, region
  // and session filters apply here, so every channel of a store shows even when a source filter is set. Source 0 is In Store.
  function rcaPass(r) {
    if (S.type !== "all" && r[3] !== +S.type) return false;
    if (S.brand !== "all" && r[2] !== +S.brand) return false;
    if (S.region !== "all" && r[4] !== +S.region) return false;
    if (S.session !== "all" && r[6] !== +S.session) return false;
    return true;
  }
  function storeSourceNet(day, cut) {
    const m = new Map();
    for (const r of HOURLY) {
      if (r[0] !== day || r[7] >= cut || !rcaPass(r)) continue;
      let s = m.get(r[1]);
      if (!s) m.set(r[1], s = new Map());
      let a = s.get(r[5]);
      if (!a) s.set(r[5], a = blankA());
      addRow(a, r);
    }
    return m;
  }
  const rcaSource = k => (k === 0 ? "In store" : nameOf(5, k) || "Source " + k);
  // Which channels of a store fell, worst first: "Swiggy no sales (last week ₹3,000)" or "Zomato −₹200 (▼ 33.3%)".
  function rcaText(store, today, last) {
    const a = today.get(store) || new Map(), b = last.get(store) || new Map();
    const parts = [];
    for (const k of new Set([...a.keys(), ...b.keys()])) {
      const now = a.get(k) || blankA(), before = b.get(k) || blankA();
      if (!before.net) continue;                       // no sales in these hours last week: nothing dropped
      if (!now.net) parts.push({ gap: -before.net, text: `${escA(rcaSource(k))} no sales (last week ${liRs(before.net)})` });
      else if (now.net < before.net) parts.push({ gap: now.net - before.net,
        text: `${escA(rcaSource(k))} ${liSigned(now.net - before.net)} ${liG(liGrowth(now.net, before.net))}` });
    }
    parts.sort((x, y) => x.gap - y.gap);
    return parts.length ? parts.map(p => p.text).join("; ") : "—";
  }
  window.FB_LIVE_RCA = { rcaText, storeSourceNet, liKpi };
  // The KPI cards on top of the Live tab: net, orders, average order and discount, against last week's same hours.
  function liKpi(t, l, mt, ml) {
    if (typeof document !== "undefined" && document.getElementById && !document.getElementById("li-kpi-style")) {
      const st = document.createElement("style");
      st.id = "li-kpi-style";
      st.textContent = ".li-kpis{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin:0 0 14px}" +
        ".li-kpi{border:1px solid var(--line);border-radius:12px;padding:12px 14px;background:var(--surface)}" +
        ".li-kl{font-size:12px;color:var(--ink-2)}.li-kv{font-size:22px;font-weight:700;color:var(--ink);margin-top:4px}" +
        ".li-kc{font-size:12px;color:var(--ink-2);margin-top:2px}" +
        "@media (max-width:760px){.li-kpis{grid-template-columns:repeat(2,minmax(0,1fr))}}";
      document.head.appendChild(st);
    }
    const card = (label, value, growth) =>
      `<div class="li-kpi"><div class="li-kl">${label}</div><div class="li-kv">${value}</div>` +
      `<div class="li-kc">vs last week ${growth}</div></div>`;
    const aov = t.orders ? t.net / t.orders : 0, aovL = l.orders ? l.net / l.orders : 0;
    const dPts = mt.discPct - ml.discPct;
    return `<div class="li-kpis">` +
      card("Net sales", liRs(t.net), liG(liGrowth(t.net, l.net))) +
      card("Orders", num(t.orders), liG(liGrowth(t.orders, l.orders))) +
      card("Average order", liRs(aov), liG(liGrowth(aov, aovL))) +
      card("Discount %", mt.discPct.toFixed(1) + "%", `${dPts > 0 ? "▲" : "▼"} ${Math.abs(dPts).toFixed(1)} pts`) +
      `</div>`;
  }

  function liView(day, cut) {
    const t = sumHours(hourTotals(day), 0, cut), l = sumHours(hourTotals(day - 7), 0, cut);
    const g = liGrowth(t.net, l.net);
    const mt = metrics(t), ml = metrics(l);
    const verdict = g === null ? "there were no sales last week in these hours"
      : g >= 0 ? `up ${g.toFixed(1)}% on last week's same hours` : `down ${Math.abs(g).toFixed(1)}% on last week's same hours`;
    const sa = hourlyDim(day, cut, 1), sb = hourlyDim(day - 7, cut, 1);
    const dims = LI_DIMS.map(([pos, label]) => ({ label, rows: liRows(pos, hourlyDim(day, cut, pos), hourlyDim(day - 7, cut, pos)) }));
    const live = liLive(day);
    const zero = live ? M.stores.filter(st => live.live.has(st.i) && liStoreOk(st.i) && !((sa.get(st.i) || blankA()).net))
      .map(st => ({ name: st.name, am: storeAm(st.i), lw: (sb.get(st.i) || blankA()).net }))
      .sort((x, y) => y.lw - x.lw) : [];
    const less = liRows(1, sa, sb).filter(r => r.net > 0 && r.lw > 0 && r.growth < 0).sort(byGrowthAsc);
    const rcaToday = storeSourceNet(day, cut), rcaLast = storeSourceNet(day - 7, cut);
    const gb = dims.map(d => {
      const ranked = d.rows.filter(r => r.growth !== null && r.net > 0 && r.lw > 0).sort((a, b) => b.growth - a.growth);
      return { label: d.label, good: ranked.filter(r => r.growth > 0).slice(0, 2), bad: ranked.filter(r => r.growth < 0).slice(-2).reverse() };
    });
    const names = list => (list.length ? list.map(r => `${escA(r.name)} ${liG(r.growth)}`).join(", ") : "—");

    const focus = [];
    if (g !== null && t.net < l.net) focus.push(`The day is ${liRs(l.net - t.net)} behind last week so far.`);
    if (zero.length) focus.push(`${zero.length} live store${zero.length === 1 ? "" : "s"} with no sales in these hours: ${zero.slice(0, 3).map(z => escA(z.name)).join(", ")}${zero.length > 3 ? " and more" : ""}. Check why they have no sales.`);
    if (less.length) focus.push(`Biggest store drop: ${escA(less[0].name)}, ${liRs(-less[0].gap)} behind last week (${liG(less[0].growth)}).`);
    for (const x of gb) {
      const b = x.bad[0];
      if (b) focus.push(`${x.label} with the weakest result: ${escA(b.name)} ${liG(b.growth)}, ${liRs(-b.gap)} behind.`);
    }
    const focusList = focus.length ? `<ul>${focus.map(f => `<li>${f}</li>`).join("")}</ul>` : `<p class="muted">Nothing needs attention in these hours.</p>`;
    const goodBad = tbl(["Dimension", "Doing well", "Doing badly"],
      gb.map(x => `<tr><td>${x.label}</td><td>${names(x.good)}</td><td>${names(x.bad)}</td></tr>`).join(""));
    const headline = `<p><b>Net ${liRs(t.net)}</b> in the complete hours to ${hourName(cut)}, ${verdict}. Last week ${liRs(l.net)}. ` +
      `Orders ${t.orders} against ${l.orders}. Dis ${mt.discPct.toFixed(1)}% against ${ml.discPct.toFixed(1)}% last week.</p>`;

    const dayPart = sec("How the day went", `Complete hours, 9 AM to ${hourName(cut)}, against last week's same hours.`,
      headline + `<p><b>Where to focus</b></p>` + focusList + `<p><b>Doing well and badly</b></p>` + goodBad);
    const typeName = S.type === "all" ? "" : ((M.storeTypes || [])[+S.type] || "");
    const scope = typeName ? `Live ${typeName} stores` : "Live stores";
    const zeroSub = live
      ? `${scope} (sales since ${liDate(live.since)}) with no net sales in these hours. Last week's figure is what they did in the same hours.` +
        (live.loaded < live.total ? ` History is loaded for ${live.loaded} of ${live.total} stores; the rest are left out until it loads.` : "")
      : "Loading the store history, so live stores can be told apart from closed ones.";
    const zeroPart = sec(`Zero sales stores: ${zero.length}`,
      zeroSub,
      zero.length ? tbl(["Store", "Area manager", "Last week net"],
        zero.map(z => `<tr><td>${escA(z.name)}</td><td>${escA(z.am)}</td><td>${liRs(z.lw)}</td></tr>`).join(""))
        : `<p class="muted">${live ? "Every live store has sales in these hours." : "Store history is still loading."}</p>`);
    const lessPart = sec(`Stores doing less: ${less.length}`,
      "Stores with sales in both periods whose net is below last week's same hours. Worst first. The last column shows which channel fell, or had no sales.",
      less.length ? tbl(["Store", "Area manager", "Today net", "Last week net", "Growth", "Gap", "Where it dropped (RCA)"],
        less.slice(0, 8).map(r => `<tr><td>${escA(r.name)}</td><td>${escA(storeAm(r.key))}</td><td>${liRs(r.net)}</td>` +
          `<td>${liRs(r.lw)}</td><td>${liG(r.growth)}</td><td>${liSigned(r.gap)}</td>` +
          `<td>${rcaText(r.key, rcaToday, rcaLast)}</td></tr>`).join(""))
        : `<p class="muted">No store is below last week in these hours.</p>`);
    const lowRows = dims.filter(d => d.label === "Source" || d.label === "Session")
      .flatMap(d => d.rows.slice().sort(byGrowthAsc).map(r => `<tr><td>${d.label}</td><td>${escA(r.name)}</td>` +
        `<td>${liRs(r.net)}</td><td>${liRs(r.lw)}</td><td>${liG(r.growth)}</td><td>${liSigned(r.gap)}</td></tr>`))
      .join("");
    const lowPart = sec("Sources and sessions", "Worst first. A source or session below last week's same hours is doing less.",
      tbl(["Dimension", "Name", "Today net", "Last week net", "Growth", "Gap"], lowRows));
    return liKpi(t, l, mt, ml) + dayPart + zeroPart + lessPart + lowPart;
  }

  const liveViewInsights = salesLiveView;
  salesLiveView = function () {
    const base = liveViewInsights();
    if (S.store !== "all" || typeof HOURLY === "undefined" || !HOURLY || !M.has_live) return base;
    const clock = liveClock();
    if (!clock.active || clock.cut === 0) return base;
    return liView(M.live_day, clock.cut) + base;
  };
})();
