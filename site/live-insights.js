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

  function liView(day, cut) {
    const t = sumHours(hourTotals(day), 0, cut), l = sumHours(hourTotals(day - 7), 0, cut);
    const g = liGrowth(t.net, l.net);
    const mt = metrics(t), ml = metrics(l);
    const verdict = g === null ? "there were no sales last week in these hours"
      : g >= 0 ? `up ${g.toFixed(1)}% on last week's same hours` : `down ${Math.abs(g).toFixed(1)}% on last week's same hours`;
    const sa = hourlyDim(day, cut, 1), sb = hourlyDim(day - 7, cut, 1);
    const dims = LI_DIMS.map(([pos, label]) => ({ label, rows: liRows(pos, hourlyDim(day, cut, pos), hourlyDim(day - 7, cut, pos)) }));
    const zero = M.stores.filter(st => !((sa.get(st.i) || blankA()).net))
      .map(st => ({ name: st.name, am: storeAm(st.i), lw: (sb.get(st.i) || blankA()).net }))
      .sort((x, y) => y.lw - x.lw);
    const less = liRows(1, sa, sb).filter(r => r.net > 0 && r.lw > 0 && r.growth < 0).sort(byGrowthAsc);
    const gb = dims.map(d => {
      const ranked = d.rows.filter(r => r.growth !== null && r.net > 0 && r.lw > 0).sort((a, b) => b.growth - a.growth);
      return { label: d.label, good: ranked.filter(r => r.growth > 0).slice(0, 2), bad: ranked.filter(r => r.growth < 0).slice(-2).reverse() };
    });
    const names = list => (list.length ? list.map(r => `${escA(r.name)} ${liG(r.growth)}`).join(", ") : "—");

    const focus = [];
    if (g !== null && t.net < l.net) focus.push(`The day is ${liRs(l.net - t.net)} behind last week so far.`);
    if (zero.length) focus.push(`${zero.length} store${zero.length === 1 ? "" : "s"} with no sales in these hours: ${zero.slice(0, 3).map(z => escA(z.name)).join(", ")}${zero.length > 3 ? " and more" : ""}. Check whether they are open.`);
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
    const zeroPart = sec(`Zero sales stores: ${zero.length}`,
      "Stores with no net sales in these hours. Last week's figure is what they did in the same hours.",
      zero.length ? tbl(["Store", "Area manager", "Last week net"],
        zero.map(z => `<tr><td>${escA(z.name)}</td><td>${escA(z.am)}</td><td>${liRs(z.lw)}</td></tr>`).join(""))
        : `<p class="muted">Every store has sales in these hours.</p>`);
    const lessPart = sec(`Stores doing less: ${less.length}`,
      "Stores with sales in both periods whose net is below last week's same hours. Worst first.",
      less.length ? tbl(["Store", "Area manager", "Today net", "Last week net", "Growth", "Gap"],
        less.slice(0, 8).map(r => `<tr><td>${escA(r.name)}</td><td>${escA(storeAm(r.key))}</td><td>${liRs(r.net)}</td>` +
          `<td>${liRs(r.lw)}</td><td>${liG(r.growth)}</td><td>${liSigned(r.gap)}</td></tr>`).join(""))
        : `<p class="muted">No store is below last week in these hours.</p>`);
    const lowRows = dims.filter(d => d.label === "Source" || d.label === "Session")
      .flatMap(d => d.rows.slice().sort(byGrowthAsc).map(r => `<tr><td>${d.label}</td><td>${escA(r.name)}</td>` +
        `<td>${liRs(r.net)}</td><td>${liRs(r.lw)}</td><td>${liG(r.growth)}</td><td>${liSigned(r.gap)}</td></tr>`))
      .join("");
    const lowPart = sec("Sources and sessions", "Worst first. A source or session below last week's same hours is doing less.",
      tbl(["Dimension", "Name", "Today net", "Last week net", "Growth", "Gap"], lowRows));
    return dayPart + zeroPart + lessPart + lowPart;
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
