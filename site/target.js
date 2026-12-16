/* TGT vs ACHD (Sales tab): the monthly target and the achieved sales of each store (data/target.csv.gz).
   Views: Brand, Region, Offline and Online, and Area manager (its stores underneath, opened by a click).
   Ach % = achieved over target. Offline % and Online % are achieved over the offline and online targets. */
(function () {
  "use strict";
  const TG = { rows: null, loading: false, error: null, month: null, type: "all", view: "brand", open: new Set(), series: "total", am: "all", store: "all" };
  const TG_VIEWS = [["brand", "Brand"], ["region", "Region"], ["channel", "Offline and Online"], ["am", "Area manager"]];
  const TG_BRANDS = ["Frozen Bottle", "Madno", "Lubov", "Boba Bar"];
  const tgEsc = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;", "'": "&#39;" }[c]));
  const tgNum = v => (v === null || v === undefined || isNaN(v) ? "—" : Math.round(v).toLocaleString("en-IN"));
  const tgPct = (a, t) => (t ? (a / t) * 100 : null);
  const tgTxt = v => (v === null || v === undefined || isNaN(v) ? "—" : v.toFixed(1) + "%");
  const tgZero = () => ({ t: 0, a: 0, ot: 0, oa: 0, nt: 0, na: 0, b: {} });
  function tgAdd(x, r) {
    x.t += r.t; x.a += r.a; x.ot += r.ot; x.oa += r.oa; x.nt += r.nt; x.na += r.na;
    for (const k of Object.keys(r.b)) {
      const y = x.b[k] || (x.b[k] = { t: 0, a: 0 });
      y.t += r.b[k].t; y.a += r.b[k].a;
    }
    return x;
  }

  // CSV: a quoted field may hold commas and line breaks.
  function tgParseCsv(text) {
    const rows = []; let row = [], field = "", q = false;
    for (let i = 0; i < text.length; i++) {
      const c = text[i];
      if (q) { if (c === "\"") { if (text[i + 1] === "\"") { field += "\""; i++; } else q = false; } else field += c; }
      else if (c === "\"") q = true;
      else if (c === ",") { row.push(field); field = ""; }
      else if (c === "\n" || c === "\r") { if (c === "\r" && text[i + 1] === "\n") i++; row.push(field); rows.push(row); row = []; field = ""; }
      else field += c;
    }
    if (field.length || row.length) { row.push(field); rows.push(row); }
    const head = (rows.shift() || []).map(h => h.trim());
    return rows.filter(r => r.length > 1).map(r => Object.fromEntries(head.map((h, i) => [h, r[i] === undefined ? "" : r[i]])));
  }
  // The file's rows as the tab uses them.
  function tgRowsFrom(objs) {
    const n = v => Number(v) || 0;
    return objs.map(o => {
      const b = {};
      for (const name of TG_BRANDS) b[name] = { t: n(o[name + " Target"]), a: n(o[name + " Achieved"]) };
      return { month: String(o.Month || ""), store: String(o.Store || ""), type: String(o["Store Type"] || ""),
               region: String(o.Region || "") || "Unassigned", am: String(o.AM || "") || "Unassigned",
               t: n(o.Target), a: n(o.Achieved), ot: n(o["Off Target"]), oa: n(o["Off Achieved"]),
               nt: n(o["On Target"]), na: n(o["On Achieved"]), b };
    }).filter(r => r.month && r.store);
  }
  // The month's totals, for the chosen store type, and the groups of the views.
  function tgModel(rows, s) {
    const cur = rows.filter(r => r.month === s.month && (s.type === "all" || r.type === s.type));
    const total = tgZero();
    for (const r of cur) tgAdd(total, r);
    const groupBy = key => {
      const m = new Map();
      for (const r of cur) { if (!m.has(r[key])) m.set(r[key], tgZero()); tgAdd(m.get(r[key]), r); }
      return [...m.entries()].map(([name, x]) => ({ name, x })).sort((p, q) => q.x.t - p.x.t);
    };
    return { total, cur, byRegion: groupBy("region"), byAm: groupBy("am") };
  }
  const tgRow = (label, t, a, extra) => `<tr><td>${tgEsc(label)}</td><td>${tgNum(t)}</td><td>${tgNum(a)}</td>` +
    `<td>${tgTxt(tgPct(a, t))}</td>${extra || ""}</tr>`;

  const TG_SERIES = [["total", "Total"], ["off", "Offline"], ["on", "Online"], ["fb", "Frozen Bottle"], ["madno", "Madno"], ["bb", "Boba Bar"]];
  const TG_MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const tgLabel = mo => TG_MON[Number(mo.slice(5, 7)) - 1] + "-" + mo.slice(2, 4);
  const brandAch = x => TG_BRANDS.map(b => `<td>${tgNum((x.b[b] || { a: 0 }).a)}</td>`).join("");
  const brandHead = TG_BRANDS.map(b => `<th>${tgEsc(b)} Achieved</th>`).join("");
  // One series of a sum: the total, Offline, Online, or one brand (target and achieved).
  function tgSeriesOf(x, key) {
    if (key === "off") return { t: x.ot, a: x.oa };
    if (key === "on") return { t: x.nt, a: x.na };
    if (key === "fb") return x.b["Frozen Bottle"] || { t: 0, a: 0 };
    if (key === "madno") return x.b["Madno"] || { t: 0, a: 0 };
    if (key === "bb") return x.b["Boba Bar"] || { t: 0, a: 0 };
    return { t: x.t, a: x.a };
  }
  // The AM and store filters of the monthly table (all, or one value).
  function tgOk(r, f) {
    return !f || ((f.am === undefined || f.am === "all" || r.am === f.am) && (f.store === undefined || f.store === "all" || r.store === f.store));
  }
  function tgMonthsTo(endMonth) {
    let y = Number(endMonth.slice(0, 4)), m = Number(endMonth.slice(5, 7));
    const months = [];
    for (let i = 11; i >= 0; i--) {
      let yy = y, mm = m - i;
      while (mm <= 0) { mm += 12; yy -= 1; }
      months.push(`${yy}-${String(mm).padStart(2, "0")}`);
    }
    return months;
  }
  // The 12 months that end with endMonth, for one series and store type.
  function tgMonthly(rows, series, endMonth, type, filt) {
    let y = Number(endMonth.slice(0, 4)), m = Number(endMonth.slice(5, 7));
    const months = [];
    for (let i = 11; i >= 0; i--) {
      let yy = y, mm = m - i;
      while (mm <= 0) { mm += 12; yy -= 1; }
      months.push(`${yy}-${String(mm).padStart(2, "0")}`);
    }
    return months.map(mo => {
      const x = tgZero();
      for (const r of rows) if (r.month === mo && (type === "all" || r.type === type) && tgOk(r, filt)) tgAdd(x, r);
      const v = tgSeriesOf(x, series);
      return { month: mo, t: v.t, a: v.a };
    });
  }
  // The chart: achieved (solid, with its value in lakhs) and target (dashed), by month.
  // The chart: achieved (solid, with its value in lakhs) and target (dashed), by month. Under the months, a separate row
  // with the achieved % of each month, clear of the lines.
  function tgChart(points) {
    const W = 720, H = 230, L = 56, R = 16, T = 22, B = 30, ROW = H + 26;
    const max = Math.max(1, ...points.map(p => Math.max(p.t, p.a))) * 1.1;
    const x = i => L + (points.length <= 1 ? 0 : (i / (points.length - 1)) * (W - L - R));
    const y = v => T + (1 - v / max) * (H - T - B);
    const path = key => points.map((p, i) => `${i ? "L" : "M"}${x(i).toFixed(1)},${y(p[key]).toFixed(1)}`).join(" ");
    let svg = `<svg viewBox="0 0 ${W} ${ROW + 12}" width="100%" role="img">`;
    for (let g = 0; g <= 4; g++) {
      const yy = T + (g / 4) * (H - T - B);
      svg += `<line x1="${L}" x2="${W - R}" y1="${yy}" y2="${yy}" stroke="var(--line)" stroke-width="1"/>`;
    }
    svg += `<path d="${path("t")}" fill="none" stroke="#8fa0b8" stroke-width="2" stroke-dasharray="6 4"/>`;
    svg += `<path d="${path("a")}" fill="none" stroke="#3b82f6" stroke-width="2"/>`;
    svg += `<line x1="${L}" x2="${W - R}" y1="${H + 6}" y2="${H + 6}" stroke="var(--line)" stroke-width="1"/>`;
    svg += `<text x="${L - 6}" y="${ROW}" text-anchor="end" font-size="11" style="fill:var(--ink-2)">Ach %</text>`;
    let ach = `<g class="ach-row">`;
    points.forEach((p, i) => {
      const px = x(i).toFixed(1);
      svg += `<text x="${px}" y="${H - 10}" text-anchor="middle" font-size="10" style="fill:var(--ink-2)">${tgLabel(p.month)}</text>`;
      svg += `<circle cx="${px}" cy="${y(p.a).toFixed(1)}" r="3" fill="#3b82f6"><title>${tgLabel(p.month)}: achieved ${tgNum(p.a)}, target ${tgNum(p.t)}</title></circle>`;
      svg += `<text x="${px}" y="${(y(p.a) - 8).toFixed(1)}" text-anchor="middle" font-size="10" style="fill:#3b82f6">${(p.a / 100000).toFixed(1)} L</text>`;
      const pct = p.t ? (p.a / p.t) * 100 : 0;
      ach += `<text x="${px}" y="${ROW}" text-anchor="middle" font-size="11" font-weight="600" style="fill:${pct >= 100 ? "#22c55e" : "#f87171"}">${tgTxt(tgPct(p.a, p.t))}</text>`;
    });
    return svg + ach + "</g></svg>";
  }

  function tgRender(s) {
    if (TG.error) return `<section class="block"><h2>TGT vs ACHD</h2><p class="muted">${tgEsc(TG.error)}</p></section>`;
    if (!TG.rows) return `<section class="block"><h2>TGT vs ACHD</h2><p class="muted">Loading the targets.</p></section>`;
    const months = [...new Set(TG.rows.map(r => r.month))].sort().reverse();
    const types = [...new Set(TG.rows.map(r => r.type))].filter(Boolean).sort();
    const m = tgModel(TG.rows, { month: TG.month, type: TG.type });
    const t = m.total;
    const off = x => tgTxt(tgPct(x.oa, x.ot));
    const on = x => tgTxt(tgPct(x.na, x.nt));
    let head, body = "";
    if (TG.view === "brand") {
      head = "<th>Brand</th><th>Target</th><th>Achieved</th><th>Ach %</th>";
      for (const name of TG_BRANDS) { const b = t.b[name] || { t: 0, a: 0 }; if (b.t || b.a) body += tgRow(name, b.t, b.a); }
      body += tgRow("All stores", t.t, t.a).replace("<tr>", "<tr class=\"tot\">");
    } else if (TG.view === "region") {
      head = "<th>Region</th><th>Target</th><th>Achieved</th><th>Ach %</th><th>Offline %</th><th>Online %</th>" + brandHead;
      for (const g of m.byRegion) body += tgRow(g.name, g.x.t, g.x.a, `<td>${off(g.x)}</td><td>${on(g.x)}</td>${brandAch(g.x)}`);
      body += tgRow("All regions", t.t, t.a, `<td>${off(t)}</td><td>${on(t)}</td>${brandAch(t)}`).replace("<tr>", "<tr class=\"tot\">");
    } else if (TG.view === "channel") {
      head = "<th>Channel</th><th>Target</th><th>Achieved</th><th>Ach %</th>";
      body += tgRow("Offline (In Store)", t.ot, t.oa) + tgRow("Online (every other source)", t.nt, t.na) +
              tgRow("Total", t.t, t.a).replace("<tr>", "<tr class=\"tot\">");
    } else {
      head = "<th>Area manager / Store</th><th>Target</th><th>Achieved</th><th>Ach %</th><th>Offline %</th><th>Online %</th>" + brandHead;
      for (const g of m.byAm) {
        const open = TG.open.has(g.name);
        body += `<tr><td><button data-tg-am="${tgEsc(g.name)}">${open ? "▾" : "▸"} ${tgEsc(g.name)}</button></td>` +
                `<td>${tgNum(g.x.t)}</td><td>${tgNum(g.x.a)}</td><td>${tgTxt(tgPct(g.x.a, g.x.t))}</td>` +
                `<td>${off(g.x)}</td><td>${on(g.x)}</td>${brandAch(g.x)}</tr>`;
        if (open) {
          for (const r of m.cur.filter(x => x.am === g.name).sort((p, q) => q.t - p.t)) {
            body += `<tr class="ins-st"><td>${tgEsc(r.store)}</td><td>${tgNum(r.t)}</td><td>${tgNum(r.a)}</td>` +
                    `<td>${tgTxt(tgPct(r.a, r.t))}</td><td>${tgTxt(tgPct(r.oa, r.ot))}</td><td>${tgTxt(tgPct(r.na, r.nt))}</td>${brandAch(r)}</tr>`;
          }
        }
      }
      body += `<tr class="tot"><td>All areas</td><td>${tgNum(t.t)}</td><td>${tgNum(t.a)}</td><td>${tgTxt(tgPct(t.a, t.t))}</td>` +
              `<td>${off(t)}</td><td>${on(t)}</td>${brandAch(t)}</tr>`;
    }
    const chips = TG_VIEWS.map(([v, l]) => `<button type="button" class="mt-chip${TG.view === v ? " on" : ""}" data-tg-view="${v}">${l}</button>`).join("");
    const monthSel = `<label class="mt-f"><span class="muted">Month</span><select data-tg="month">` +
      months.map(x => `<option value="${x}"${x === TG.month ? " selected" : ""}>${x}</option>`).join("") + `</select></label>`;
    const typeSel = `<label class="mt-f"><span class="muted">Store type</span><select data-tg="type"><option value="all">All</option>` +
      types.map(x => `<option value="${tgEsc(x)}"${TG.type === x ? " selected" : ""}>${tgEsc(x)}</option>`).join("") + `</select></label>`;
    const storesOfAm = [...new Set(TG.rows.filter(r => TG.am === "all" || r.am === TG.am).map(r => r.store))].sort();
    if (TG.store !== "all" && !storesOfAm.includes(TG.store)) TG.store = "all";
    const filt = { am: TG.am, store: TG.store };
    const pts = tgMonthly(TG.rows, TG.series, TG.month, TG.type, filt);
    const full = tgMonthsTo(TG.month).map(mo => {
      const x = tgZero();
      for (const r of TG.rows) if (r.month === mo && (TG.type === "all" || r.type === TG.type) && tgOk(r, filt)) tgAdd(x, r);
      return { month: mo, x };
    });
    const lk = v => (v / 100000).toFixed(2);
    const pct = (a, t) => tgTxt(tgPct(a, t));
    const ams = [...new Set(TG.rows.map(r => r.am))].filter(Boolean).sort();
    const stores = storesOfAm;
    const opt = (list, cur) => list.map(x => `<option value="${tgEsc(x)}"${cur === x ? " selected" : ""}>${tgEsc(x)}</option>`).join("");
    const amSel = `<label class="mt-f"><span class="muted">AM</span><select data-tg="am"><option value="all">All</option>${opt(ams, TG.am)}</select></label>`;
    const storeSel = `<label class="mt-f"><span class="muted">Store name</span><select data-tg="store"><option value="all">All</option>${opt(stores, TG.store)}</select></label>`;
    const seriesSel = `<label class="mt-f"><span class="muted">Show</span><select data-tg="series">` +
      TG_SERIES.map(([v, l]) => `<option value="${v}"${TG.series === v ? " selected" : ""}>${l}</option>`).join("") + `</select></label>`;
    const strip = pts.map(p => `${tgLabel(p.month)} ${pct(p.a, p.t)}`).join(" · ");
    const monthHead = ["Month", "Target", "Achieved", "Ach %", "Offline target", "Offline achieved", "Offline %",
                  "Online target", "Online achieved", "Online %",
                  ...TG_BRANDS.flatMap(b => [`${b} target`, `${b} achieved`, `${b} %`])].map(h => `<th>${tgEsc(h)}</th>`).join("");
    const rowOf = (label, x, cls) => `<tr${cls ? ` class="${cls}"` : ""}><td>${tgEsc(label)}</td>` +
      `<td>${lk(x.t)}</td><td>${lk(x.a)}</td><td>${pct(x.a, x.t)}</td>` +
      `<td>${lk(x.ot)}</td><td>${lk(x.oa)}</td><td>${pct(x.oa, x.ot)}</td>` +
      `<td>${lk(x.nt)}</td><td>${lk(x.na)}</td><td>${pct(x.na, x.nt)}</td>` +
      TG_BRANDS.map(b => { const v = x.b[b] || { t: 0, a: 0 }; return `<td>${lk(v.t)}</td><td>${lk(v.a)}</td><td>${pct(v.a, v.t)}</td>`; }).join("") +
      `</tr>`;
    const tableBody = full.map(f => rowOf(tgLabel(f.month), f.x)).join("");
    const total12 = tgZero();
    for (const f of full) tgAdd(total12, f.x);
    const monthly = `<section class="block"><h2>Monthly performance</h2>` +
      `<p class="sub">The 12 months to ${tgLabel(TG.month)}. Values in lakhs. Achieved is the solid line; target is dashed.</p>` +
      `<div class="mt-bar">${seriesSel}${amSel}${storeSel}</div>` +
      tgChart(pts) +
      ""  +
      `<div class="scroll"><table class="tbl"><thead><tr>${monthHead}</tr></thead>` +
      `<tbody>${tableBody}${rowOf("12 months", total12, "tot")}</tbody></table></div></section>`;
    return `<section class="block"><h2>TGT vs ACHD</h2>` +
      `<p class="sub">Monthly target and achieved sales. Ach % is achieved over target.</p>` +
      `<p class="muted">Month ${tgEsc(TG.month)}: target ${tgNum(t.t)} · achieved ${tgNum(t.a)} · ${tgTxt(tgPct(t.a, t.t))}</p>` +
      `<div class="mt-bar">${monthSel}${typeSel}</div><div class="mt-chips">${chips}</div>` +
      `<div class="scroll"><table class="tbl"><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div></section>` + monthly;
  }

  async function tgFetch(url) {
    const res = await fetch(url, { credentials: "same-origin", cache: "no-store" });
    if (!res.ok) throw new Error(`The TGT vs ACHD file could not be read (${res.status}). Run the TGT vs ACHD workflow, then the dashboard build.`);
    return await new Response(res.body.pipeThrough(new DecompressionStream("gzip"))).text();
  }
  async function tgLoad() {
    if (TG.rows || TG.loading) return;
    TG.loading = true;
    try {
      TG.rows = tgRowsFrom(tgParseCsv(await tgFetch("data/target.csv.gz")));
      const months = [...new Set(TG.rows.map(r => r.month))].sort();
      if (!TG.month && months.length) TG.month = months[months.length - 1];
    } catch (err) { TG.error = err.message; }
    TG.loading = false;
    render();
  }
  // ---- Daily target (the Target Sheet tab): the company's target for each day, against the net sales of that day ----
  const DT = { rows: null, loading: false, error: null, month: null };
  const DT_FILTERS = ["type", "brand", "region", "source", "session", "store"];
  const DT_MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const dtEsc = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;", "'": "&#39;" }[c]));
  const dtIso = key => new Date(Date.UTC(2025, 0, 1) + key * 86400000).toISOString().slice(0, 10);
  const dtIdx = iso => Math.round((Date.parse(iso + "T00:00:00Z") - Date.UTC(2025, 0, 1)) / 86400000);
  const dtMonLabel = ym => DT_MON[+ym.slice(5, 7) - 1] + " " + ym.slice(0, 4);
  const dtDayLabel = iso => +iso.slice(8, 10) + " " + DT_MON[+iso.slice(5, 7) - 1];
  const dtRs = v => (v === null || v === undefined || !isFinite(v) ? "—" : "₹" + Math.round(v).toLocaleString("en-IN"));
  const dtPc = v => (v === null || !isFinite(v) ? "—" : `<span style="color:${v >= 100 ? "var(--up)" : "var(--down)"}">${v.toFixed(1)}%</span>`);
  const dtNum = v => (v === undefined || v === null || String(v).trim() === "" || isNaN(+v) ? null : +v);
  async function dtEnsure() {
    if (DT.rows || DT.loading) return DT.rows;
    DT.loading = true;
    try {
      const res = await fetch("data/daily_target.csv.gz", { credentials: "same-origin", cache: "no-store" });
      if (!res.ok) throw new Error(`The daily target is not in this login's data (${res.status}). It is built by the TGT vs ACHD workflow, for the all-stores login.`);
      const text = await new Response(res.body.pipeThrough(new DecompressionStream("gzip"))).text();
      DT.rows = tgParseCsv(text).map(r => ({ date: String(r.Date || "").trim(), total: dtNum(r["Total Target"]),
        off: dtNum(r["Offline Target"]), on: dtNum(r["Online Target"]) }))
        .filter(r => r.date).sort((p, q) => (p.date < q.date ? -1 : p.date > q.date ? 1 : 0));
    } catch (err) { DT.error = err.message; }
    DT.loading = false;
    render();
    return DT.rows;
  }
  // The achieved net sales of each day (all stores), by day index: total, offline (In Store) and online.
  function dtAchieved() {
    const off = (M.sources || []).indexOf("In Store"), m = new Map();
    for (const rows of STORE_ROWS.values()) {
      for (const r of rows) {
        if (!salesPass(r)) continue;
        let a = m.get(r[0]);
        if (!a) m.set(r[0], a = { net: 0, off: 0, on: 0 });
        const v = r[7] / 100;
        a.net += v;
        if (r[5] === off) a.off += v; else a.on += v;
      }
    }
    return m;
  }
  function dtSection() {
    const head = `<section class="block"><h2>Daily target</h2>`;
    if (DT.error) return head + `<p class="muted">${dtEsc(DT.error)}</p></section>`;
    if (!DT.rows) { dtEnsure(); return head + `<p class="muted">Loading the daily target.</p></section>`; }
    const last = dtIso(M.last_day), ach = dtAchieved();
    // only months with a closed day can be shown (a future month in the sheet has no achieved sales yet)
    const months = [...new Set(DT.rows.filter(r => r.date <= last).map(r => r.date.slice(0, 7)))].sort();
    if (!months.length) return head + `<p class="muted">The Target Sheet has no closed day yet.</p></section>`;
    const month = months.includes(DT.month) ? DT.month : months[months.length - 1];
    const sel = `<label class="mt-f"><span class="muted">Month</span><select data-dt="month">` +
      months.map(x => `<option value="${x}"${x === month ? " selected" : ""}>${dtMonLabel(x)}</option>`).join("") + `</select></label>`;
    const filtered = DT_FILTERS.some(k => S[k] !== "all");
    const tot = { t: 0, a: 0, ot: 0, oa: 0, nt: 0, na: 0 };
    // Targets are for all stores: with a filter set the target cells show a dash, and the achieved figures follow the filter.
    const cells = (target, got) => `<td>${!filtered ? dtRs(target) : "—"}</td><td>${dtRs(got)}</td><td>${!filtered && target ? dtPc((got / target) * 100) : "—"}</td>`;
    const body = DT.rows.filter(r => r.date.startsWith(month) && r.date <= last).map(r => {
      const a = ach.get(dtIdx(r.date)) || { net: 0, off: 0, on: 0 };
      if (r.total) { tot.t += r.total; tot.a += a.net; }
      if (r.off) { tot.ot += r.off; tot.oa += a.off; }
      if (r.on) { tot.nt += r.on; tot.na += a.on; }
      return `<tr><td>${dtDayLabel(r.date)}</td>${cells(r.total, a.net)}${cells(r.off, a.off)}${cells(r.on, a.on)}</tr>`;
    }).join("");
    const totalRow = `<tr class="tot"><td>Month to date</td>${cells(tot.t, tot.a)}${cells(tot.ot, tot.oa)}${cells(tot.nt, tot.na)}</tr>`;
    const heads = ["Date", "Total target", "Total achieved", "Achieved %", "Offline target", "Offline achieved", "Offline %", "Online target", "Online achieved", "Online %"];
    return `<section class="block"><h2>Daily target: ${dtMonLabel(month)}</h2>` +
      `<p class="sub">${filtered ? "Targets are for all stores, so they show with no filter set. The achieved figures follow the filters." : "Achieved is the net sales of the day, all stores."} Offline is In Store; online is every other source.</p>${sel}` +
      `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead>` +
      `<tbody>${body || `<tr><td colspan="10" class="muted">No closed days in this month yet.</td></tr>`}${totalRow}</tbody></table></div></section>`;
  }
  function tgView() {
    setPeriodBar("target", null, null);
    if (!TG.rows && !TG.error) tgLoad();
    return tgRender({}) + dtSection();
  }

  document.addEventListener("change", e => {
    const el = e.target, k = el && el.dataset ? el.dataset.tg : null;
    if (!k) return;
    TG[k] = el.value;
    render();
  });
  document.addEventListener("click", e => {
    const v = e.target && e.target.closest ? e.target.closest("[data-tg-view]") : null;
    if (v) { TG.view = v.dataset.tgView; TG.open.clear(); render(); return; }
    const a = e.target && e.target.closest ? e.target.closest("[data-tg-am]") : null;
    if (a) {
      const k = a.dataset.tgAm;
      if (TG.open.has(k)) TG.open.delete(k); else TG.open.add(k);
      render();
    }
  });

  document.addEventListener("change", e => {
    const el = e.target;
    if (el && el.dataset && el.dataset.dt === "month") { DT.month = el.value; render(); }
  });
  if (typeof SUBS !== "undefined" && SUBS.sales && !SUBS.sales.some(x => x[0] === "target")) SUBS.sales.push(["target", "TGT vs ACHD"]);
  const salesPeriodViewTg = salesPeriodView;
  salesPeriodView = function (kind) { return kind === "target" ? tgView() : salesPeriodViewTg(kind); };
  window.FB_TARGET = { TG, tgRowsFrom, tgParseCsv, tgModel, tgRender, tgLoad, tgMonthly, tgSeriesOf, DT, dtEnsure, dtIso, dtState: () => DT, dtSection, dtAchieved };
})();
