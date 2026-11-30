/* TGT vs ACHD (Sales tab): the monthly target and the achieved sales of each store (data/target.csv.gz).
   Views: Brand, Region, Offline and Online, and Area manager (its stores underneath, opened by a click).
   Ach % = achieved over target. Offline % and Online % are achieved over the offline and online targets. */
(function () {
  "use strict";
  const TG = { rows: null, loading: false, error: null, month: null, type: "all", view: "brand", open: new Set() };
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
      head = "<th>Region</th><th>Target</th><th>Achieved</th><th>Ach %</th><th>Offline %</th><th>Online %</th>";
      for (const g of m.byRegion) body += tgRow(g.name, g.x.t, g.x.a, `<td>${off(g.x)}</td><td>${on(g.x)}</td>`);
      body += tgRow("All regions", t.t, t.a, `<td>${off(t)}</td><td>${on(t)}</td>`).replace("<tr>", "<tr class=\"tot\">");
    } else if (TG.view === "channel") {
      head = "<th>Channel</th><th>Target</th><th>Achieved</th><th>Ach %</th>";
      body += tgRow("Offline (In Store)", t.ot, t.oa) + tgRow("Online (every other source)", t.nt, t.na) +
              tgRow("Total", t.t, t.a).replace("<tr>", "<tr class=\"tot\">");
    } else {
      head = "<th>Area manager / Store</th><th>Target</th><th>Achieved</th><th>Ach %</th><th>Offline %</th><th>Online %</th>";
      for (const g of m.byAm) {
        const open = TG.open.has(g.name);
        body += tgRow(`${open ? "▾" : "▸"} ${g.name}`, g.x.t, g.x.a, `<td>${off(g.x)}</td><td>${on(g.x)}</td>`)
          .replace(`<td>${tgEsc(`${open ? "▾" : "▸"} ${g.name}`)}</td>`, `<td><button data-tg-am="${tgEsc(g.name)}">${open ? "▾" : "▸"} ${tgEsc(g.name)}</button></td>`);
        if (open) {
          for (const r of m.cur.filter(x => x.am === g.name).sort((p, q) => q.t - p.t)) {
            body += `<tr class="ins-st"><td>${tgEsc(r.store)}</td><td>${tgNum(r.t)}</td><td>${tgNum(r.a)}</td>` +
                    `<td>${tgTxt(tgPct(r.a, r.t))}</td><td>${tgTxt(tgPct(r.oa, r.ot))}</td><td>${tgTxt(tgPct(r.na, r.nt))}</td></tr>`;
          }
        }
      }
      body += tgRow("All areas", t.t, t.a, `<td>${off(t)}</td><td>${on(t)}</td>`).replace("<tr>", "<tr class=\"tot\">");
    }
    const chips = TG_VIEWS.map(([v, l]) => `<button type="button" class="mt-chip${TG.view === v ? " on" : ""}" data-tg-view="${v}">${l}</button>`).join("");
    const monthSel = `<label class="mt-f"><span class="muted">Month</span><select data-tg="month">` +
      months.map(x => `<option value="${x}"${x === TG.month ? " selected" : ""}>${x}</option>`).join("") + `</select></label>`;
    const typeSel = `<label class="mt-f"><span class="muted">Store type</span><select data-tg="type"><option value="all">All</option>` +
      types.map(x => `<option value="${tgEsc(x)}"${TG.type === x ? " selected" : ""}>${tgEsc(x)}</option>`).join("") + `</select></label>`;
    return `<section class="block"><h2>TGT vs ACHD</h2>` +
      `<p class="sub">Monthly target and achieved sales. Ach % is achieved over target.</p>` +
      `<p class="muted">Month ${tgEsc(TG.month)}: target ${tgNum(t.t)} · achieved ${tgNum(t.a)} · ${tgTxt(tgPct(t.a, t.t))}</p>` +
      `<div class="mt-bar">${monthSel}${typeSel}</div><div class="mt-chips">${chips}</div>` +
      `<div class="scroll"><table class="tbl"><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div></section>`;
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
  function tgView() {
    setPeriodBar("target", null, null);
    if (!TG.rows && !TG.error) tgLoad();
    return tgRender({});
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

  if (typeof SUBS !== "undefined" && SUBS.sales && !SUBS.sales.some(x => x[0] === "target")) SUBS.sales.push(["target", "TGT vs ACHD"]);
  const salesPeriodViewTg = salesPeriodView;
  salesPeriodView = function (kind) { return kind === "target" ? tgView() : salesPeriodViewTg(kind); };
  window.FB_TARGET = { TG, tgRowsFrom, tgParseCsv, tgModel, tgRender, tgLoad };
})();
