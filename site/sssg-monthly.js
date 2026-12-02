/* SSSG% and the Monthly Presentation (Sales tab). Filters: brand, region, store type, AM, source (offline and online),
   store, and two months (A and B). They read the store files (STORE_ROWS) through the page's helpers.

   SSSG%: the same stores. A store is in the base when it has sales in both months under the filters. The growth is the
   sales of those stores in Month A against Month B. The count column is the number of stores with sales in Month B in
   the row. The chart's base is the stores live in Month B.

   Sarjapura 3 (converted from FOFO to COCO) counts in the overall view only: it is left out of COCO and FOFO views.

   The Monthly Presentation compares Month A with the previous month, the last 12 months, the same month last year
   (YoY, and SSSG against last year), offline and online, and session. Rating and food cost wait for their data. */
(function () {
  if (typeof salesPeriodView !== "function") return;
  const SMM_TABS = [["sssg", "SSSG%"], ["monthlypres", "Monthly Presentation"]];
  const OVERALL_ONLY = ["sarjapura 3"];
  const SMM = {
    a: null, b: null, from: null, to: null,
    f: { brand: "all", region: "all", type: "all", am: "all", channel: "all", store: "all" },
    amOpen: new Set(), storeOpen: new Set()
  };
  const SMM_MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const smmEsc = s => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const smmLabel = mi => SMM_MON[((mi % 12) + 12) % 12] + " " + (2025 + Math.floor(mi / 12));
  const smmShort = mi => SMM_MON[((mi % 12) + 12) % 12] + "-" + String(2025 + Math.floor(mi / 12)).slice(2);
  const smmPct = (x, y) => (y ? (x / y - 1) * 100 : null);
  const smmP = v => (v === null || v === undefined || !isFinite(v) ? "—" : (v >= 0 ? "+" : "−") + Math.abs(v).toFixed(1) + "%");
  const smmC = v => (v === null || v === undefined || !isFinite(v) ? "var(--ink-2)" : v >= 0 ? "var(--up)" : "var(--down)");
  const smmRs = v => (v === null || v === undefined || !isFinite(v) ? "—" : "₹" + Math.round(v).toLocaleString("en-IN"));
  const smmLk = v => (v === null || v === undefined || !isFinite(v) ? "—" : "₹" + (v / 1e5).toFixed(2) + " L");
  const smmNum = v => (v === null || v === undefined || !isFinite(v) ? "—" : Math.round(v).toLocaleString("en-IN"));
  const smmGc = g => `<td style="color:${smmC(g)}">${smmP(g)}</td>`;
  const smmMax = () => smmMonOf(M.last_day);
  const smmOff = () => M.sources.indexOf("In Store");
  const smmSess = idx => String((M.sessions || [])[idx] || "Unknown").trim() || "Unknown";
  const smmBrand = idx => String((M.brands || [])[idx] || "").trim() || "(blank)";

  // Day key -> month index (January 2025 is 0). Built once for all the days of the data.
  let SMM_DAY_MON = null;
  function smmMonOf(day) {
    if (day < 0) return -1;
    if (!SMM_DAY_MON || day >= SMM_DAY_MON.length) {
      const n = Math.max(day + 1, (M.last_day || 0) + 1);
      SMM_DAY_MON = new Int16Array(n);
      for (let d = 0; d < n; d++) {
        const dt = toDate(d);
        SMM_DAY_MON[d] = (dt.getUTCFullYear() - 2025) * 12 + dt.getUTCMonth();
      }
    }
    return SMM_DAY_MON[day];
  }

  // The default months: the last complete month (A), the same month last year (B), and the last 12 months to A.
  function smmInit() {
    if (SMM.a !== null) return;
    const mx = smmMax();
    const complete = monEnd(mx) === M.last_day;
    SMM.a = complete ? mx : Math.max(0, mx - 1);
    SMM.b = SMM.a - 12 >= 0 ? SMM.a - 12 : Math.max(0, SMM.a - 1);
    SMM.from = Math.max(0, SMM.a - 11);
    SMM.to = SMM.a;
  }

  function smmRowOk(r, f) {
    if (f.brand !== "all" && r[2] !== +f.brand) return false;
    if (f.type !== "all" && r[3] !== +f.type) return false;
    if (f.region !== "all" && r[4] !== +f.region) return false;
    if (f.channel !== "all") {
      const off = smmOff();
      if (f.channel === "offline" ? r[5] !== off : r[5] === off) return false;
    }
    return true;
  }
  function smmStoreOk(s, f) {
    if (f.store !== "all" && s.i !== +f.store) return false;
    if (f.am !== "all" && s.a !== +f.am) return false;
    if (f.type !== "all" && OVERALL_ONLY.includes(String(s.name).trim().toLowerCase())) return false;
    return true;
  }

  // One pass over the store files. keyOf(row, store) gives the group of a row (null leaves it out). For each group:
  // the net sales and orders by month, and each store's net sales by month inside the group.
  function smmPass(f, keyOf) {
    const out = new Map(), nm = smmMax() + 1;
    for (const s of M.stores) {
      if (!smmStoreOk(s, f)) continue;
      const rows = STORE_ROWS.get(s.i);
      if (!rows) continue;
      for (const r of rows) {
        if (!smmRowOk(r, f)) continue;
        const mi = smmMonOf(r[0]);
        if (mi < 0 || mi >= nm) continue;
        const k = keyOf(r, s);
        if (k === null || k === undefined) continue;
        let g = out.get(k);
        if (!g) {
          g = { net: new Float64Array(nm), ord: new Float64Array(nm), stores: new Map() };
          out.set(k, g);
        }
        const v = r[7] / 100;
        g.net[mi] += v;
        g.ord[mi] += r[10];
        let sm = g.stores.get(s.i);
        if (!sm) { sm = new Float64Array(nm); g.stores.set(s.i, sm); }
        sm[mi] += v;
      }
    }
    return out;
  }
  // All stores under the filters, as one group.
  function smmAll(f) {
    return smmPass(f, () => "all").get("all") || { net: new Float64Array(smmMax() + 1), ord: new Float64Array(smmMax() + 1), stores: new Map() };
  }
  // The stores with sales in both months X and Y (the same stores), and the stores with sales in Y (the live base).
  function smmSame(all, X, Y) {
    const same = [], liveY = [];
    for (const [i, sm] of all.stores) {
      if (sm[Y] > 0) liveY.push(i);
      if (sm[X] > 0 && sm[Y] > 0) same.push(i);
    }
    return { same, liveY };
  }
  // One row of a table: the stores with sales in the group in Month Y (count), and the sales of the same stores in X and Y.
  function smmGroupRow(g, same, X, Y) {
    let sx = 0, sy = 0, count = 0;
    if (g) {
      for (const [, sm] of g.stores) if (sm[Y] > 0) count++;
      for (const i of same) {
        const sm = g.stores.get(i);
        if (sm) { sx += sm[X]; sy += sm[Y]; }
      }
    }
    return { count, x: sx, y: sy, growth: smmPct(sx, sy) };
  }
  // A store's brand-by-channel figures for Month X and Month Y, under the filters.
  function smmStoreDetail(i, X, Y, f) {
    const off = smmOff(), rows = STORE_ROWS.get(i) || [];
    const cell = {};
    for (const r of rows) {
      if (!smmRowOk(r, f)) continue;
      const mi = smmMonOf(r[0]);
      if (mi !== X && mi !== Y) continue;
      const k = r[2] + "|" + (r[5] === off ? "off" : "on");
      const c = cell[k] || (cell[k] = { x: 0, y: 0 });
      if (mi === X) c.x += r[7] / 100; else c.y += r[7] / 100;
    }
    const brands = [...new Set(Object.keys(cell).map(k => +k.split("|")[0]))].sort((p, q) => p - q);
    const pair = c => `<td>${smmRs(c.y)}</td><td>${smmRs(c.x)}</td>${smmGc(smmPct(c.x, c.y))}`;
    const body = brands.map(b => {
      const o = cell[b + "|off"] || { x: 0, y: 0 }, n = cell[b + "|on"] || { x: 0, y: 0 };
      return `<tr><td>${smmEsc(smmBrand(b))}</td>${pair(o)}${pair(n)}</tr>`;
    }).join("");
    return `<div class="scroll"><table class="tbl"><thead><tr><th>Brand</th><th>Offline: ${smmLabel(Y)}</th>` +
      `<th>Offline: ${smmLabel(X)}</th><th>Growth</th><th>Online: ${smmLabel(Y)}</th><th>Online: ${smmLabel(X)}</th><th>Growth</th></tr></thead>` +
      `<tbody>${body || `<tr><td colspan="7" class="muted">No sales for this store in these months.</td></tr>`}</tbody></table></div>`;
  }

  function smmTable(heads, rows) {
    return `<div class="scroll"><table class="tbl"><thead><tr>${heads.map((h, i) => `<th${i === 0 ? "" : ""}>${h}</th>`).join("")}</tr></thead>` +
      `<tbody>${rows.join("")}</tbody></table></div>`;
  }

  // The filter bar. kind: "sssg" (months A and B, chart range, and the filters) or "monthlypres" (month A and the filters).
  function smmBar(kind) {
    const f = SMM.f;
    const months = [...Array(smmMax() + 1).keys()].map(mi => [mi, smmLabel(mi)]);
    const sel = (key, label, opts, cur) => `<label class="mt-f"><span class="muted">${label}</span><select data-smm="${key}">` +
      `<option value="all"${cur === "all" ? " selected" : ""}>All</option>` +
      opts.map(([v, l]) => `<option value="${v}"${String(cur) === String(v) ? " selected" : ""}>${smmEsc(l)}</option>`).join("") + `</select></label>`;
    const mon = (key, label, cur) => `<label class="mt-f"><span class="muted">${label}</span><select data-smm="${key}">` +
      months.map(([v, l]) => `<option value="${v}"${cur === v ? " selected" : ""}>${l}</option>`).join("") + `</select></label>`;
    const parts = [mon("a", kind === "sssg" ? "Month A" : "Current month", SMM.a)];
    if (kind === "sssg") parts.push(mon("b", "Month B (base)", SMM.b), mon("from", "Chart from", SMM.from), mon("to", "Chart to", SMM.to));
    parts.push(
      sel("brand", "Brand", M.brands.map((b, i) => [i, smmBrand(i)]), f.brand),
      sel("region", "Region", M.regions.map((r, i) => [i, r]), f.region),
      sel("type", "Store type", (M.storeTypes || []).map((t, i) => [i, t]), f.type),
      sel("am", "AM", (M.ams || []).map((a, i) => [i, a]), f.am),
      sel("channel", "Source", [["offline", "Offline (In Store)"], ["online", "Online (other sources)"]], f.channel),
      sel("store", "Store name", M.stores.map(s => [s.i, s.name]), f.store));
    return `<div class="mt-bar">${parts.join("")}</div>`;
  }

  // The chart: sales of the live base (stores with sales in Month B), by month, and the growth on the same month last year.
  function smmChart(points) {
    const W = 720, H = 200, L = 56, R = 16, T = 18, B = 26, ROW = H + 24;
    const max = Math.max(1, ...points.map(p => p.value)) * 1.1;
    const bw = (W - L - R) / Math.max(1, points.length);
    let svg = `<svg viewBox="0 0 ${W} ${ROW + 10}" width="100%" role="img">`;
    points.forEach((p, i) => {
      const x0 = L + i * bw + bw * 0.15, w = bw * 0.7, h = (p.value / max) * (H - T - B), y0 = H - B - h;
      const cx = (x0 + w / 2).toFixed(1);
      svg += `<rect x="${x0.toFixed(1)}" y="${y0.toFixed(1)}" width="${w.toFixed(1)}" height="${h.toFixed(1)}" fill="#3b82f6"/>`;
      svg += `<text x="${cx}" y="${(y0 - 4).toFixed(1)}" text-anchor="middle" font-size="10" style="fill:var(--ink)">${(p.value / 1e5).toFixed(1)}</text>`;
      svg += `<text x="${cx}" y="${H - 8}" text-anchor="middle" font-size="10" style="fill:var(--ink-2)">${p.label}</text>`;
      svg += `<text x="${cx}" y="${ROW}" text-anchor="middle" font-size="11" font-weight="600" style="fill:${p.growth === null ? "var(--ink-2)" : p.growth >= 0 ? "#22c55e" : "#f87171"}">${smmP(p.growth)}</text>`;
    });
    svg += `<text x="${L - 6}" y="${ROW}" text-anchor="end" font-size="11" style="fill:var(--ink-2)">Growth</text>`;
    return svg + "</svg>";
  }

  // The SSSG tab.
  function smmSSSGView() {
    const A = SMM.a, B = SMM.b, f = SMM.f;
    const all = smmAll(f);
    const { same, liveY } = smmSame(all, A, B);
    const total = smmGroupRow(all, same, A, B);
    const summary = smmTable(["Measure", "Value"], [
      `<tr><td>Live stores in ${smmLabel(B)} (the base)</td><td>${smmNum(liveY.length)}</td></tr>`,
      `<tr><td>Same stores (sales in both months)</td><td>${smmNum(same.length)}</td></tr>`,
      `<tr><td>Sales of the same stores, ${smmLabel(B)}</td><td>${smmRs(total.y)}</td></tr>`,
      `<tr><td>Sales of the same stores, ${smmLabel(A)}</td><td>${smmRs(total.x)}</td></tr>`,
      `<tr><td><b>SSSG% (${smmLabel(A)} against ${smmLabel(B)})</b></td><td style="color:${smmC(total.growth)}"><b>${smmP(total.growth)}</b></td></tr>`
    ]);
    const groupTable = (title, keyOf, nameOf) => {
      const g = smmPass(f, keyOf);
      const rows = [...g.keys()].map(k => ({ k, name: nameOf(k), r: smmGroupRow(g.get(k), same, A, B) }))
        .sort((p, q) => q.r.y - p.r.y)
        .map(x => `<tr><td>${smmEsc(x.name)}</td><td>${smmNum(x.r.count)}</td><td>${smmRs(x.r.y)}</td><td>${smmRs(x.r.x)}</td>${smmGc(x.r.growth)}</tr>`);
      return `<h2>${title}</h2>` + smmTable(["", "Stores", smmLabel(B), smmLabel(A), "SSSG %"], rows);
    };
    const off = smmOff();
    const brandT = groupTable("By brand", r => r[2], k => smmBrand(k));
    const regionT = groupTable("By region", r => r[4], k => M.regions[k]);
    const sourceT = groupTable("By source", r => (r[5] === off ? "offline" : "online"),
      k => (k === "offline" ? "Offline (In Store)" : "Online (other sources)"));
    // AM: each manager opens to its stores; each store opens to its brand-by-source figures.
    const amG = smmPass(f, (r, s) => s.a);
    const amRows = [];
    for (const [a, g] of [...amG.entries()].sort((p, q) => q[1].net[A] - p[1].net[A])) {
      const r = smmGroupRow(g, same, A, B);
      const open = SMM.amOpen.has(a);
      amRows.push(`<tr class="ins-am"><td><button data-smm-am="${a}">${open ? "▾" : "▸"} ${smmEsc(M.ams[a] || "Unassigned")}</button></td>` +
        `<td>${smmNum(r.count)}</td><td>${smmRs(r.y)}</td><td>${smmRs(r.x)}</td>${smmGc(r.growth)}</tr>`);
      if (open) {
        for (const [i, sm] of [...all.stores.entries()].filter(([i]) => M.stores.find(s => s.i === i).a === a)) {
          if (sm[B] <= 0 && sm[A] <= 0) continue;
          const name = M.stores.find(s => s.i === i).name;
          const sOpen = SMM.storeOpen.has(i);
          amRows.push(`<tr class="ins-st"><td><button data-smm-store="${i}">${sOpen ? "▾" : "▸"} ${smmEsc(name)}</button></td>` +
            `<td>${sm[B] > 0 ? "1" : "0"}</td><td>${smmRs(sm[B])}</td><td>${smmRs(sm[A])}</td>${smmGc(sm[B] > 0 && sm[A] > 0 ? smmPct(sm[A], sm[B]) : null)}</tr>`);
          if (sOpen) amRows.push(`<tr class="ins-st"><td colspan="5">${smmStoreDetail(i, A, B, f)}</td></tr>`);
        }
      }
    }
    const amT = `<h2>By area manager</h2><p class="sub">Click a manager to see its stores. Click a store to see its brand and source figures.</p>` +
      smmTable(["Area manager / store", "Stores", smmLabel(B), smmLabel(A), "SSSG %"], amRows);
    // Chart: the live base (stores with sales in Month B) over the chosen months, with the growth on the same month last year.
    const pts = [];
    for (let m = SMM.from; m <= SMM.to; m++) {
      let v = 0, ly = 0;
      const hasLY = m - 12 >= 0;
      for (const i of liveY) {
        const sm = all.stores.get(i);
        if (!sm) continue;
        v += sm[m];
        if (hasLY) ly += sm[m - 12];
      }
      pts.push({ label: smmShort(m), value: v, growth: hasLY ? smmPct(v, ly) : null });
    }
    const chart = `<h2>Live stores: monthly sales (₹ lakh) and growth</h2>` +
      `<p class="sub">The stores live in ${smmLabel(B)}. Growth is against the same month last year.</p>` + smmChart(pts);
    return `<section class="block"><h2>SSSG%: ${smmLabel(A)} against ${smmLabel(B)}</h2>` +
      `<p class="sub">Same stores: stores with sales in both months, under the filters. Sarjapura 3 counts in the overall view only.</p>` +
      summary + `</section>` +
      `<section class="block">${brandT}</section><section class="block">${regionT}</section>` +
      `<section class="block">${sourceT}</section><section class="block">${amT}</section>` +
      `<section class="block">${chart}</section>`;
  }

  // The Monthly Presentation (Sales tab).
  function smmMPView() {
    const A = SMM.a, P = A - 1, Y = A - 12, f = SMM.f;
    const all = smmAll(f);
    const trading = mi => [...all.stores.values()].filter(sm => sm[mi] > 0).length;
    const aov = (net, ord) => (ord ? net / ord : null);
    const { same } = smmSame(all, A, Y);
    const ss = smmGroupRow(all, same, A, Y);
    // 1. current month against the previous month
    const cur = { net: all.net[A], ord: all.ord[A], st: trading(A) };
    const pre = { net: all.net[P], ord: all.ord[P], st: trading(P) };
    const s1 = smmTable(["Measure", smmLabel(A), smmLabel(P), "Growth"], [
      `<tr><td>Net sales</td><td>${smmLk(cur.net)}</td><td>${smmLk(pre.net)}</td>${smmGc(smmPct(cur.net, pre.net))}</tr>`,
      `<tr><td>Orders</td><td>${smmNum(cur.ord)}</td><td>${smmNum(pre.ord)}</td>${smmGc(smmPct(cur.ord, pre.ord))}</tr>`,
      `<tr><td>Average order value</td><td>${smmRs(aov(cur.net, cur.ord))}</td><td>${smmRs(aov(pre.net, pre.ord))}</td>${smmGc(smmPct(aov(cur.net, cur.ord), aov(pre.net, pre.ord)))}</tr>`,
      `<tr><td>Trading stores</td><td>${smmNum(cur.st)}</td><td>${smmNum(pre.st)}</td>${smmGc(smmPct(cur.st, pre.st))}</tr>`
    ]);
    // 2. last 12 months, with the month-on-month and year-on-year growth of each month
    const rows12 = [];
    for (let m = A - 11; m <= A; m++) {
      if (m < 0) continue;
      const net = all.net[m], pv = m - 1 >= 0 ? all.net[m - 1] : null, ly = m - 12 >= 0 ? all.net[m - 12] : null;
      rows12.push(`<tr><td>${smmLabel(m)}</td><td>${smmLk(net)}</td>${smmGc(pv === null ? null : smmPct(net, pv))}` +
        `<td>${smmNum(all.ord[m])}</td><td>${smmNum(trading(m))}</td>${smmGc(ly === null ? null : smmPct(net, ly))}</tr>`);
    }
    const s2 = smmTable(["Month", "Net sales", "MoM %", "Orders", "Trading stores", "YoY %"], rows12);
    // 3. SSSG: the same stores, this month against last year's same month
    const s3 = smmTable(["Measure", "Value"], [
      `<tr><td>Same stores (sales in ${smmLabel(A)} and ${smmLabel(Y)})</td><td>${smmNum(same.length)}</td></tr>`,
      `<tr><td>Sales of the same stores, ${smmLabel(Y)}</td><td>${smmRs(ss.y)}</td></tr>`,
      `<tr><td>Sales of the same stores, ${smmLabel(A)}</td><td>${smmRs(ss.x)}</td></tr>`,
      `<tr><td><b>SSSG% against last year</b></td><td style="color:${smmC(ss.growth)}"><b>${smmP(ss.growth)}</b></td></tr>`
    ]);
    // 4. YoY: this month and the year to date, against last year
    const yearStart = Math.floor(A / 12) * 12;
    let ytdA = 0, ytdY = 0;
    for (let m = yearStart; m <= A; m++) { ytdA += all.net[m]; if (m - 12 >= 0) ytdY += all.net[m - 12]; }
    const s4 = smmTable(["Measure", smmLabel(A), smmLabel(Y), "YoY %"], [
      `<tr><td>Net sales, month</td><td>${smmLk(all.net[A])}</td><td>${smmLk(all.net[Y])}</td>${smmGc(smmPct(all.net[A], all.net[Y]))}</tr>`,
      `<tr><td>Net sales, year to date</td><td>${smmLk(ytdA)}</td><td>${smmLk(ytdY)}</td>${smmGc(smmPct(ytdA, ytdY))}</tr>`,
      `<tr><td>Orders, month</td><td>${smmNum(all.ord[A])}</td><td>${smmNum(all.ord[Y])}</td>${smmGc(smmPct(all.ord[A], all.ord[Y]))}</tr>`
    ]);
    // 5. offline and online
    const off = smmOff();
    const chanG = smmPass(f, r => (r[5] === off ? "Offline (In Store)" : "Online (other sources)"));
    const chanRows = [...chanG.entries()].map(([k, g]) => {
      const sg = smmGroupRow(g, same, A, Y);
      return `<tr><td>${smmEsc(k)}</td><td>${smmLk(g.net[A])}</td><td>${smmLk(g.net[P])}</td><td>${smmLk(g.net[Y])}</td>` +
        `${smmGc(smmPct(g.net[A], g.net[P]))}${smmGc(smmPct(g.net[A], g.net[Y]))}${smmGc(sg.growth)}</tr>`;
    });
    const s5 = smmTable(["Channel", smmLabel(A), smmLabel(P), smmLabel(Y), "vs previous", "YoY %", "SSSG %"], chanRows);
    // 6. session
    const sessG = smmPass(f, r => smmSess(r[6]));
    const sessRows = [...sessG.entries()].sort((p, q) => q[1].net[A] - p[1].net[A]).map(([k, g]) =>
      `<tr><td>${smmEsc(k)}</td><td>${smmLk(g.net[A])}</td><td>${smmLk(g.net[P])}</td>${smmGc(smmPct(g.net[A], g.net[P]))}` +
      `<td>${smmLk(g.net[Y])}</td>${smmGc(smmPct(g.net[A], g.net[Y]))}</tr>`);
    const s6 = smmTable(["Session", smmLabel(A), smmLabel(P), "vs previous", smmLabel(Y), "YoY %"], sessRows);
    return smmBar("monthlypres") +
      `<section class="block"><h2>Monthly sales performance: current month against the previous month</h2>${s1}</section>` +
      `<section class="block"><h2>Last 12 months</h2>${s2}</section>` +
      `<section class="block"><h2>SSSG%: current month against last year's same month</h2>${s3}</section>` +
      `<section class="block"><h2>YoY%: current month and year to date</h2>${s4}</section>` +
      `<section class="block"><h2>Offline and online performance</h2>${s5}</section>` +
      `<section class="block"><h2>Session performance</h2>${s6}</section>` +
      `<section class="block"><h2>Rating</h2><p class="muted">Rating shows here with the same month filter once the monthly rating file is added.</p></section>` +
      `<section class="block"><h2>Food cost (actual, variance, shrinkage)</h2><p class="muted">Food cost shows here once the monthly food cost files are added: current month against the previous month, and the last four months.</p></section>`;
  }

  function smmWrap(build) {
    smmInit();
    if (window.FB_INS && FB_INS.INS && !FB_INS.INS.loaded) {
      if (FB_INS.insLoad) FB_INS.insLoad();
      return `<section class="block"><p class="muted">Loading the store data.</p></section>`;
    }
    return build();
  }

  // The SSSG tab shows its bar and its tables; the Monthly Presentation shows its bar and its sections.
  const smmBase = salesPeriodView;
  salesPeriodView = function (kind) {
    if (kind === "sssg") return smmWrap(() => smmBar("sssg") + smmSSSGView());
    if (kind === "monthlypres") return smmWrap(() => smmMPView());
    return smmBase(kind);
  };

  // Tabs: after Spike days, SSSG% and then the Monthly Presentation.
  if (typeof SUBS !== "undefined" && SUBS.sales) {
    let at = SUBS.sales.findIndex(x => x[0] === "spike" || /spike/i.test(x[1]));
    at = at >= 0 ? at + 1 : SUBS.sales.length;
    for (const [k, l] of SMM_TABS) {
      if (SUBS.sales.some(x => x[0] === k)) continue;
      SUBS.sales.splice(at, 0, [k, l]);
      at += 1;
    }
  }

  document.addEventListener("change", e => {
    const t = e.target;
    if (!t || !t.dataset || t.dataset.smm === undefined) return;
    const k = t.dataset.smm, v = t.value;
    if (["a", "b", "from", "to"].includes(k)) {
      SMM[k] = +v;
      if (SMM.from > SMM.to) SMM.to = SMM.from;
    } else {
      SMM.f[k] = v;
    }
    render();
  });
  document.addEventListener("click", e => {
    const t = e.target;
    const am = t && t.closest ? t.closest("[data-smm-am]") : null;
    if (am) {
      const a = +am.getAttribute("data-smm-am");
      if (SMM.amOpen.has(a)) SMM.amOpen.delete(a); else SMM.amOpen.add(a);
      render();
      return;
    }
    const st = t && t.closest ? t.closest("[data-smm-store]") : null;
    if (st) {
      const i = +st.getAttribute("data-smm-store");
      if (SMM.storeOpen.has(i)) SMM.storeOpen.delete(i); else SMM.storeOpen.add(i);
      render();
    }
  });

  window.FB_SMM = { SMM, smmPass, smmAll, smmSame, smmGroupRow, smmStoreDetail, smmSSSGView, smmMPView, smmChart, smmSess, smmMonOf, smmInit, smmBar };
})();
