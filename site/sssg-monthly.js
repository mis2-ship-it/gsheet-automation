/* SSSG% and the Monthly Presentation (Sales tab). Filters on two rows: months, then brand, region, store type, AM, source
   (offline, online, and each source), store name. They read the store files (STORE_ROWS) and the rating rows (RAT) through
   the page's helpers, and the monthly food cost file (data/food_cost_monthly.json.gz).

   SSSG%: the same stores. A store is in the base when it has sales in both months under the filters. The growth is the
   sales of those stores in Month A against Month B. The count column is the number of stores with sales in Month B in the
   row. The chart's base is the stores live in Month B. The chart has a growth metric: net sales, orders, Dis %, offline
   sales or online sales.
   Sarjapura 3 (converted from FOFO to COCO) counts in the overall view only: it is left out of COCO and FOFO views. */
(function () {
  if (typeof salesPeriodView !== "function") return;
  const SMM_TABS = [["sssg", "SSSG%"], ["monthlypres", "Monthly Presentation"]];
  const OVERALL_ONLY = ["sarjapura 3"];
  const SMM_METRICS = [["net", "Net sales"], ["orders", "Orders"], ["dis", "Dis %"], ["off", "Offline sales"], ["on", "Online sales"]];
  const SMM = {
    a: null, b: null, from: null, to: null, metric: "net", tm: {},
    f: { brand: "all", region: "all", type: "all", am: "all", channel: "all", store: "all" },
    amOpen: new Set(), storeOpen: new Set()
  };
  const SMM_FC = { loaded: false, loading: false, error: null, data: null };
  const SMM_MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const smmEsc = s => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const smmLabel = mi => SMM_MON[((mi % 12) + 12) % 12] + " " + (2025 + Math.floor(mi / 12));
  const smmShort = mi => SMM_MON[((mi % 12) + 12) % 12] + "-" + String(2025 + Math.floor(mi / 12)).slice(2);
  const smmPct = (x, y) => (y ? (x / y - 1) * 100 : null);
  const smmP = v => (v === null || v === undefined || !isFinite(v) ? "—" : (v >= 0 ? "+" : "−") + Math.abs(v).toFixed(1) + "%");
  const smmPts = v => (v === null || v === undefined || !isFinite(v) ? "—" : (v >= 0 ? "+" : "−") + Math.abs(v).toFixed(1) + " pts");
  const smmC = v => (v === null || v === undefined || !isFinite(v) ? "var(--ink-2)" : v >= 0 ? "var(--up)" : "var(--down)");
  const smmRs = v => (v === null || v === undefined || !isFinite(v) ? "—" : "₹" + Math.round(v).toLocaleString("en-IN"));
  const smmLk = v => (v === null || v === undefined || !isFinite(v) ? "—" : "₹" + (v / 1e5).toFixed(2) + " L");
  const smmNum = v => (v === null || v === undefined || !isFinite(v) ? "—" : Math.round(v).toLocaleString("en-IN"));
  const smmGc = g => `<td style="color:${smmC(g)}">${smmP(g)}</td>`;
  // Metric for the tables: Net Sales, Orders, Discount, Dis % (discount over gross) and AOV (net over orders).
  const SMM_TM = [["net", "Net Sales"], ["orders", "Orders"], ["disc", "Discount"], ["discPct", "Dis %"], ["aov", "AOV"]];
  const smmTMName = m => (SMM_TM.find(x => x[0] === m) || SMM_TM[0])[1];
  const smmTMOf = key => (SMM.tm && SMM.tm[key]) || "net";
  // The totals of some stores in one month: net, orders, discount and gross (rupees), from the per-store figures.
  const smmZero = () => ({ net: 0, ord: 0, disc: 0, gross: 0 });
  function smmTot(g, stores, m) {
    const t = smmZero();
    if (!g) return t;
    for (const i of stores) {
      const sm = g.stores.get(i), x = g.extra ? g.extra.get(i) : null;
      if (sm) t.net += sm[m];
      if (x) { t.ord += x.ord[m]; t.disc += x.disc[m]; t.gross += x.gross[m]; }
    }
    return t;
  }
  // A table's figure for a metric, from the totals (the ratios are worked out from the totals, not averaged).
  const smmTV = (t, metric) => (metric === "orders" ? t.ord : metric === "disc" ? t.disc :
    metric === "discPct" ? (t.gross ? (t.disc / t.gross) * 100 : null) : metric === "aov" ? (t.ord ? t.net / t.ord : null) : t.net);
  // The growth of a metric: a percentage, or the change in points for Dis %.
  const smmTG = (metric, cur, base) => {
    if (cur === null || base === null || cur === undefined || base === undefined || !isFinite(cur) || !isFinite(base)) return null;
    return metric === "discPct" ? cur - base : (base ? (cur / base - 1) * 100 : null);
  };
  const smmTF = (metric, v) => (v === null || v === undefined || !isFinite(v) ? "—" : metric === "orders" ? smmNum(v) :
    metric === "discPct" ? v.toFixed(1) + "%" : smmRs(v));
  // A growth cell. For Dis % a rise is a worse result, so it shows red.
  const smmTGc = (metric, g, bold) => {
    if (g === null || g === undefined || !isFinite(g)) return `<td style="color:var(--ink-2)">—</td>`;
    const good = metric === "discPct" ? g <= 0 : g >= 0;
    const txt = metric === "discPct" ? (g >= 0 ? "+" : "−") + Math.abs(g).toFixed(1) + " pts" : smmP(g);
    return `<td style="color:${good ? "var(--up)" : "var(--down)"}">${bold ? "<b>" + txt + "</b>" : txt}</td>`;
  };
  // The metric choice of one table, on its own row.
  const smmTMSel = (key, metric) => `<div class="smm-tm"><label class="mt-f"><span class="muted">Metric</span><select data-smm-tm="${key}">` +
    SMM_TM.map(([v, l]) => `<option value="${v}"${v === metric ? " selected" : ""}>${l}</option>`).join("") + `</select></label></div>`;
  const smmMax = () => smmMonOf(M.last_day);
  const smmOff = () => M.sources.indexOf("In Store");
  const smmSess = idx => String((M.sessions || [])[idx] || "Unknown").trim() || "Unknown";
  const smmBrand = idx => String((M.brands || [])[idx] || "").trim() || "(blank)";
  const smmTypes = () => M.types || M.storeTypes || [];
  const smmStoreById = i => M.stores.find(s => s.i === i) || { i, name: "Store " + i, a: -1, region: "", type: "" };
  const smmStyle = () => {
    if (document.getElementById("smm-style")) return;
    const st = document.createElement("style");
    st.id = "smm-style";
    st.textContent = ".smm-bar{display:flex;flex-direction:column;gap:8px;margin-bottom:12px}" +
      ".smm-row{display:flex;flex-wrap:wrap;gap:10px 14px;align-items:flex-end}";
    document.head.appendChild(st);
  };

  // Day key -> month index (January 2025 is 0), built once for all the days of the data.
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

  // The source choice: offline (In Store), online (every other source), or one source (src:N).
  function smmSourceOpts() {
    const off = smmOff();
    const opts = [["offline", "Offline (In Store)"], ["online", "Online (all other sources)"]];
    M.sources.forEach((name, i) => { if (i !== off) opts.push(["src:" + i, name]); });
    return opts;
  }
  // The page's filters at the top (S) apply to these views; the AM is this view's own choice.
  function smmSyncFilters() {
    const src = typeof S !== "undefined" ? S : {};
    const ch = src.source && src.source !== "all" ? "src:" + src.source : "all";
    SMM.f = { brand: src.brand || "all", region: src.region || "all", type: src.type || "all", session: src.session || "all",
              store: src.store || "all", channel: ch, am: SMM.f.am };
  }
  function smmRowOk(r, f) {
    if (f.brand !== "all" && r[2] !== +f.brand) return false;
    if (f.type !== "all" && r[3] !== +f.type) return false;
    if (f.region !== "all" && r[4] !== +f.region) return false;
    if (f.session !== "all" && r[6] !== +f.session) return false;
    if (f.channel !== "all") {
      const off = smmOff(), ch = String(f.channel);
      if (ch === "offline" && r[5] !== off) return false;
      if (ch === "online" && r[5] === off) return false;
      if (ch.startsWith("src:") && r[5] !== +ch.slice(4)) return false;
    }
    return true;
  }
  function smmStoreOk(s, f) {
    if (f.store !== "all" && s.i !== +f.store) return false;
    if (f.am !== "all" && s.a !== +f.am) return false;
    if (f.type !== "all" && OVERALL_ONLY.includes(String(s.name).trim().toLowerCase())) return false;
    return true;
  }

  // One pass over the store files. keyOf(row, store) gives the group of a row (null leaves it out). For each group: the net
  // sales and orders by month, and each store's net sales by month. With withExtra, also each store's orders, gross, discount,
  // offline and online sales by month (the chart's metrics).
  function smmPass(f, keyOf, withExtra) {
    const out = new Map(), nm = smmMax() + 1, off = smmOff();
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
          g = { net: new Float64Array(nm), ord: new Float64Array(nm), stores: new Map(), extra: withExtra ? new Map() : null };
          out.set(k, g);
        }
        const v = r[7] / 100;
        g.net[mi] += v;
        g.ord[mi] += r[10];
        let sm = g.stores.get(s.i);
        if (!sm) { sm = new Float64Array(nm); g.stores.set(s.i, sm); }
        sm[mi] += v;
        if (withExtra) {
          let x = g.extra.get(s.i);
          if (!x) {
            x = { ord: new Float64Array(nm), gross: new Float64Array(nm), disc: new Float64Array(nm), off: new Float64Array(nm), on: new Float64Array(nm) };
            g.extra.set(s.i, x);
          }
          x.ord[mi] += r[10];
          x.gross[mi] += r[8] / 100;
          x.disc[mi] += r[9] / 100;
          if (r[5] === off) x.off[mi] += v; else x.on[mi] += v;
        }
      }
    }
    return out;
  }
  // All stores under the filters, as one group (with the chart's extra figures).
  function smmAll(f) {
    const nm = smmMax() + 1;
    return smmPass(f, () => "all", true).get("all") || { net: new Float64Array(nm), ord: new Float64Array(nm), stores: new Map(), extra: new Map() };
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
  // The chart's value for one metric in month m, over the stores given.
  function smmSeries(all, stores, metric, m) {
    let num = 0, den = 0;
    for (const i of stores) {
      const sm = all.stores.get(i), x = all.extra ? all.extra.get(i) : null;
      if (!sm) continue;
      if (metric === "net") num += sm[m];
      else if (metric === "orders") num += x ? x.ord[m] : 0;
      else if (metric === "off") num += x ? x.off[m] : 0;
      else if (metric === "on") num += x ? x.on[m] : 0;
      else if (metric === "dis") { num += x ? x.disc[m] : 0; den += x ? x.gross[m] : 0; }
    }
    if (metric === "dis") return den ? (num / den) * 100 : null;
    return num;
  }
  // A store's brand-by-channel figures for Month X and Month Y, under the filters.
  function smmStoreDetail(i, X, Y, f, metric) {
    const off = smmOff(), rows = STORE_ROWS.get(i) || [];
    const cell = {};
    for (const r of rows) {
      if (!smmRowOk(r, f)) continue;
      const mi = smmMonOf(r[0]);
      if (mi !== X && mi !== Y) continue;
      const k = r[2] + "|" + (r[5] === off ? "off" : "on");
      const c = cell[k] || (cell[k] = { x: smmZero(), y: smmZero() });
      const v = mi === X ? c.x : c.y;
      v.net += r[7] / 100; v.ord += r[10]; v.disc += r[9] / 100; v.gross += r[8] / 100;
    }
    const brands = [...new Set(Object.keys(cell).map(k => +k.split("|")[0]))].sort((p, q) => p - q);
    const pair = c => `<td>${smmTF(metric, smmTV(c.y, metric))}</td><td>${smmTF(metric, smmTV(c.x, metric))}</td>` +
      smmTGc(metric, smmTG(metric, smmTV(c.x, metric), smmTV(c.y, metric)));
    const body = brands.map(b => {
      const o = cell[b + "|off"] || { x: smmZero(), y: smmZero() }, n = cell[b + "|on"] || { x: smmZero(), y: smmZero() };
      return `<tr><td>${smmEsc(smmBrand(b))}</td>${pair(o)}${pair(n)}</tr>`;
    }).join("");
    return `<div class="scroll"><table class="tbl"><thead><tr><th>Brand</th><th>Offline: ${smmLabel(Y)}</th>` +
      `<th>Offline: ${smmLabel(X)}</th><th>Growth</th><th>Online: ${smmLabel(Y)}</th><th>Online: ${smmLabel(X)}</th><th>Growth</th></tr></thead>` +
      `<tbody>${body || `<tr><td colspan="7" class="muted">No sales for this store in these months.</td></tr>`}</tbody></table></div>`;
  }

  function smmTable(heads, rows) {
    return `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead>` +
      `<tbody>${rows.join("")}</tbody></table></div>`;
  }

  // The filter bar, on two rows. kind: "sssg" (months A and B, the chart's range and metric, and the filters) or
  // "monthlypres" (the current month, and the filters).
  function smmBar(kind) {
    smmStyle();
    const sel = (key, label, opts, cur) => `<label class="mt-f"><span class="muted">${label}</span><select data-smm="${key}">` +
      `<option value="all"${cur === "all" ? " selected" : ""}>All</option>` +
      opts.map(([v, l]) => `<option value="${v}"${String(cur) === String(v) ? " selected" : ""}>${smmEsc(l)}</option>`).join("") + `</select></label>`;
    const plain = (key, label, opts, cur) => `<label class="mt-f"><span class="muted">${label}</span><select data-smm="${key}">` +
      opts.map(([v, l]) => `<option value="${v}"${String(cur) === String(v) ? " selected" : ""}>${smmEsc(l)}</option>`).join("") + `</select></label>`;
    const months = [...Array(smmMax() + 1).keys()].map(mi => [mi, smmLabel(mi)]);
    const cells = [plain("a", "Current month", months, SMM.a)];
    if (kind === "sssg") cells.push(plain("b", "Compare with (base month)", months, SMM.b), plain("from", "Chart from", months, SMM.from),
      plain("to", "Chart to", months, SMM.to), plain("metric", "Chart metric", SMM_METRICS, SMM.metric));
    cells.push(sel("am", "AM", (M.ams || []).map((a, i) => [i, a]), SMM.f.am));
    const note = kind === "sssg" ? `<p class="sub">Current month ends the 12 months shown; Compare with starts them; Chart from and Chart to set any range. Every table below follows these.</p>` : "";
    return `<div class="smm-bar"><div class="smm-row">${cells.join("")}</div>${note}</div>`;
  }

  // The chart: the live base (stores with sales in Month B) over the chosen months, for the chosen metric, with the growth on
  // the same month last year (in % for the money, the orders and the channel sales; in points for Dis %).
  function smmChart(points, metric) {
    const W = 720, H = 200, L = 56, R = 16, T = 18, B = 26, ROW = H + 24;
    const max = Math.max(1, ...points.map(p => (p.value || 0))) * 1.1;
    const bw = (W - L - R) / Math.max(1, points.length);
    const fmt = v => (v === null || v === undefined ? "—" : metric === "dis" ? v.toFixed(1) + "%" : metric === "orders" ? Math.round(v).toLocaleString("en-IN") : (v / 1e5).toFixed(1));
    let svg = `<svg viewBox="0 0 ${W} ${ROW + 10}" width="100%" role="img">`;
    points.forEach((p, i) => {
      const x0 = L + i * bw + bw * 0.15, w = bw * 0.7, h = ((p.value || 0) / max) * (H - T - B), y0 = H - B - h;
      const cx = (x0 + w / 2).toFixed(1);
      svg += `<rect x="${x0.toFixed(1)}" y="${y0.toFixed(1)}" width="${w.toFixed(1)}" height="${h.toFixed(1)}" fill="#3b82f6"/>`;
      svg += `<text x="${cx}" y="${(y0 - 4).toFixed(1)}" text-anchor="middle" font-size="10" style="fill:var(--ink)">${fmt(p.value)}</text>`;
      svg += `<text x="${cx}" y="${H - 8}" text-anchor="middle" font-size="10" style="fill:var(--ink-2)">${p.label}</text>`;
      const g = p.growth;
      svg += `<text x="${cx}" y="${ROW}" text-anchor="middle" font-size="11" font-weight="600" style="fill:${g === null || g === undefined ? "var(--ink-2)" : g >= 0 ? "#22c55e" : "#f87171"}">${metric === "dis" ? smmPts(g) : smmP(g)}</text>`;
    });
    svg += `<text x="${L - 6}" y="${ROW}" text-anchor="end" font-size="11" style="fill:var(--ink-2)">Growth</text>`;
    return svg + "</svg>";
  }

  // The SSSG tab.
  function smmSSSGView() {
    const A = SMM.a, B = SMM.b, f = SMM.f;
    const all = smmAll(f);
    const { same, liveY } = smmSame(all, A, B);
    // Summary: the live and same stores, the metric of the same stores in each month, and its growth.
    const mS = smmTMOf("summary");
    const sumB = smmTV(smmTot(all, same, B), mS), sumA = smmTV(smmTot(all, same, A), mS);
    const summary = smmTable(["Measure", "Value"], [
      `<tr><td>Live stores in ${smmLabel(B)} (the base)</td><td>${smmNum(liveY.length)}</td></tr>`,
      `<tr><td>Same stores (sales in both months)</td><td>${smmNum(same.length)}</td></tr>`,
      `<tr><td>${smmTMName(mS)} of the same stores, ${smmLabel(B)}</td><td>${smmTF(mS, sumB)}</td></tr>`,
      `<tr><td>${smmTMName(mS)} of the same stores, ${smmLabel(A)}</td><td>${smmTF(mS, sumA)}</td></tr>`,
      `<tr><td><b>${mS === "discPct" ? "Change in Dis %" : "SSSG%"} (${smmLabel(A)} against ${smmLabel(B)})</b></td>` +
        smmTGc(mS, smmTG(mS, sumA, sumB), true) + `</tr>`
    ]);
    // A group table (brand, region, source, session): the stores in Month B, the metric in B and A, and its growth.
    const grp = (key, title, keyOf, nameOf) => {
      const m = smmTMOf(key), g = smmPass(f, keyOf, true);
      const rows = [...g.keys()].map(k => {
        const x = g.get(k), stores = [...x.stores.keys()];
        const count = stores.filter(i => x.stores.get(i)[B] > 0).length;
        const y = smmTV(smmTot(x, same, B), m), v = smmTV(smmTot(x, same, A), m);
        return { name: nameOf(k), count, y, v, g: smmTG(m, v, y), sort: y || 0 };
      }).sort((p, q) => q.sort - p.sort)
        .map(x => `<tr><td>${smmEsc(x.name)}</td><td>${smmNum(x.count)}</td><td>${smmTF(m, x.y)}</td><td>${smmTF(m, x.v)}</td>${smmTGc(m, x.g)}</tr>`);
      return `<h2>${title}</h2>${smmTMSel(key, m)}` + smmTable(["", "Stores", smmLabel(B), smmLabel(A), m === "discPct" ? "Change (pts)" : "SSSG %"], rows);
    };
    const off = smmOff();
    const brandT = grp("brand", "By brand", r => r[2], k => smmBrand(k));
    const regionT = grp("region", "By region", r => r[4], k => M.regions[k]);
    const sourceT = grp("source", "By source", r => (r[5] === off ? "offline" : "online"),
      k => (k === "offline" ? "Offline (In Store)" : "Online (other sources)"));
    const sessionT = grp("session", "Session-wise performance", r => smmSess(r[6]), k => k);
    // AM: each manager opens to its stores; each store opens to its brand-by-source figures.
    const mA = smmTMOf("am"), amG = smmPass(f, (r, s) => s.a, true);
    const amRows = [];
    for (const [a, g] of [...amG.entries()].sort((p, q) => q[1].net[A] - p[1].net[A])) {
      const stores = [...g.stores.keys()];
      const count = stores.filter(i => g.stores.get(i)[B] > 0).length;
      const y = smmTV(smmTot(g, same, B), mA), v = smmTV(smmTot(g, same, A), mA);
      const open = SMM.amOpen.has(a);
      amRows.push(`<tr class="ins-am"><td><button data-smm-am="${a}">${open ? "▾" : "▸"} ${smmEsc(M.ams[a] || "Unassigned")}</button></td>` +
        `<td>${smmNum(count)}</td><td>${smmTF(mA, y)}</td><td>${smmTF(mA, v)}</td>${smmTGc(mA, smmTG(mA, v, y))}</tr>`);
      if (open) {
        for (const [i, sm] of [...all.stores.entries()].filter(([i]) => smmStoreById(i).a === a)) {
          if (sm[B] <= 0 && sm[A] <= 0) continue;
          const name = smmStoreById(i).name, sOpen = SMM.storeOpen.has(i);
          const sy = smmTV(smmTot(all, [i], B), mA), sv = smmTV(smmTot(all, [i], A), mA);
          amRows.push(`<tr class="ins-st"><td><button data-smm-store="${i}">${sOpen ? "▾" : "▸"} ${smmEsc(name)}</button></td>` +
            `<td>${sm[B] > 0 ? "1" : "0"}</td><td>${smmTF(mA, sy)}</td><td>${smmTF(mA, sv)}</td>` +
            smmTGc(mA, sm[B] > 0 && sm[A] > 0 ? smmTG(mA, sv, sy) : null) + `</tr>`);
          if (sOpen) amRows.push(`<tr class="ins-st"><td colspan="5">${smmStoreDetail(i, A, B, f, mA)}</td></tr>`);
        }
      }
    }
    const amT = `<h2>By area manager</h2><p class="sub">Click a manager to see its stores. Click a store to see its brand and source figures.</p>` +
      smmTMSel("am", mA) + smmTable(["Area manager / store", "Stores", smmLabel(B), smmLabel(A), mA === "discPct" ? "Change (pts)" : "SSSG %"], amRows);
    // Chart: the live base over the chosen months, for the chosen metric, with the growth on the same month last year.
    const metric = SMM.metric || "net";
    const metricName = (SMM_METRICS.find(x => x[0] === metric) || SMM_METRICS[0])[1];
    const pts = [];
    for (let m = SMM.from; m <= SMM.to; m++) {
      const v = smmSeries(all, liveY, metric, m);
      const hasLY = m - 12 >= 0;
      const ly = hasLY ? smmSeries(all, liveY, metric, m - 12) : null;
      const growth = !hasLY || v === null || ly === null ? null : metric === "dis" ? v - ly : smmPct(v, ly);
      pts.push({ label: smmShort(m), value: v, growth });
    }
    const chart = `<h2>Live stores: ${smmEsc(metricName)} and growth</h2>` +
      `<p class="sub">The stores live in ${smmLabel(B)}. Growth is against the same month last year${metric === "dis" ? " (in points for Dis %)" : ""}.</p>` +
      smmChart(pts, metric);
    // Store-wise performance, after the chart: every store with sales in either month, ranked by its growth.
    const mT = smmTMOf("store");
    const storeRows = [...all.stores.entries()].filter(([, sm]) => sm[B] > 0 || sm[A] > 0).map(([i, sm]) => {
      const s = smmStoreById(i), by = smmTV(smmTot(all, [i], B), mT), av = smmTV(smmTot(all, [i], A), mT);
      const b = sm[B], a = sm[A];
      return { name: s.name, region: M.regions[s.region] || s.region || "", am: (M.ams || [])[s.a] || "Unassigned", by, av,
               g: b > 0 && a > 0 ? smmTG(mT, av, by) : null, status: b > 0 && a <= 0 ? "Closed in " + smmShort(A) : b <= 0 && a > 0 ? "New in " + smmShort(A) : "Live" };
    }).sort((p, q) => (q.g === null ? -1e9 : q.g) - (p.g === null ? -1e9 : p.g));
    const storeT = `<h2>Store-wise performance</h2><p class="sub">Every store with sales in either month, under the filters. Ranked by growth.</p>` +
      smmTMSel("store", mT) + smmTable(["Store", "Region", "AM", smmLabel(B), smmLabel(A), mT === "discPct" ? "Change (pts)" : "SSSG %", "Status"],
        storeRows.map(x => `<tr><td>${smmEsc(x.name)}</td><td>${smmEsc(x.region)}</td><td>${smmEsc(x.am)}</td><td>${smmTF(mT, x.by)}</td>` +
          `<td>${smmTF(mT, x.av)}</td>${smmTGc(mT, x.g)}<td>${smmEsc(x.status)}</td></tr>`));
    const mTr = smmTMOf("trend");
    return `<section class="block"><h2>SSSG%: ${smmLabel(A)} against ${smmLabel(B)}</h2>` +
      `<p class="sub">Same stores: stores with sales in both months, under the filters. Sarjapura 3 counts in the overall view only.${SMM.swapped ? " The two months were swapped, so the current month is the later one." : ""}</p>` +
      smmTMSel("summary", mS) + summary + `</section>` +
      `<section class="block">${brandT}</section><section class="block">${regionT}</section>` +
      `<section class="block">${sourceT}</section><section class="block">${sessionT}</section>` +
      `<section class="block">${amT}</section>` +
      `<section class="block">${chart}</section>` +
      `<section class="block"><h2>SSSG% and YoY%: the months selected above</h2>${smmTMSel("trend", mTr)}${smmTrend12(all, SMM.from, SMM.to, mTr)}</section>` +
      `<section class="block">${storeT}</section>`;
  }

  // Ratings: Swiggy and Zomato combined. A rating row: day, store, brand, type, region, platform, rated orders, rating
  // sum (x100), orders, the 1 to 5 star counts (s1..s5), issues, and the issue counts.
  function smmRatingOk(r, f) {
    if (f.brand !== "all" && r[2] !== +f.brand) return false;
    if (f.type !== "all" && r[3] !== +f.type) return false;
    if (f.region !== "all" && r[4] !== +f.region) return false;
    if (f.store !== "all" && r[1] !== +f.store) return false;
    if (f.am !== "all" && smmStoreById(r[1]).a !== +f.am) return false;
    return true;
  }
  function smmRate(f, from, to) {
    const plats = new Set(["Swiggy", "Zomato"].map(p => (M.platforms || []).indexOf(p)).filter(x => x >= 0));
    const t = { rated: 0, sum: 0, orders: 0, s1: 0, s2: 0, s5: 0 };
    for (const r of RAT.rows) {
      if (r[0] < from || r[0] > to || !plats.has(r[5]) || !smmRatingOk(r, f)) continue;
      t.rated += r[6]; t.sum += r[7]; t.orders += r[8]; t.s1 += r[9]; t.s2 += r[10]; t.s5 += r[13];
    }
    return { rated: t.rated, orders: t.orders, avg: t.rated ? t.sum / 100 / t.rated : null,
             bt: t.rated ? ((t.s1 + t.s2) / t.rated) * 100 : null, awe: t.rated ? (t.s5 / t.rated) * 100 : null };
  }
  function smmRatingSection(f) {
    if (typeof RAT === "undefined" || !RAT || !RAT.rows) return `<p class="muted">Rating data is loading.</p>`;
    const A = SMM.a, P = A - 1, Y = A - 12;
    const get = mi => (mi >= 0 ? smmRate(f, monStart(mi), monEnd(mi)) : null);
    const ca = get(A), cp = get(P), cy = get(Y);
    const row = (label, pick, fmt, diff) => {
      const a = ca ? pick(ca) : null, p = cp ? pick(cp) : null, y = cy ? pick(cy) : null;
      const g = a === null || p === null ? null : a - p;
      const gy = a === null || y === null ? null : a - y;
      const grow = diff === "pct" ? smmPct(a, p) : g;
      const growy = diff === "pct" ? smmPct(a, y) : gy;
      const txt = v => (v === null || v === undefined ? "—" : fmt(v));
      const showG = diff === "pct" ? smmP(grow) : (grow === null ? "—" : (grow >= 0 ? "+" : "−") + Math.abs(grow).toFixed(diff === "avg" ? 2 : 1) + (diff === "pts" ? " pts" : ""));
      const showY = diff === "pct" ? smmP(growy) : (growy === null ? "—" : (growy >= 0 ? "+" : "−") + Math.abs(growy).toFixed(diff === "avg" ? 2 : 1) + (diff === "pts" ? " pts" : ""));
      return `<tr><td>${label}</td><td>${txt(a)}</td><td>${txt(p)}</td><td style="color:${smmC(diff === "pct" ? grow : g)}">${showG}</td>` +
             `<td>${txt(y)}</td><td style="color:${smmC(diff === "pct" ? growy : gy)}">${showY}</td></tr>`;
    };
    const tbl = smmTable(["Swiggy + Zomato", smmLabel(A), smmLabel(P), "vs previous", smmLabel(Y), "YoY"], [
      row("Rated orders", v => v.rated, v => smmNum(v), "pct"),
      row("Average rating", v => v.avg, v => v.toFixed(2), "avg"),
      row("BT (1 and 2 stars) %", v => v.bt, v => v.toFixed(1) + "%", "pts"),
      row("Awesome (5 stars) %", v => v.awe, v => v.toFixed(1) + "%", "pts")]);
    return `<p class="sub">Combined Swiggy and Zomato ratings. BT: the share of 1 and 2 star ratings. Awesome: the share of 5 star ratings.</p>${tbl}`;
  }

  // Food cost: the monthly file, read once. The months are in data.months as "YYYY-MM".
  function smmFcLoad() {
    if (SMM_FC.loaded || SMM_FC.loading) return;
    SMM_FC.loading = true;
    if (typeof loadGz !== "function") { SMM_FC.error = "the data reader is not available"; SMM_FC.loaded = true; SMM_FC.loading = false; return; }
    loadGz("data/food_cost_monthly.json.gz").then(d => {
      SMM_FC.data = d; SMM_FC.loaded = true; SMM_FC.loading = false; render();
    }).catch(e => {
      SMM_FC.error = String((e && e.message) || e); SMM_FC.loaded = true; SMM_FC.loading = false; render();
    });
  }
  // One month's food cost under the filters: the stores of the file that are on the dashboard, and the store filters apply.
  function smmFcMonth(f, mi) {
    const data = SMM_FC.data || { months: {} };
    const key = (2025 + Math.floor(mi / 12)) + "-" + String((mi % 12) + 1).padStart(2, "0");
    const rows = (data.months || {})[key] || null;
    if (!rows) return null;
    const base = data.base || 35;
    const byName = new Map(M.stores.map(s => [String(s.name).trim().toLowerCase(), s]));
    const t = { sales: 0, ideal: 0, actual: 0, shrink: 0, variance: 0, stores: 0, above: 0 };
    for (const r of rows.stores || []) {
      const s = byName.get(String(r.name).trim().toLowerCase());
      if (!s || !smmStoreOk(s, f)) continue;
      if (f.region !== "all" && s.region !== M.regions[+f.region]) continue;
      if (f.type !== "all" && s.type !== smmTypes()[+f.type]) continue;
      if (!r.sales) continue;
      t.stores++;
      t.sales += r.sales; t.ideal += r.ideal; t.actual += r.actual; t.shrink += r.shrink; t.variance += r.variance;
      if (r.actual / r.sales * 100 > base) t.above++;
    }
    const pc = v => (t.sales ? (v / t.sales) * 100 : null);
    return { stores: t.stores, sales: t.sales, ideal: pc(t.ideal), actual: pc(t.actual), shrink: pc(t.shrink), variance: pc(t.variance), above: t.above, base };
  }
  function smmFoodSection(f) {
    return window.FB_FCT ? FB_FCT.summaryHtml(f) : `<p class="muted">Food cost is not in this site yet. The Food Cost tab shows it once the monthly food cost data is added.</p>`;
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
    const s2 = smmLast12Mp(all, A, trading);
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
    const chanG = smmPass(f, r => (r[5] === off ? "Offline (In Store)" : "Online (other sources)"), false);
    const chanRows = [...chanG.entries()].map(([k, g]) => {
      const sg = smmGroupRow(g, same, A, Y);
      return `<tr><td>${smmEsc(k)}</td><td>${smmLk(g.net[A])}</td><td>${smmLk(g.net[P])}</td><td>${smmLk(g.net[Y])}</td>` +
        `${smmGc(smmPct(g.net[A], g.net[P]))}${smmGc(smmPct(g.net[A], g.net[Y]))}${smmGc(sg.growth)}</tr>`;
    });
    const s5 = smmTable(["Channel", smmLabel(A), smmLabel(P), smmLabel(Y), "vs previous", "YoY %", "SSSG %"], chanRows);
    // 6. session
    const sessG = smmPass(f, r => smmSess(r[6]), false);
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
      `<section class="block"><h2>Rating</h2>${smmRatingSection(f)}${smmRatingItemsSection()}</section>` +
      `<section class="block"><h2>Food cost (actual, variance, shrinkage)</h2>${smmFoodSection(f)}</section>`;
  }

  // The same stores: the stores with sales in the month and in the same month last year. Returns this year's sales of those
  // stores, and last year's sales of the same stores.
  function smmSameYear(all, m) {
    let thisY = 0, lastY = 0;
    for (const [, sm] of all.stores) if (sm[m] > 0 && sm[m - 12] > 0) { thisY += sm[m]; lastY += sm[m - 12]; }
    return { thisY, lastY };
  }
  // The months from..to, for the SSSG tab, for the chosen metric: the same stores (this year, last year, growth) and the total
  // (this year, last year, growth). Months with no last year (before January 2025) show a dash.
  function smmTrend12(all, from, to, metric) {
    const rows = [], allStores = [...all.stores.keys()], pts = metric === "discPct";
    for (let m = Math.max(0, from); m <= Math.min(to, smmMax()); m++) {
      const ly = m - 12 >= 0;
      const same = ly ? allStores.filter(i => { const sm = all.stores.get(i); return sm[m] > 0 && sm[m - 12] > 0; }) : [];
      const thisY = ly ? smmTV(smmTot(all, same, m), metric) : null;
      const lastY = ly ? smmTV(smmTot(all, same, m - 12), metric) : null;
      const totLast = ly ? smmTV(smmTot(all, allStores, m - 12), metric) : null;
      const totThis = smmTV(smmTot(all, allStores, m), metric);
      rows.push(`<tr><td>${smmLabel(m)}</td><td>${ly ? smmTF(metric, thisY) : "—"}</td><td>${ly ? smmTF(metric, lastY) : "—"}</td>` +
        `${smmTGc(metric, ly ? smmTG(metric, thisY, lastY) : null)}<td>${ly ? smmTF(metric, totLast) : "—"}</td>` +
        `<td>${smmTF(metric, totThis)}</td>${smmTGc(metric, ly ? smmTG(metric, totThis, totLast) : null)}</tr>`);
    }
    return smmTable(["Month", "Same stores: this year", "Same stores: last year", pts ? "Change (pts)" : "SSSG %",
      "Total: last year", "Total: this year", pts ? "Change (pts)" : "YoY %"], rows);
  }
  // The last 12 months, for the Monthly Presentation: the trading stores, the total sales (this year, last year, YoY %), the same
  // stores (this year, last year, SSSG %) and the change against the month before.
  function smmLast12Mp(all, A, trading) {
    const rows = [];
    for (let m = A - 11; m <= A; m++) {
      if (m < 0) continue;
      const ly = m - 12 >= 0;
      const pv = m - 1 >= 0 ? all.net[m - 1] : null;
      const same = ly ? smmSameYear(all, m) : { thisY: 0, lastY: 0 };
      const sssg = ly && same.lastY ? smmPct(same.thisY, same.lastY) : null;
      const totLast = ly ? all.net[m - 12] : null;
      rows.push(`<tr><td>${smmLabel(m)}</td><td>${smmNum(trading(m))}</td><td>${smmRs(all.net[m])}</td><td>${ly ? smmRs(totLast) : "—"}</td>` +
        `${smmGc(ly && totLast ? smmPct(all.net[m], totLast) : null)}<td>${ly ? smmRs(same.thisY) : "—"}</td><td>${ly ? smmRs(same.lastY) : "—"}</td>` +
        `${smmGc(sssg)}${smmGc(pv ? smmPct(all.net[m], pv) : null)}</tr>`);
    }
    return smmTable(["Month", "Trading stores", "Total: this year", "Total: last year", "YoY %", "Same stores: this year",
                     "Same stores: last year", "SSSG %", "Change vs previous month"], rows);
  }
  // The rating feedback (categories, products, complaints) comes from rating-feedback.js.
  function smmRatingItemsSection() {
    return window.FB_RF ? FB_RF.section(SMM.a) : `<p class="muted">Rating feedback is not loaded yet.</p>`;
  }

  function smmWrap(build) {
    smmInit();
    smmSyncFilters();
    SMM.swapped = false;
    if (SMM.b > SMM.a) { const tmp = SMM.a; SMM.a = SMM.b; SMM.b = tmp; SMM.swapped = true; }
    if (window.FB_INS && FB_INS.INS && !FB_INS.INS.loaded) {
      if (FB_INS.insLoad) FB_INS.insLoad();
      return `<section class="block"><p class="muted">Loading the store data.</p></section>`;
    }
    return build();
  }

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
    if (t && t.dataset && t.dataset.smmTm !== undefined) { SMM.tm[t.dataset.smmTm] = t.value; render(); return; }
    if (!t || !t.dataset || t.dataset.smm === undefined) return;
    const k = t.dataset.smm, v = t.value;
    if (k === "a") { SMM.a = +v; SMM.to = SMM.a; SMM.from = Math.max(0, SMM.a - 11); }
    else if (k === "b") { SMM.b = +v; SMM.from = Math.min(SMM.b, SMM.to); }
    else if (k === "from") { SMM.from = +v; if (SMM.from > SMM.to) SMM.to = SMM.from; }
    else if (k === "to") { SMM.to = +v; if (SMM.from > SMM.to) SMM.from = SMM.to; }
    else if (k === "metric") {
      SMM.metric = v;
    } else if (k === "am") {
      SMM.f.am = v;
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

  window.FB_SMM = { SMM, SMM_FC, smmSyncFilters, smmSameYear, smmRatingItemsSection, smmTrend12, smmLast12Mp, smmPass, smmAll, smmSame, smmGroupRow, smmSeries, smmStoreDetail, smmSSSGView, smmMPView,
                    smmChart, smmSess, smmMonOf, smmInit, smmBar, smmRate, smmFcMonth, smmFcLoad, smmSourceOpts, smmTypes };
})();
