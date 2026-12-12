/* Cancellation (Sales tab): the day chosen on the Daily tab. Closed orders come from the store sales files; cancelled
   orders come from data/cancel_orders.csv.gz (one row per cancelled order). Columns:
   Overall orders (closed + cancelled) | Cancel orders (RDC: cancelled with a listed reason) | Other orders (cancelled with no
   listed reason) | Cancel orders % (RDC divided by overall). The page's filters apply to both kinds of order. */
(function () {
  "use strict";
  const CX = { dim: "brand", chan: "all", open: new Set(), openReason: new Set(), rows: null, loading: false, error: null,
               items: null, itemsError: null, openCat: new Set(), period: "ftd", ftd: null, month: null };
  const CX_EPOCH = Date.UTC(2025, 0, 1);
  const CX_DIMS = [["brand", "Brand"], ["region", "Region"], ["source", "Source"], ["am", "Area manager"]];
  const cxEsc = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;", "'": "&#39;" }[c]));
  const cxNorm = s => String(s == null ? "" : s).trim().toLowerCase();
  const cxIso = key => new Date(CX_EPOCH + key * 86400000).toISOString().slice(0, 10);
  const cxNum = v => Math.round(v).toLocaleString("en-IN");
  const cxIdx = (list, name) => { const w = cxNorm(name); return w && list ? list.findIndex(x => cxNorm(x) === w) : -1; };
  const cxName = (list, i, fallback) => (list && i >= 0 && list[i] !== undefined ? list[i] : fallback);
  const cxOverall = g => g.closed + g.rdc + g.other;
  const cxPct = g => (cxOverall(g) ? (g.rdc / cxOverall(g)) * 100 : null);

  // CSV: a quoted field may hold commas and line breaks.
  function cxParseCsv(text) {
    const rows = []; let row = [], field = "", q = false;
    for (let i = 0; i < text.length; i++) {
      const c = text[i];
      if (q) {
        if (c === "\"") { if (text[i + 1] === "\"") { field += "\""; i++; } else q = false; } else field += c;
      } else if (c === "\"") q = true;
      else if (c === ",") { row.push(field); field = ""; }
      else if (c === "\n" || c === "\r") {
        if (c === "\r" && text[i + 1] === "\n") i++;
        row.push(field); rows.push(row); row = []; field = "";
      } else field += c;
    }
    if (field.length || row.length) { row.push(field); rows.push(row); }
    const head = (rows.shift() || []).map(h => h.trim());
    return rows.filter(r => r.length > 1 || String(r[0] || "").trim())
      .map(r => Object.fromEntries(head.map((h, i) => [h, r[i] === undefined ? "" : r[i]])));
  }
  async function cxFetchCsv(url) {
    const res = await fetch(url, { credentials: "same-origin", cache: "no-store" });
    if (!res.ok) throw new Error(`The cancelled orders could not be read (${res.status}). Run the Cancel workflow, then the dashboard build.`);
    const text = await new Response(res.body.pipeThrough(new DecompressionStream("gzip"))).text();
    return cxParseCsv(text);
  }
  async function cxLoad() {
    if (CX.rows || CX.loading) return;
    CX.loading = true;
    try { CX.rows = await cxFetchCsv("data/cancel_orders.csv.gz"); } catch (err) { CX.error = err.message; }
    try { CX.items = await cxFetchCsv("data/cancel_items.csv.gz"); } catch (err) { CX.items = []; CX.itemsError = err.message; }
    CX.loading = false;
    render();
  }

  // A cancelled order as a sales row, with the same indexes as a sale. The store's type and region come from the store's
  // own sales rows, so the page's filters (store type, region, brand, source) apply to a cancelled order as to a sale.
  function cxStoreAttr(i) {
    const rows = STORE_ROWS.get(i);
    return rows && rows.length ? { type: rows[0][3], region: rows[0][4] } : null;
  }
  function cxAsRow(c, key) {
    const st = (M.stores || []).find(s => cxNorm(s.name) === cxNorm(c.Branch));
    const attr = st ? cxStoreAttr(st.i) : null;
    return [key, st ? st.i : -1, cxIdx(M.brands, c["Brand Name"]),
            attr ? attr.type : cxIdx(M.storeTypes, c["Store Type"]),
            attr ? attr.region : cxIdx(M.regions, c.Region), cxIdx(M.sources, c.Source), -1, 0, 0, 0, 1];
  }
  function cxChanOk(r) {
    if (CX.chan === "all") return true;
    const off = M.sources.indexOf("In Store");
    return CX.chan === "offline" ? r[5] === off : r[5] !== off;
  }
  const cxPass = r => salesPass(r) && cxChanOk(r);
  const amOf = st => (st && M.ams && M.ams[st.a] !== undefined ? M.ams[st.a] : "Unassigned");

  // The day range (FTD: the chosen day; MTD: from the 1st of its month to it). Orders through the page's filters, one record
  // each. A cancelled order carries its bucket.
  function cxMonthStart(key) {
    const d = new Date(CX_EPOCH + key * 86400000);
    return Math.round((Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1) - CX_EPOCH) / 86400000);
  }
  // FTD is a chosen day; by default the last closed day (M.last_day). MTD is a chosen month, from its 1st to the FTD day
  // when it is the FTD's month, or to its last day when it is an earlier month.
  const CX_MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  // The latest day with cancelled orders loaded: a closed day. Today is still open, so it is not the default.
  function cxLatestKey() {
    let latest = "";
    for (const x of CX.rows || []) if (x.Date && x.Date > latest) latest = x.Date;
    return latest ? cxKeyOf(latest) : (M.last_day != null ? M.last_day : PERIOD.key);
  }
  function cxFtdKey() { return CX.ftd != null ? CX.ftd : cxLatestKey(); }
  function cxKeyOf(iso) { return Math.round((Date.parse(iso + "T00:00:00Z") - CX_EPOCH) / 86400000); }
  function cxMonthOf(key) {
    const d = new Date(CX_EPOCH + key * 86400000);
    return d.getUTCFullYear() + "-" + String(d.getUTCMonth() + 1).padStart(2, "0");
  }
  function cxMonthLabel(month) { return CX_MON[+month.slice(5, 7) - 1] + " " + month.slice(0, 4); }
  function cxDayLabel(key) { return new Date(CX_EPOCH + key * 86400000).toUTCString().slice(0, 16); }
  function cxRange(ftdKey) {
    if (CX.period !== "mtd") return [ftdKey, ftdKey];
    const month = CX.month || cxMonthOf(ftdKey);
    const y = +month.slice(0, 4), m = +month.slice(5, 7);
    const first = Math.round((Date.UTC(y, m - 1, 1) - CX_EPOCH) / 86400000);
    const last = Math.round((Date.UTC(y, m, 0) - CX_EPOCH) / 86400000);
    return [first, Math.min(last, ftdKey)];
  }
  function cxRecords(from, to) {
    if (to === undefined) to = from;
    const recs = [];
    const byI = new Map((M.stores || []).map(s => [s.i, s]));
    const byName = new Map((M.stores || []).map(s => [cxNorm(s.name), s]));
    for (const [i, rows] of STORE_ROWS) {
      const st = byI.get(i);
      for (const r of rows) {
        if (r[0] < from || r[0] > to || !cxPass(r)) continue;
        recs.push({ brand: cxName(M.brands, r[2], "Unmatched"), region: cxName(M.regions, r[4], "Unmatched"),
                    source: cxName(M.sources, r[5], "Unmatched"), store: st ? st.name : "Store " + i, am: amOf(st),
                    closed: r[10], rdc: 0, other: 0, bucket: "", cancelled: false });
      }
    }
    const isoFrom = cxIso(from), isoTo = cxIso(to);
    for (const c of CX.rows || []) {
      if (c.Date < isoFrom || c.Date > isoTo) continue;
      const r = cxAsRow(c, from);
      if (!cxPass(r)) continue;
      const st = byName.get(cxNorm(c.Branch));
      const listed = c.Listed === "Yes";
      recs.push({ brand: cxName(M.brands, r[2], c["Brand Name"] || "Unmatched"),
                  region: cxName(M.regions, r[4], c.Region || "Unmatched"),
                  source: cxName(M.sources, r[5], c.Source || "Unmatched"),
                  store: st ? st.name : (c.Branch || "Unmatched"), am: amOf(st),
                  closed: 0, rdc: listed ? 1 : 0, other: listed ? 0 : 1,
                  bucket: c.Bucket || (listed ? "(listed)" : "Others"), cancelled: true });
    }
    return recs;
  }
  // The cancelled orders by bucket (reason), each counted once.
  const CX_BUCKET_LABEL = { "Item OOS": "Out of stock", "Closed in hours": "Restaurant closed",
                            "Auto-disabled": "Auto-disabled (high rejections)", "Device/Power": "Device or power",
                            "Others": "Other reasons", "(listed)": "Listed reason" };
  function cxBuckets(recs) {
    const m = new Map();
    for (const x of recs) {
      if (!x.cancelled) continue;
      const k = x.bucket || "Others";
      const g = m.get(k) || { bucket: k, label: CX_BUCKET_LABEL[k] || k, n: 0 };
      g.n += x.rdc + x.other;
      m.set(k, g);
    }
    return [...m.values()].sort((a, b) => b.n - a.n);
  }
  function cxSum(list, label) {
    const g = { label, closed: 0, rdc: 0, other: 0 };
    for (const x of list) { g.closed += x.closed; g.rdc += x.rdc; g.other += x.other; }
    return g;
  }
  function cxGroups(recs, dim) {
    const m = new Map();
    for (const x of recs) {
      const k = x[dim];
      if (!m.has(k)) m.set(k, []);
      m.get(k).push(x);
    }
    return [...m.entries()].map(([k, list]) => cxSum(list, k)).sort((a, b) => cxOverall(b) - cxOverall(a));
  }
  const cxStoresOf = (recs, am) => cxGroups(recs.filter(x => x.am === am), "store");

  // The products on cancellation: the day's cancelled item lines, by category, then by item. Orders are the distinct
  // cancelled orders that have the item. The page's filters and channel apply.
  function cxProducts(key, to) {
    const isoFrom = cxIso(key), isoTo = cxIso(to === undefined ? key : to), cats = new Map();
    // The reason of each cancelled order, from the orders file (the items file has no reason). An order that is not in the
    // orders file takes the Listed flag as its reason.
    const reasonOf = new Map();
    for (const c of CX.rows || []) {
      if (c.Date < isoFrom || c.Date > isoTo) continue;
      reasonOf.set(String(c["Invoice No"]), c.Bucket || (c.Listed === "Yes" ? "(listed)" : "Others"));
    }
    const fresh = label => ({ label, inv: new Set(), rdc: new Set(), other: new Set(), by: new Map(), net: 0 });
    for (const it of CX.items || []) {
      if (it.Date < isoFrom || it.Date > isoTo || !cxPass(cxAsRow(it, key))) continue;
      const cat = it.Category || "(no category)", name = it["Item Name"] || "(no item)";
      const branch = it.Branch || "Unmatched";
      const label = `${name} (${branch})`;
      const inv = String(it["Invoice No"]);
      const bkt = reasonOf.get(inv) || (it.Listed === "Yes" ? "(listed)" : "Others");
      if (!cats.has(cat)) cats.set(cat, { ...fresh(cat), items: new Map() });
      const g = cats.get(cat);
      if (!g.items.has(label)) g.items.set(label, fresh(label));
      const x = g.items.get(label);
      const net = Number(it["Item Net"]) || 0;
      for (const t of [g, x]) {
        t.inv.add(inv);
        (it.Listed === "Yes" ? t.rdc : t.other).add(inv);
        if (!t.by.has(bkt)) t.by.set(bkt, new Set());
        t.by.get(bkt).add(inv);
        t.net += net;
      }
    }
    const shape = t => ({ label: t.label, orders: t.inv.size, rdcN: t.rdc.size, otherN: t.other.size, net: t.net,
                          by: Object.fromEntries([...t.by].map(([k, s]) => [k, s.size])) });
    return [...cats.values()].map(g => ({ ...shape(g), items: [...g.items.values()].map(shape) }))
      .sort((a, b) => b.orders - a.orders);
  }
  // The reason columns of the products table: the reasons present, in the order of the Cancelled orders by reason table.
  const CX_BUCKET_ORDER = ["Item OOS", "Closed in hours", "Auto-disabled", "Device/Power", "Others", "(listed)"];
  function cxBucketCols(groups) {
    const seen = new Set();
    const walk = list => list.forEach(g => { Object.keys(g.by).forEach(k => seen.add(k)); if (g.items) walk(g.items); });
    walk(groups);
    const pos = k => (CX_BUCKET_ORDER.indexOf(k) < 0 ? 99 : CX_BUCKET_ORDER.indexOf(k));
    return [...seen].sort((a, b) => pos(a) - pos(b) || a.localeCompare(b));
  }
  function cxProductsSection(key, to) {
    if (!CX.items) {
      return `<section class="block"><h2>Products on cancellation</h2><p class="muted">${cxEsc(CX.itemsError || "Loading the products.")}</p></section>`;
    }
    const groups = cxProducts(key, to);
    const cols = cxBucketCols(groups);
    const row = (label, o, attr, cls) => `<tr class="${cls || ""}"><td>${attr || ""}${cxEsc(label)}${attr ? "</button>" : ""}</td>` +
      `<td>${cxNum(o.orders)}</td>${cols.map(k => `<td>${cxNum(o.by[k] || 0)}</td>`).join("")}<td>${cxNum(o.net)}</td></tr>`;
    let body = "";
    for (const g of groups) {
      const open = CX.openCat.has(g.label);
      body += row(`${open ? "▾" : "▸"} ${g.label}`, g, `<button data-cx-cat="${cxEsc(g.label)}">`);
      if (open) for (const x of g.items) body += row(x.label, x, "", "ins-st");
    }
    if (!body) body = `<tr><td colspan="${3 + cols.length}" class="muted">No cancelled items on this day.</td></tr>`;
    return `<section class="block"><h2>Products on cancellation</h2>` +
      `<p class="sub">The cancelled items of the day, by category, split by the reason of the cancelled order. Click a category for its items; each item shows its branch in brackets. Orders = distinct cancelled orders with the item.</p>` +
      `<div class="scroll"><table class="tbl"><thead><tr><th>Category / item</th><th>Cancelled orders</th>` +
      cols.map(k => `<th>${cxEsc(CX_BUCKET_LABEL[k] || k)}</th>`).join("") +
      `<th>Cancelled net sales</th></tr></thead><tbody>${body}</tbody></table></div></section>`;
  }
  function cxRow(label, g, attr, cls) {
    const pct = cxPct(g);
    return `<tr class="${cls || ""}"><td>${attr || ""}${cxEsc(label)}${attr ? "</button>" : ""}</td>` +
      `<td>${cxNum(cxOverall(g))}</td><td>${cxNum(g.rdc)}</td><td>${cxNum(g.other)}</td>` +
      `<td>${pct === null ? "—" : pct.toFixed(1) + "%"}</td></tr>`;
  }
  function cxView() {
    const ftd = cxFtdKey();
    const [from, to] = cxRange(ftd);
    if (CX.error) return `<section class="block"><h2>Cancellation</h2><p class="muted">${cxEsc(CX.error)}</p></section>`;
    if (!CX.rows) { cxLoad(); return `<section class="block"><h2>Cancellation</h2><p class="muted">Loading the cancelled orders.</p></section>`; }
    const loaded = STORE_ROWS.size, all = (M.stores || []).length;
    const note = loaded < all ? `<p class="muted">Loading the store sales: ${loaded} of ${all} stores.</p>` : "";
    const maxDate = (CX.rows || []).reduce((mx, x) => (x.Date && x.Date > mx ? x.Date : mx), "");
    const cover = !maxDate ? `<p class="muted">No cancelled orders are loaded yet.</p>`
      : cxIso(to) > maxDate ? `<p class="muted">There are no cancelled orders up to ${cxIso(to)} yet: they are loaded up to ${maxDate}.</p>`
      : `<p class="muted">Cancelled orders are loaded up to ${maxDate}.</p>`;
    const recs = cxRecords(from, to);
    const groups = cxGroups(recs, CX.dim);
    const total = cxSum(recs, "All");
    const label = (CX_DIMS.find(x => x[0] === CX.dim) || CX_DIMS[0])[1];
    const periodText = CX.period === "mtd"
      ? (from > to ? `MTD: ${cxMonthLabel(cxMonthOf(from))}: no days yet` : `MTD: ${cxMonthLabel(cxMonthOf(from))}, ${cxIso(from)} to ${cxIso(to)}`)
      : `FTD: ${cxDayLabel(to)}`;
    const periods = [["ftd", "FTD"], ["mtd", "MTD"]]
      .map(([v, l]) => `<button type="button" class="cx-chip${CX.period === v ? " on" : ""}" data-cx-period="${v}">${l}</button>`).join("");
    const ftdInput = `<label class="mt-f"><span class="muted">FTD date</span><input type="date" data-cx-ftd="1" value="${cxIso(ftd)}" max="${cxIso(cxLatestKey())}"></label>`;
    const monthList = [];
    for (let i = 0; i < 12; i++) {
      const base = cxMonthOf(ftd);
      let y = +base.slice(0, 4), m = +base.slice(5, 7) - i;
      while (m <= 0) { m += 12; y -= 1; }
      monthList.push(y + "-" + String(m).padStart(2, "0"));
    }
    const curMonth = CX.month || cxMonthOf(ftd);
    const monthSel = `<label class="mt-f"><span class="muted">Month</span><select data-cx-month="1">` +
      monthList.map(x => `<option value="${x}"${x === curMonth ? " selected" : ""}>${cxMonthLabel(x)}</option>`).join("") + `</select></label>`;
    const controls = CX.period === "mtd" ? monthSel : ftdInput;
    const chips = CX_DIMS.map(([v, l]) => `<button type="button" class="cx-chip${CX.dim === v ? " on" : ""}" data-cx-dim="${v}">${l}</button>`).join("");
    const chans = [["all", "All"], ["offline", "Offline (In Store)"], ["online", "Online"]]
      .map(([v, l]) => `<button type="button" class="cx-chip${CX.chan === v ? " on" : ""}" data-cx-chan="${v}">${l}</button>`).join("");
    let body = cxRow("All", total, "", "tot");
    for (const g of groups) {
      if (CX.dim === "am") {
        const open = CX.open.has(g.label);
        body += cxRow(`${open ? "▾" : "▸"} ${g.label}`, g, `<button data-cx-am="${cxEsc(g.label)}">`);
        if (open) for (const s of cxStoresOf(recs, g.label)) body += cxRow(s.label, s, "", "ins-st");
      } else body += cxRow(g.label, g, "");
    }
    const buckets = cxBuckets(recs);
    // Cancel % is on overall orders (closed + cancelled): for a reason, the overall orders of the whole view; for a store under
    // an opened reason, that store's own overall orders.
    const scopeOverall = cxOverall(total);
    const overallOf = new Map(cxGroups(recs, "store").map(g => [g.label, cxOverall(g)]));
    const pctOf = (n, base) => (base ? ((n / base) * 100).toFixed(1) + "%" : "—");
    const bucketRows = buckets.map(b => {
      const open = CX.openReason.has(b.bucket);
      const head = `<tr><td><button type="button" data-cx-reason="${cxEsc(b.bucket)}">${open ? "▾" : "▸"} ${cxEsc(b.label)}</button></td>` +
        `<td>${cxNum(b.n)}</td><td>${cxNum(scopeOverall)}</td><td>${pctOf(b.n, scopeOverall)}</td><td>${cxEsc(b.bucket)}</td></tr>`;
      if (!open) return head;
      const stores = cxReasonStores(recs, b.bucket);
      const rows = stores.map(s => {
        const ov = overallOf.get(s.store) || 0;
        return `<tr class="ins-st"><td>${cxEsc(s.store)}${s.am ? ` <span class="muted">· ${cxEsc(s.am)}</span>` : ""}</td>` +
          `<td>${cxNum(s.n)}</td><td>${cxNum(ov)}</td><td>${pctOf(s.n, ov)}</td><td>${cxEsc(b.bucket)}</td></tr>`;
      }).join("");
      return head + (rows || `<tr class="ins-st"><td colspan="4" class="muted">No stores for this reason.</td></tr>`);
    }).join("") || `<tr><td colspan="4" class="muted">No cancelled orders for these filters.</td></tr>`;
    const bucketSec = `<section class="block"><h2>Cancelled orders by reason</h2>` +
      `<p class="sub">Each cancelled order is counted once, under its bucket. Cancel % = cancelled orders ÷ overall orders ` +
      `(closed + cancelled). Click a reason to see the stores it came from, with each store's own overall orders.</p>` +
      `<div class="scroll"><table class="tbl"><thead><tr><th>Reason</th><th>Cancelled orders</th><th>Overall orders</th>` +
      `<th>Cancel % of overall</th><th>Bucket</th></tr></thead><tbody>${bucketRows}</tbody></table></div></section>`;
    return `<section class="block"><h2>Cancellation: by ${label.toLowerCase()}</h2>` +
      `<p class="sub">Overall orders = closed + cancelled. Cancel orders (RDC) = cancelled with a listed reason. ` +
      `Other orders = cancelled with no listed reason. Cancel orders % = RDC ÷ overall. ${periodText}.</p>${note}${cover}` +
      `<div class="cx-chips">${periods}</div><div class="cx-chips">${controls}</div><div class="cx-chips">${chans}</div><div class="cx-chips">${chips}</div>` +
      `<div class="scroll"><table class="tbl"><thead><tr><th>${label}</th><th>Overall orders</th><th>Cancel orders (RDC)</th>` +
      `<th>Other orders</th><th>Cancel orders %</th></tr></thead><tbody>${body}</tbody></table></div></section>` +
      bucketSec + cxTSections() + cxProductsSection(from, to);
  }

  // The stores behind one reason: their cancelled orders with that reason, largest first.
  function cxReasonStores(recs, bucket) {
    const m = new Map();
    for (const x of recs) {
      if (!x.cancelled || (x.bucket || "Others") !== bucket) continue;
      const g = m.get(x.store) || { store: x.store, am: x.am || "", n: 0 };
      g.n += x.rdc + x.other;
      m.set(x.store, g);
    }
    return [...m.values()].sort((a, b) => b.n - a.n || String(a.store).localeCompare(String(b.store)));
  }

  // Clicks: the dimension, the channel, an area manager (its stores).
  document.addEventListener("click", e => {
    const t = e.target;
    const d = t && t.closest ? t.closest("[data-cx-dim]") : null;
    if (d) { CX.dim = d.dataset.cxDim; CX.open.clear(); render(); return; }
    const p = t && t.closest ? t.closest("[data-cx-period]") : null;
    if (p) { CX.period = p.dataset.cxPeriod; render(); return; }
    const c = t && t.closest ? t.closest("[data-cx-chan]") : null;
    if (c) { CX.chan = c.dataset.cxChan; render(); return; }
    const rsn = t && t.closest ? t.closest("[data-cx-reason]") : null;
    if (rsn) {
      const k = rsn.getAttribute("data-cx-reason");
      if (CX.openReason.has(k)) CX.openReason.delete(k); else CX.openReason.add(k);
      render();
      return;
    }
    const cat = t && t.closest ? t.closest("[data-cx-cat]") : null;
    if (cat) {
      const k = cat.dataset.cxCat;
      if (CX.openCat.has(k)) CX.openCat.delete(k); else CX.openCat.add(k);
      render();
      return;
    }
    const a = t && t.closest ? t.closest("[data-cx-am]") : null;
    if (a) {
      const k = a.dataset.cxAm;
      if (CX.open.has(k)) CX.open.delete(k); else CX.open.add(k);
      render();
    }
  });

  // Tab and wiring: the Cancellation tab is added to the Sales tabs; every other tab is left as it is.
  if (typeof SUBS !== "undefined" && SUBS.sales && !SUBS.sales.some(x => x[0] === "cancel")) {
    SUBS.sales.push(["cancel", "Cancellation"]);
  }
  // ---- Cancellation trend: the day-level trend, by brand, region, source or store, the month to date, and the monthly performance ----
  const CX_T = { dim: "brand" };
  const CX_TDIMS = [["brand", "Brand"], ["region", "Region"], ["source", "Source"], ["store", "Store"]];
  const cxTDayOf = iso => { const d = Math.round((Date.parse(iso + "T00:00:00Z") - CX_EPOCH) / 86400000); return isFinite(d) ? d : null; };
  const cxTMStart = d => { const x = new Date(CX_EPOCH + d * 86400000); return Math.round((Date.UTC(x.getUTCFullYear(), x.getUTCMonth(), 1) - CX_EPOCH) / 86400000); };
  const cxTLabel = (d, opts) => new Date(CX_EPOCH + d * 86400000).toLocaleDateString("en-IN", Object.assign({ timeZone: "UTC" }, opts));
  const cxTDate = d => cxTLabel(d, { day: "numeric", month: "short", year: "numeric" });
  const cxTShort = d => cxTLabel(d, { day: "numeric", month: "short" });
  const cxTWeekday = d => cxTLabel(d, { weekday: "short" });
  const cxTPct = (x, c) => (c + x ? (x / (c + x)) * 100 : null);
  const cxTFmt = p => (p === null || !isFinite(p) ? "—" : p.toFixed(1) + "%");
  // The change in cancel %, in points. A rise is worse, so it shows red.
  const cxTChg = (now, before) => (now === null || before === null ? "—" :
    `<span style="color:${now - before > 0 ? "var(--down)" : "var(--up)"}">${now - before >= 0 ? "+" : "−"}${Math.abs(now - before).toFixed(1)} pts</span>`);
  // One pass over the sales rows and the cancelled orders, under the page filters, up to day end: per day, per month, and per
  // group and day. Each figure is { c: closed orders, x: cancelled orders }.
  function cxTData(end, dim) {
    const days = new Map(), months = new Map(), groups = new Map(), monCache = new Map();
    const bump = (m, k, c, x) => { let v = m.get(k); if (!v) m.set(k, v = { c: 0, x: 0 }); v.c += c; v.x += x; };
    const monthOf = d => { let k = monCache.get(d); if (k === undefined) monCache.set(d, k = new Date(CX_EPOCH + d * 86400000).toISOString().slice(0, 7)); return k; };
    const groupOf = (r, storeName) => (dim === "store" ? storeName : dim === "brand" ? cxName(M.brands, r[2], "Unmatched")
      : dim === "region" ? cxName(M.regions, r[4], "Unmatched") : cxName(M.sources, r[5], "Unmatched"));
    const put = (g, d, c, x) => { let m = groups.get(g); if (!m) groups.set(g, m = new Map()); bump(m, d, c, x); };
    const byI = new Map((M.stores || []).map(s => [s.i, s])), byName = new Map((M.stores || []).map(s => [cxNorm(s.name), s]));
    for (const [i, rows] of STORE_ROWS) {
      const st = byI.get(i), sName = st ? st.name : "Store " + i;
      for (const r of rows) {
        if (r[0] > end || !cxPass(r)) continue;
        bump(days, r[0], r[10], 0);
        bump(months, monthOf(r[0]), r[10], 0);
        put(groupOf(r, sName), r[0], r[10], 0);
      }
    }
    for (const c of CX.rows || []) {
      const d = cxTDayOf(c.Date);
      if (d === null || d > end) continue;
      const r = cxAsRow(c, d);
      if (!cxPass(r)) continue;
      const st = byName.get(cxNorm(c.Branch));
      bump(days, d, 0, 1);
      bump(months, monthOf(d), 0, 1);
      put(groupOf(r, st ? st.name : c.Branch), d, 0, 1);
    }
    return { days, months, groups };
  }
  // The sections under the main table: the day-level trend, the group table, the month to date, the monthly performance.
  function cxTSections() {
    const end = Math.min(CX.ftd != null ? CX.ftd : M.last_day, M.last_day);
    const data = cxTData(end, CX_T.dim);
    const at = (m, d) => m.get(d) || { c: 0, x: 0 };
    const span = (a, b) => { let c = 0, x = 0; for (let d = a; d <= b; d++) { const v = at(data.days, d); c += v.c; x += v.x; } return { c, x }; };
    const table = (heads, body) => `<div class="scroll"><table class="tbl"><thead><tr>${heads.map(h => `<th>${h}</th>`).join("")}</tr></thead>` +
      `<tbody>${body}</tbody></table></div>`;
    // The last 30 days, latest first.
    const dayRows = Array.from({ length: 30 }, (_, i) => end - i).map(d => {
      const v = at(data.days, d), w = at(data.days, d - 7), p = cxTPct(v.x, v.c), pw = cxTPct(w.x, w.c);
      return `<tr><td>${cxTWeekday(d)}</td><td>${cxTDate(d)}</td><td>${cxNum(v.c + v.x)}</td><td>${cxNum(v.x)}</td>` +
        `<td>${cxTFmt(p)}</td><td>${cxTChg(p, pw)}</td></tr>`;
    }).join("");
    // By group: the month to date, then the cancel % of each of the last 7 days.
    const dim = CX_T.dim, dimLabel = (CX_TDIMS.find(x => x[0] === dim) || CX_TDIMS[0])[1];
    const ms = cxTMStart(end), last7 = Array.from({ length: 7 }, (_, i) => end - i);
    const groupRows = [...data.groups.entries()].map(([g, m]) => {
      let c = 0, x = 0;
      for (let d = ms; d <= end; d++) { const v = m.get(d); if (v) { c += v.c; x += v.x; } }
      return { g, c, x, m };
    }).filter(q => q.c + q.x > 0).sort((p, q) => (q.c + q.x) - (p.c + p.x));
    const grpBody = groupRows.map(q => `<tr><td>${cxEsc(q.g)}</td><td>${cxNum(q.c + q.x)}</td><td>${cxNum(q.x)}</td>` +
      `<td>${cxTFmt(cxTPct(q.x, q.c))}</td>` + last7.map(d => { const v = q.m.get(d); return `<td>${v ? cxTFmt(cxTPct(v.x, v.c)) : "—"}</td>`; }).join("") + `</tr>`).join("");
    const dimSel = `<label class="mt-f"><span class="muted">Group by</span><select data-cx-tdim>` +
      CX_TDIMS.map(([v, l]) => `<option value="${v}"${v === dim ? " selected" : ""}>${l}</option>`).join("") + `</select></label>`;
    // Month to date, against the same days of last month.
    const cur = span(ms, end), pm = cxTMStart(ms - 1), prevEnd = Math.min(pm + (end - ms), ms - 1), prev = span(pm, prevEnd);
    const mtdBody = `<tr><td>Overall orders</td><td>${cxNum(cur.c + cur.x)}</td><td>${cxNum(prev.c + prev.x)}</td></tr>` +
      `<tr><td>Cancelled orders</td><td>${cxNum(cur.x)}</td><td>${cxNum(prev.x)}</td></tr>` +
      `<tr><td>Cancel %</td><td>${cxTFmt(cxTPct(cur.x, cur.c))}</td><td>${cxTFmt(cxTPct(prev.x, prev.c))}</td></tr>`;
    // Monthly performance: every month with orders, up to the month of the day picked, latest first.
    const curMonth = new Date(CX_EPOCH + end * 86400000).toISOString().slice(0, 7);
    const monthKeys = [...data.months.keys()].filter(k => k <= curMonth).sort().reverse();
    const monthRows = monthKeys.map((k, i) => {
      const v = data.months.get(k), p = cxTPct(v.x, v.c), pk = monthKeys[i + 1], pv = pk ? data.months.get(pk) : null;
      const pp = pv ? cxTPct(pv.x, pv.c) : null;
      return `<tr><td>${CX_MON[+k.slice(5, 7) - 1]} ${k.slice(0, 4)}</td><td>${cxNum(v.c + v.x)}</td><td>${cxNum(v.x)}</td>` +
        `<td>${cxTFmt(p)}</td><td>${cxTChg(p, pp)}</td></tr>`;
    }).join("");
    return `<section class="block"><h2>Day-level cancellation trend</h2>` +
      `<p class="sub">The last 30 days to ${cxTDate(end)}, latest first. Cancel % = cancelled ÷ overall orders. Change is against the same weekday last week.</p>` +
      table(["Day", "Date", "Overall orders", "Cancelled orders", "Cancel %", "Change vs last week"], dayRows) + `</section>` +
      `<section class="block"><h2>Cancellation by ${dimLabel.toLowerCase()}</h2>` +
      `<p class="sub">Month to date, then the cancel % of each of the last 7 days, latest first.</p>${dimSel}` +
      table([dimLabel, "MTD overall orders", "MTD cancelled", "MTD cancel %", ...last7.map(d => cxTShort(d))], grpBody) + `</section>` +
      `<section class="block"><h2>Month to date</h2><p class="sub">${cxTShort(ms)} to ${cxTDate(end)}, against the same days of last month.</p>` +
      table(["Measure", "This month to date", "Last month, same days"], mtdBody) + `</section>` +
      `<section class="block"><h2>Monthly performance</h2><p class="sub">Every month with orders, up to the month of the day picked above.</p>` +
      table(["Month", "Overall orders", "Cancelled orders", "Cancel %", "Change vs previous month"], monthRows) + `</section>`;
  }

  const salesPeriodViewCx = salesPeriodView;
  salesPeriodView = function (kind) {
    return kind === "cancel" ? cxView() : salesPeriodViewCx(kind);
  };
  document.addEventListener("change", e => {
    const t = e.target;
    if (!t || !t.dataset || !t.value) return;
    if (t.dataset.cxFtd !== undefined) { CX.ftd = cxKeyOf(t.value); render(); }
    if (t.dataset.cxMonth !== undefined) { CX.month = t.value; render(); }
    if (t.dataset.cxTdim !== undefined) { CX_T.dim = t.value; render(); }
  });
  window.FB_CANCEL = { CX, CX_T, cxTData, cxTSections, cxKeyOf, cxFtdKey, cxMonthOf, cxView, cxRecords, cxGroups, cxStoresOf, cxParseCsv, cxLoad, cxProducts, cxProductsSection, cxRange, cxMonthStart, cxBuckets, cxReasonStores,
                       setRows(rows) { CX.rows = rows; CX.error = null; },
                       setItems(rows) { CX.items = rows; CX.itemsError = null; } };
})();
