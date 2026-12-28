/* Hourly Breakdown: click an hour to see the stores that sold in that hour, with their sales, and the stores with zero
   sales in that hour (stores that sold earlier that day, under the page's filters). Loaded after daily-table.js. */
(function () {
  if (window.FB_HOUR_STORES) return;
  const esc = s => String(s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  const clock = c => { const x = c % 24; return `${x % 12 === 0 ? 12 : x % 12} ${x < 12 ? "AM" : "PM"}`; };
  // The page's filters, as the hourly table applies them.
  const pass = r => (S.type === "all" || r[3] === +S.type) && (S.brand === "all" || r[2] === +S.brand) &&
    (S.region === "all" || r[4] === +S.region) && (S.source === "all" || r[5] === +S.source) &&
    (S.session === "all" || r[6] === +S.session) && (S.store === "all" || r[1] === +S.store);
  const nameOf = i => { const st = (M.stores || []).find(s => s.i === i); return st ? st.name : "Store " + i; };
  // Hourly rows: [day, store, brand, type, region, source, session, hour, net, gross, disc, orders]; money in paise.
  // h is the hour index of the hourly table: 0 = 9 AM.
  function hourStores(day, h) {
    const rows = typeof HOURLY !== "undefined" && HOURLY ? HOURLY : [];
    const sold = new Map(), open = new Set();
    for (const r of rows) {
      if (r[0] !== day || !pass(r)) continue;
      open.add(r[1]);
      if (r[7] === h && r[8] > 0) sold.set(r[1], (sold.get(r[1]) || 0) + r[8]);
    }
    const selling = [...sold].map(([i, v]) => ({ name: nameOf(i), net: v / 100 })).sort((a, b) => b.net - a.net);
    const zero = [...open].filter(i => !sold.has(i)).map(nameOf).sort();
    return { selling, zero };
  }
  function detailRow(day, h) {
    const { selling, zero } = hourStores(day, h);
    const head = `<p><b>${selling.length} store${selling.length === 1 ? "" : "s"} sold in the ${clock(9 + h)} hour</b></p>`;
    const table = selling.length
      ? `<div class="scroll"><table class="tbl"><thead><tr><th>Store</th><th>Sales</th></tr></thead><tbody>` +
        selling.map(x => `<tr><td>${esc(x.name)}</td><td>${inr(x.net)}</td></tr>`).join("") + `</tbody></table></div>`
      : `<p class="muted">No store sold in this hour.</p>`;
    const zeroLine = `<p><b>Zero sales in this hour (${zero.length}):</b> ${zero.length ? zero.map(n => esc(n)).join(", ") : "none"}</p>`;
    return `<tr class="hr-detail"><td colspan="12">${head}${table}${zeroLine}</td></tr>`;
  }
  // Click an hour row: open its stores below it; click again to close.
  document.addEventListener("click", e => {
    const tr = e.target && e.target.closest ? e.target.closest("tr.hr-row") : null;
    if (!tr) return;
    const next = tr.nextElementSibling;
    if (next && next.classList.contains("hr-detail")) { next.remove(); tr.classList.remove("hr-open"); return; }
    tr.insertAdjacentHTML("afterend", detailRow(PERIOD.key, +tr.getAttribute("data-hour")));
    tr.classList.add("hr-open");
  });
  if (typeof document !== "undefined" && document.head && !document.getElementById("hr-style")) {
    const st = document.createElement("style");
    st.id = "hr-style";
    st.textContent = "tr.hr-row{cursor:pointer}tr.hr-open td{font-weight:600}tr.hr-detail td{background:var(--surface)}";
    document.head.appendChild(st);
  }
  window.FB_HOUR_STORES = { hourStores, detailRow };
})();
