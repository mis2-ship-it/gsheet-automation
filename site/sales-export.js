/* Download and print for the Sales tab. Each section of the Sales tab (a section.block with its headings, notes and tables)
   can be downloaded: all the sections as one workbook (a sheet for each section), or one section as its own workbook.
   The figures are read from the page as it is shown, so the file matches the screen: the filters, the month and the store
   choices in use. Print / PDF prints the page.
   The workbook is in the Excel 2003 XML format. Excel opens it directly; it may ask to confirm the file format: choose Yes. */
(function () {
  if (typeof document === "undefined") return;
  const SX_STYLE = ".sx-bar{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:6px 0 12px}" +
    ".sx-bar button,.sx-one{padding:6px 12px;border-radius:999px;border:1px solid var(--line);background:var(--bg);color:var(--ink);font-size:13px;cursor:pointer}" +
    ".sx-one{float:right;margin-left:8px}" +
    "@media print{.sx-no-print{display:none!important}}";
  const esc = s => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

  // The number in a cell: ₹4,10,000 -> 410000; +7.9% -> 7.9; −12.8% -> -12.8. Text such as "Nov-26", "₹4.10 L" or "—" stays text.
  function sxNumber(text) {
    const t = String(text).replace(/\u00a0/g, " ").trim();
    if (!t || t === "—" || t === "-") return null;
    const s = t.replace(/[₹,\s]/g, "").replace(/−/g, "-").replace(/%$/, "").replace(/^\+/, "");
    return /^-?\d+(\.\d+)?$/.test(s) ? Number(s) : null;
  }
  // The text of a cell or a heading. Block content (a table inside a cell, a line break) is separated by a space.
  const SX_BLOCK = { TABLE: 1, TR: 1, TD: 1, TH: 1, DIV: 1, P: 1, BR: 1, LI: 1, TBODY: 1, THEAD: 1 };
  function sxText(el) {
    let out = "";
    for (const n of el.childNodes) {
      if (n.nodeType === 3) out += n.textContent;
      else if (n.nodeType === 1) {
        const inner = sxText(n);
        out += SX_BLOCK[n.tagName] ? " " + inner + " " : inner;
      }
    }
    return out.replace(/\s+/g, " ").trim();
  }
  // A sheet name: no : \ / ? * [ ], at most 31 characters.
  const sxName = t => String(t).replace(/[\[\]:*?\/\\]/g, " ").replace(/\s+/g, " ").trim().slice(0, 31);

  // The rows of one section, in the order they appear: headings, notes, then each top-level table.
  function sxRows(sec) {
    const rows = [];
    let title = null;
    for (const el of sec.querySelectorAll("h2, h3, p, table")) {
      if (el.parentElement && el.parentElement.closest && el.parentElement.closest("table")) continue;
      if (el.tagName === "TABLE") {
        if (el.parentElement && el.parentElement.closest && el.parentElement.closest("table")) continue;
        rows.push({ blank: true });
        for (const tr of el.querySelectorAll("thead tr")) rows.push({ cells: [...tr.children].map(c => ({ text: sxText(c), header: true })) });
        for (const tr of el.querySelectorAll("tbody tr")) rows.push({ cells: [...tr.children].map(c => ({ text: sxText(c) })) });
      } else {
        const t = sxText(el);
        if (!t) continue;
        if (el.tagName === "H2" || el.tagName === "H3") {
          if (title === null) title = t;
          rows.push({ cells: [{ text: t, bold: true }] });
        } else {
          rows.push({ cells: [{ text: t }] });
        }
      }
    }
    return { title, rows };
  }

  // The sheets for the sections on the page (sections inside the store window are left out).
  function sxSheets(root) {
    const used = new Set(), out = [];
    const secs = [...root.querySelectorAll("section.block")].filter(s => !(s.closest && s.closest("#ins-overlay")));
    secs.forEach((sec, idx) => {
      const { title, rows } = sxRows(sec);
      let name = sxName(title || ("Section " + (idx + 1))) || ("Section " + (idx + 1));
      const base = name;
      let k = 2;
      while (used.has(name)) name = sxName(base).slice(0, 27) + " (" + k++ + ")";
      used.add(name);
      out.push({ name, rows, idx });
    });
    return out;
  }

  // The Excel 2003 XML workbook: one worksheet for each sheet; numbers are numbers, the rest is text.
  function sxXml(sheets) {
    const ws = sheets.map(sh => {
      const rows = sh.rows.map(r => {
        if (r.blank) return "<Row/>";
        const cells = r.cells.map(c => {
          const n = sxNumber(c.text);
          const style = c.header ? ' ss:StyleID="h"' : c.bold ? ' ss:StyleID="b"' : "";
          return n !== null
            ? `<Cell${style}><Data ss:Type="Number">${n}</Data></Cell>`
            : `<Cell${style}><Data ss:Type="String">${esc(c.text)}</Data></Cell>`;
        }).join("");
        return `<Row>${cells}</Row>`;
      }).join("");
      return `<Worksheet ss:Name="${esc(sh.name)}"><Table>${rows}</Table></Worksheet>`;
    }).join("");
    return `<?xml version="1.0" encoding="UTF-8"?>\n<?mso-application progid="Excel.Sheet"?>\n` +
      `<Workbook xmlns="urn:schemas-microsoft-com:office:spreadsheet" xmlns:ss="urn:schemas-microsoft-com:office:spreadsheet">` +
      `<Styles><Style ss:ID="b"><Font ss:Bold="1"/></Style>` +
      `<Style ss:ID="h"><Font ss:Bold="1"/><Interior ss:Color="#DCE6F1" ss:Pattern="Solid"/></Style></Styles>${ws}</Workbook>`;
  }

  const sxDay = () => new Date().toISOString().slice(0, 10);
  function sxDownload(fileName, xml) {
    const blob = new Blob([xml], { type: "application/vnd.ms-excel" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = fileName;
    document.body.appendChild(a);
    a.click();
    setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 1000);
  }
  function sxExportAll() {
    const sheets = sxSheets(document);
    if (!sheets.length) return null;
    sxDownload(`sales-all-sections-${sxDay()}.xls`, sxXml(sheets));
    return sheets.length;
  }
  function sxExportOne(idx) {
    const sec = document.querySelector(`section.block[data-sx-idx="${idx}"]`);
    if (!sec) return null;
    const sheets = sxSheets(document).filter(s => s.idx === idx);
    if (!sheets.length) return null;
    sxDownload(`${sheets[0].name}-${sxDay()}.xls`, sxXml(sheets));
    return sheets[0].name;
  }
  function sxPrint() {
    document.body.classList.add("sx-printing");
    if (typeof window.print === "function") window.print();
    setTimeout(() => document.body.classList.remove("sx-printing"), 300);
  }

  // The buttons: one Excel button on each section, and the toolbar above the first section.
  function sxDecorate() {
    if (!document.getElementById("sx-style")) {
      const st = document.createElement("style");
      st.id = "sx-style";
      st.textContent = SX_STYLE;
      document.head.appendChild(st);
    }
    const secs = [...document.querySelectorAll("section.block")].filter(s => !(s.closest && s.closest("#ins-overlay")));
    secs.forEach((s, i) => {
      s.setAttribute("data-sx-idx", String(i));
      const first = s.firstElementChild;
      if (!(first && first.classList && first.classList.contains("sx-one"))) {
        const b = document.createElement("button");
        b.type = "button";
        b.className = "sx-one sx-no-print";
        b.setAttribute("data-sx-one", String(i));
        b.textContent = "Excel";
        s.insertBefore(b, s.firstChild);
      }
    });
    const old = document.getElementById("sx-bar");
    if (old) old.remove();
    const first = secs[0];
    if (first && first.parentElement) {
      const bar = document.createElement("div");
      bar.id = "sx-bar";
      bar.className = "sx-bar sx-no-print";
      bar.innerHTML = '<span class="muted">Download the sections on this page</span>' +
        '<button type="button" data-sx="all">Excel: all sections</button>' +
        '<button type="button" data-sx="print">Print / PDF</button>';
      first.parentElement.insertBefore(bar, first);
    }
  }

  // Refresh the buttons after each redraw of the page.
  if (typeof render === "function") {
    const renderBase = render;
    render = function () {
      const out = renderBase.apply(this, arguments);
      sxDecorate();
      return out;
    };
  }
  document.addEventListener("click", e => {
    const t = e.target;
    const bar = t && t.closest ? t.closest("[data-sx]") : null;
    if (bar) {
      const act = bar.getAttribute("data-sx");
      if (act === "all") sxExportAll();
      if (act === "print") sxPrint();
      return;
    }
    const one = t && t.closest ? t.closest("[data-sx-one]") : null;
    if (one) sxExportOne(+one.getAttribute("data-sx-one"));
  });
  if (typeof window !== "undefined") window.FB_SX = { sxNumber, sxXml, sxSheets, sxDecorate, sxExportAll, sxExportOne };
  sxDecorate();
})();
