/* Dashboard layout: the sections and tabs in a left column, the filters in a right column that stays in place, and the
   visualizations in the middle, which is the only part that scrolls. The other scripts draw the page as they did. After each
   draw this script moves the tab bars (.l1, .l2) into the left column, and the controls that sit outside every section (the
   selects, the store type and channel switches, the date bar) into the right column. Controls inside a section stay where
   they are. Tables take the width of their content and scroll sideways inside their own box. On a narrow screen, or in the
   Mobile layout, the three parts stack. Running it again changes nothing that is already in place. */
(function () {
  if (window.FB_SHELL) return;
  const SECTION = ".block";
  const CSS = [
    "html.fb-on, html.fb-on body { height: 100%; overflow: hidden; }",
    "html.fb-on:not([data-layout=\"mobile\"]) .app { max-width: none !important; width: 100% !important; margin: 0 !important; padding: 0 !important; height: 100vh; }",
    "html.fb-on[data-layout=\"mobile\"] .app { max-width: 390px !important; margin: 0 auto !important; padding: 0 !important; height: auto; }",
    ".fb-shell { display: grid; grid-template-columns: 252px minmax(0, 1fr) 300px; height: 100vh; width: 100%; }",
    "html.fb-on .fb-side { background: #0B1322 !important; color: #CBD5E1 !important; height: 100vh; overflow-y: auto; padding: 22px 14px; box-sizing: border-box; }",
    "html.fb-on .fb-brand { padding: 4px 10px 20px; }",
    "html.fb-on .fb-brand b { display: block; color: #FFFFFF; font-size: 18px; letter-spacing: 0.2px; }",
    "html.fb-on .fb-brand span { display: block; color: #64748B; font-size: 12px; margin-top: 4px; }",
    "html.fb-on .fb-side-h { font-size: 10.5px; letter-spacing: 0.12em; text-transform: uppercase; color: #64748B; padding: 16px 12px 6px; }",
    ".fb-nav { display: flex; flex-direction: column; gap: 4px; }",
    "html.fb-on .fb-side .l1, html.fb-on .fb-side .l2 { display: flex !important; flex-direction: column !important; gap: 2px !important; background: none !important; box-shadow: none !important; border: 0 !important; padding: 0 !important; margin: 0 !important; }",
    "html.fb-on .fb-side .l1 button, html.fb-on .fb-side .l2 button { display: block !important; width: 100% !important; text-align: left !important; background: transparent !important; border: 0 !important; box-shadow: none !important; color: #CBD5E1 !important; padding: 9px 12px !important; border-radius: 8px !important; font-size: 14px !important; font-weight: 500 !important; }",
    "html.fb-on .fb-side .l1 button::after, html.fb-on .fb-side .l2 button::after { display: none !important; }",
    "html.fb-on .fb-side .l2 button { padding-left: 26px !important; font-size: 13px !important; color: #94A3B8 !important; }",
    "html.fb-on .fb-side .l1 button:hover, html.fb-on .fb-side .l2 button:hover { background: #111B2E !important; color: #FFFFFF !important; }",
    "html.fb-on .fb-side .l1 button[aria-pressed='true'], html.fb-on .fb-side .l1 button[aria-current='page'], html.fb-on .fb-side .l2 button[aria-pressed='true'], html.fb-on .fb-side .l2 button[aria-current='page'] { background: #1E293B !important; color: #FFFFFF !important; box-shadow: inset 3px 0 0 #3B82F6 !important; font-weight: 600 !important; }",
    ".fb-main { height: 100vh; overflow-y: auto; min-width: 0; padding: 20px 26px 48px; box-sizing: border-box; background: var(--bg); color: var(--ink); }",
    ".fb-main .scroll { display: block; overflow-x: auto; max-width: 100%; }",
    ".fb-main table.tbl { width: auto !important; max-width: 100%; }",
    ".fb-filters { height: 100vh; overflow-y: auto; position: sticky; top: 0; box-sizing: border-box; background: var(--panel); color: var(--ink); border-left: 1px solid var(--line); padding: 22px 18px; }",
    "html.fb-on .fb-filters-h b { display: block; font-size: 16px; color: var(--ink); }",
    "html.fb-on .fb-filters-h span { display: block; font-size: 12px; color: var(--ink-2); margin: 3px 0 18px; }",
    "html.fb-on .fb-filters-body { display: flex; flex-direction: column; gap: 14px; }",
    "html.fb-on .fb-filters-body label { font-size: 12px; color: var(--ink-2); display: flex; flex-direction: column; gap: 6px; }",
    "html.fb-on .fb-filters-body select, html.fb-on .fb-filters-body input { width: 100%; box-sizing: border-box; background: var(--bg); color: var(--ink); border: 1px solid var(--line); border-radius: 9px; padding: 8px 10px; font-size: 13px; }",
    "html.fb-on .fb-filters-body .seg3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 3px; padding: 3px; border-radius: 10px; background: var(--bg); border: 1px solid var(--line); }",
    "html.fb-on .fb-filters-body .seg3 button { border: 0; background: transparent; color: var(--ink-2); border-radius: 8px; padding: 7px 0; font-size: 13px; box-shadow: none; }",
    "html.fb-on .fb-filters-body .seg3 button[aria-pressed='true'] { background: var(--brand); color: #FFFFFF; font-weight: 600; }",
    "html.fb-on .fb-filters-body .periodbar { flex-wrap: nowrap; }",
    "html.fb-on .fb-main .chan-bar { position: sticky; top: 0; z-index: 6; background: var(--bg); padding: 8px 0 6px; }",
    "html.fb-on .fb-filters-body #fields { display: flex !important; flex-direction: column !important; gap: 14px !important; grid-template-columns: none !important; }",
    "html.fb-on .fb-filters-body #fields > * { width: 100% !important; min-width: 0 !important; grid-column: auto !important; }",
    "html.fb-on .fb-filters-body #fields select { width: 100% !important; min-width: 0 !important; font-size: 13px !important; padding: 8px 10px !important; }",
    "html[data-layout=\"mobile\"].fb-on, html[data-layout=\"mobile\"].fb-on body { height: auto; overflow: auto; }",
    "html[data-layout=\"mobile\"].fb-on .app { height: auto; }",
    "html[data-layout=\"mobile\"].fb-on .fb-shell { grid-template-columns: 1fr; height: auto; }",
    "html[data-layout=\"mobile\"].fb-on .fb-shell { display: flex; flex-direction: column; }",
    "html[data-layout=\"mobile\"].fb-on .fb-side { order: 1; } html[data-layout=\"mobile\"].fb-on .fb-filters { order: 2; } html[data-layout=\"mobile\"].fb-on .fb-main { order: 3; }",
    "html[data-layout=\"mobile\"].fb-on .fb-side, html[data-layout=\"mobile\"].fb-on .fb-main, html[data-layout=\"mobile\"].fb-on .fb-filters { height: auto; overflow: visible; position: static; }",
    "@media (max-width: 1100px) { html.fb-on, html.fb-on body { height: auto; overflow: auto; } html.fb-on .app { height: auto; } .fb-shell { display: flex; flex-direction: column; height: auto; } .fb-side { order: 1; } .fb-filters { order: 2; } .fb-main { order: 3; } .fb-side, .fb-main, .fb-filters { height: auto; overflow: visible; position: static; } }"
  ].join("\n");

  function addCss() {
    if (document.getElementById("fb-shell-css")) return;
    const st = document.createElement("style");
    st.id = "fb-shell-css";
    st.textContent = CSS;
    document.head.appendChild(st);
  }

  // The highest element that holds this control and no section, so a row of filters moves as one piece.
  function topOf(el, main) {
    let top = el;
    while (top.parentElement && top.parentElement !== main && !top.parentElement.querySelector(SECTION)) top = top.parentElement;
    return top;
  }

  function arrange() {
    const app = document.querySelector(".app");
    if (!app) return;
    addCss();
    document.documentElement.classList.add("fb-on");
    let shell = app.querySelector(":scope > .fb-shell");
    if (!shell) {
      shell = document.createElement("div");
      shell.className = "fb-shell";
      shell.innerHTML = '<aside class="fb-side"><div class="fb-brand"><b>Sales Dashboard</b><span>All stats in one place</span></div><nav class="fb-nav"></nav></aside>' +
        '<main class="fb-main"></main>' +
        '<aside class="fb-filters"><div class="fb-filters-h"><b>Filters</b><span>Apply to the visualizations</span></div><div class="fb-filters-body"></div></aside>';
      app.insertBefore(shell, app.firstChild);
    }
    const nav = shell.querySelector(".fb-nav"), main = shell.querySelector(".fb-main"), fbody = shell.querySelector(".fb-filters-body");
    // The page's own content goes to the middle column (the shell itself stays where it is).
    for (const child of Array.from(app.children)) {
      if (child !== shell && child.parentElement !== main) main.appendChild(child);
    }
    // The tab bars go to the left column, under a heading.
    const heading = (key, text) => {
      if (nav.querySelector(`.fb-side-h[data-h='${key}']`)) return;
      const h = document.createElement("div");
      h.className = "fb-side-h";
      h.setAttribute("data-h", key);
      h.textContent = text;
      nav.appendChild(h);
    };
    for (const bar of Array.from(main.querySelectorAll(".l1, .l2"))) {
      if (bar.parentElement === nav) continue;
      heading(bar.classList.contains("l1") ? "sections" : "tabs", bar.classList.contains("l1") ? "Sections" : "Tabs");
      nav.appendChild(bar);
    }
    // The controls outside every section go to the right column (the theme and layout switch stays at the top).
    const found = Array.from(main.querySelectorAll("select, .seg3, .kindseg, .periodbar, .chips"))
      .filter(el => !el.closest(SECTION) && !el.closest(".fb-prefs"));
    const tops = [];
    for (const el of found) {
      const t = topOf(el, main);
      if (!tops.includes(t)) tops.push(t);
    }
    for (const t of tops) {
      if (t.parentElement !== fbody) fbody.appendChild(t);
    }
    shell.querySelector(".fb-filters").style.display = fbody.children.length ? "" : "none";
  }

  let pending = false;
  function schedule() {
    if (pending) return;
    pending = true;
    const frame = window.requestAnimationFrame || (f => setTimeout(f, 0));
    frame(() => { pending = false; arrange(); });
  }

  // After each draw of the page. If the draw function cannot be wrapped, the page is watched instead.
  function hook() {
    try {
      if (typeof render !== "function" || render.__fbShell) return false;
      const orig = render;
      const wrapped = function () {
        const out = orig.apply(this, arguments);
        schedule();
        return out;
      };
      wrapped.__fbShell = true;
      render = wrapped;
      return true;
    } catch (e) {
      return false;
    }
  }
  if (!hook()) {
    const mo = new MutationObserver(() => schedule());
    mo.observe(document.body, { childList: true, subtree: true });
  }
  window.FB_SHELL = { arrange, schedule };
  schedule();
})();
