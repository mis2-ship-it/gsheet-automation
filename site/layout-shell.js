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
    ".fb-shell { display: grid; grid-template-columns: 250px minmax(0, 1fr) 300px; height: 100vh; width: 100%; }",
    ".fb-side { background: #0b1322 !important; color: #cbd5e1 !important; height: 100vh; overflow-y: auto; padding: 20px 14px; box-sizing: border-box; }",
    ".fb-brand { padding: 4px 8px 20px; }",
    ".fb-brand b { display: block; color: #ffffff; font-size: 18px; }",
    ".fb-brand span { display: block; color: #64748b; font-size: 12px; margin-top: 4px; }",
    ".fb-nav { display: flex; flex-direction: column; gap: 14px; }",
    ".fb-nav .l1, .fb-nav .l2 { display: flex !important; flex-direction: column !important; gap: 4px !important; background: none !important; box-shadow: none !important; border: 0 !important; padding: 0 !important; margin: 0 !important; }",
    "html.fb-on body .fb-nav button { display: block !important; width: 100% !important; text-align: left !important; background: transparent !important; border: 0 !important; box-shadow: none !important; color: #cbd5e1 !important; padding: 9px 12px !important; border-radius: 8px !important; font-size: 14px !important; font-weight: 500 !important; }",
    "html.fb-on body .fb-nav .l2 button { padding-left: 26px !important; font-size: 13px !important; }",
    "html.fb-on body .fb-nav button[aria-pressed=\"true\"], html.fb-on body .fb-nav button[aria-current=\"page\"] { background: #1e293b !important; color: #ffffff !important; }",
    ".fb-main { height: 100vh; overflow-y: auto; min-width: 0; padding: 18px 22px 40px; box-sizing: border-box; background: var(--bg); }",
    ".fb-main .scroll { display: block; overflow-x: auto; max-width: 100%; }",
    ".fb-main table.tbl { width: auto !important; max-width: 100%; }",
    ".fb-filters { height: 100vh; overflow-y: auto; position: sticky; top: 0; box-sizing: border-box; background: var(--surface); border-left: 1px solid var(--line); padding: 20px 16px; }",
    ".fb-filters-h b { display: block; font-size: 16px; }",
    ".fb-filters-h span { display: block; font-size: 12px; color: var(--ink-2); margin: 2px 0 16px; }",
    ".fb-filters-body { display: flex; flex-direction: column; gap: 12px; }",
    ".fb-filters-body select { width: 100%; }",
    ".fb-filters-body .periodbar { flex-wrap: nowrap; }",
    "html[data-layout=\"mobile\"].fb-on, html[data-layout=\"mobile\"].fb-on body { height: auto; overflow: auto; }",
    "html[data-layout=\"mobile\"].fb-on .app { height: auto; }",
    "html[data-layout=\"mobile\"].fb-on .fb-shell { grid-template-columns: 1fr; height: auto; }",
    "html[data-layout=\"mobile\"].fb-on .fb-side, html[data-layout=\"mobile\"].fb-on .fb-main, html[data-layout=\"mobile\"].fb-on .fb-filters { height: auto; overflow: visible; position: static; }",
    "@media (max-width: 1100px) { html.fb-on, html.fb-on body { height: auto; overflow: auto; } html.fb-on .app { height: auto; } .fb-shell { grid-template-columns: 1fr; height: auto; } .fb-side, .fb-main, .fb-filters { height: auto; overflow: visible; position: static; } }"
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
    // The tab bars go to the left column.
    for (const bar of Array.from(main.querySelectorAll(".l1, .l2"))) {
      if (bar.parentElement !== nav) nav.appendChild(bar);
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
