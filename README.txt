ADVANCED DASHBOARD LAYOUT: ONE CONSISTENT LIGHT AND DARK THEME

WHAT WAS WRONG
  layout.css set a fixed dark colour palette with ":root:root:root". That overrode the light/dark choice made in the page
  (trend.js). In light mode the page kept a dark background while the text used the light-theme colours, so text was faded,
  and the sidebar's active tab picked up light-theme colours.

WHAT CHANGED
  site/layout.css     Colour tokens now follow the theme chosen on the page. Light is the default. Dark uses the navy
                      palette, and the accent is darker so white text on it stays readable.
  site/layout-shell.js  The sidebar and filter panel use the same tokens. The sidebar stays dark in both themes, its active
                      tab is always clearly marked, and it has "Sections" and "Tabs" headings. The filter panel heading and
                      text follow the theme.
  site/am.js          Loads layout-shell.js again, so the combined layout (top bar from layout.js, sidebar, middle, filters
                      on the right) is what the page shows.

CHECKED IN A HEADLESS BROWSER (sample figures, real layout.css, layout.js, trend.js and layout-shell.js)
  Light mode: every checked text element is at least 7.2 : 1 (WCAG AA needs 4.5 : 1).
  Dark mode:  every checked text element is at least 6.1 : 1 (the active filter button is 6.7 : 1).
  Screenshots: preview/layout-light.png and preview/layout-dark.png. Open site/layout-check.html to see the page.

DEPLOY
  Replace in the site folder: layout.css, layout-shell.js and am.js. layout.js and trend.js are unchanged.

TESTS (from this folder, after npm install)
  NODE_PATH=... node tests/test_layout_shell.js     15 checks in a real DOM

LIMIT
  The figures in the preview are samples. The check used the page's own stylesheet and scripts, not the live data.
