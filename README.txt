LIVE: STORES DOING LESS NOW SHOWS WHICH CHANNEL FELL, AND THE FILTERS ARE ONE PER ROW

WHAT CHANGED
  site/live-insights.js  "Stores doing less" has a last column, "Where it dropped (RCA)". For each store it names each channel
                         (Swiggy, Zomato, Ownly, Others, In store) that fell against last week's same hours, worst first.
                         A channel with sales last week and none today says "no sales (last week ...)". A source filter does
                         not hide the other channels. The store type, brand, region and session filters still apply.
  site/layout-shell.js   The right-hand filters sit one per row, full width, so the selected value can be read.
                         Before: five selects in a row, 46 px wide, values hidden. After: 263 px each, one per row.
  site/layout.css        Unchanged (included so the preview works from this folder).

DEPLOY
  Replace site/live-insights.js and site/layout-shell.js. Keep live.js and the other page files as they are.

TESTS (from this folder, after npm install)
  node tests/test_live_rca.js           5 checks, hand-worked figures
  node tests/test_layout_shell.js       15 checks in a real DOM
  preview/filters-check.html            open in a browser: one filter per row, each readable
