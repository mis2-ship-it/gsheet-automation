MONTHLY / DAILY REGION TABLES, LIVE KPI CARDS, ONE TOP ROW, LIGHT-MODE LOGO, CHANNEL ROW ON TOP

WHAT CHANGED
  site/insights.js       Region and store performance now follows the channel slicer (All / Offline / Online). Before,
                         the table always showed all sources, so the Monthly table did not change with the slicer.
                         Trailing months (LM, L2M, L4M, L6M) show the period's own sales even when the comparison months
                         have no data; the growth still compares only stores that have both.
                         The Daily region table gets an L3W column (the same weekday three weeks back).
  site/live-insights.js  Live tab: four KPI cards at the top (net sales, orders, average order, discount %), each against
                         last week's same hours.
  site/layout.js         One top row: logo, theme and layout bar, Refresh, live time. The separate Mobile / Desktop buttons
                         are gone, so there is one layout setting and it cannot disagree with the theme bar.
  site/layout.css        Logo is inverted in light mode so it shows on white. The theme bar sits in the top row.
  site/layout-shell.js   The channel row stays at the top of the middle column while it scrolls.

VERIFIED (hand-worked figures)
  test_insights_region.js  7 checks: channel slicer (all, offline, online), L2M totals and per-store, Daily L3W.
  test_live_kpi.js         6 checks: the four KPI cards with the figures from the Live example.
  test_layout_topbar.js    7 checks in a real DOM: one row, one layout control, Mobile/Desktop/Auto, redraw.
  test_live_rca.js         5 checks (unchanged).
  test_layout_shell.js     15 checks (unchanged).

NOT IN THIS BUNDLE, AND WHY
  - Charts (Source pie, Region bar, Session column, Area Manager line, each with data labels): the data behind them
    needs a definition (which period, and the time axis for the line). Also the session field is not in the store rows
    I have. Send the period you want and one store row sample.
  - Daily Brand and Session tables (L3W, LM): these tables are not in insights.js. Also "LM same day" needs a definition:
    same weekday last month, or the same date last month.
  - Month to Date, same month last year: the Month to Date view is in a file that was not uploaded.
  - Overall table KPI cards on Daily, and Weekly charts after Overall: the Overall view is in a file that was not uploaded.
  - Monthly per-store dashes for L2M: the table shows dashes in the store rows in your screenshot. The code path is tested
    and shows figures when the store has September and October rows. If the dashes stay after deploying, those stores
    have no September or October rows in the loaded data; send one store file and I will check.

DEPLOY
  Replace site/insights.js, site/live-insights.js, site/layout.js, site/layout.css and site/layout-shell.js.
