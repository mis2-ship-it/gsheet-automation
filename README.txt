LIVE TAB: ZERO-SALES STORES ARE LIVE STORES ONLY

WHAT CHANGED (site/live-insights.js)
  The zero-sales list now counts only live stores. A live store is one with sales since the 1st of last month,
  taken from the page's own store history (STORE_ROWS). Closed stores that have had no sales since then (for example,
  stores that closed in October) are left out of the zero-sales list, the focus line, and its count.
  The date comes from the page's date label (fmtLong), so the window stays right across month ends.
  A store that opened this month and has sales counts as live.

  Notes
    - The zero-sales list needs the store history. While it is loading, the table says so instead of listing stores.
    - If the history is only partly loaded, the table says how many stores are loaded; the rest are left out until they load.
    - Everything else on the Live tab is unchanged: headline, good and bad places, stores doing less, sources and sessions.

FILES
  site/live-insights.js   replace the current insights script
  site/am.js, site/live.js   unchanged; included for the tests

TESTS (run from the repo root)
  node tests/test_live_insights.js   (11)
  node tests/test_live_am.js         (13)
  node tests/test_live_tables.js     (4)
  node tests/test_page_loader.js     (5)
