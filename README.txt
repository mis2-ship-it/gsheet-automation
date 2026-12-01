LIVE TAB: INSIGHTS ON TOP, ZERO-SALES STORES, STORES DOING LESS, SOURCES AND SESSIONS DOING LESS

WHAT SHOWS ON TOP OF THE LIVE TAB (complete hours only, against the same hours last week)
  How the day went
    - Net sales, growth against last week, orders, and Dis % against last week, in one line.
    - Where to focus: the day's gap so far, stores with no sales, the biggest store drop, and the weakest brand,
      region, source and session.
    - Doing well and badly: the two best and two worst brands, regions, sources and sessions by growth.
  Zero sales stores
    - Every store with no net sales in these hours, with its area manager and last week's net in the same hours.
  Stores doing less
    - Stores with sales in both periods that are below last week, worst first (top 8), with the gap in rupees.
  Sources and sessions
    - Every source and session, worst growth first, with today, last week, growth and the gap.

  The existing tables (hourly, dimensions, area managers) come after these blocks, as before.
  The blocks follow the page's filters. When a store is chosen, the insights are hidden (the store view has its own).

FILES
  site/live-insights.js   new: the insights; loads after live.js and am.js
  site/am.js              updated: its loader now also loads live-insights.js with the other tab scripts
  site/live.js            unchanged; included for the tests

TESTS (run from the repo root)
  node tests/test_live_insights.js   (9)
  node tests/test_live_am.js         (13)
  node tests/test_live_tables.js     (4)
  node tests/test_page_loader.js     (5)
