LIVE TAB: THE STORE TYPE AND REGION FILTERS NOW APPLY TO THE ZERO-SALES LIST

WHAT WAS WRONG
  The zero-sales list checked every live store against sales that were already filtered for the chosen store type.
  So with COCO chosen, every FOFO store showed as zero (136 of them), and with FOFO chosen, every COCO store did.

WHAT CHANGED (site/live-insights.js)
  - A store is listed only if it matches the chosen store type and region. Each store's type and region come from its own
    sales rows, in the same index numbers the page's filters use.
  - Brand, source and session stay as sales filters: a store with no sales of the chosen brand is still a zero for that brand.
  - The zero-sales heading says the type, for example "Live COCO stores (sales since Sun, 1 Nov, 2026)".
  - The count and the "where to focus" line use the same filtered list.

FILES
  site/live-insights.js   replace the current insights script
  site/am.js, site/live.js   unchanged; included for the tests

TESTS (run from the repo root)
  node tests/test_live_insights.js   (14)
  node tests/test_live_am.js         (13)
  node tests/test_live_tables.js     (4)
  node tests/test_page_loader.js     (5)
