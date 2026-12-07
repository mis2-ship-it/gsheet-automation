CANCELLATION REASONS, KPT DAY AND MONTHLY, OVERALL RATING, SSSG MONTHS, PRODUCTS AND COMMENTS

WHAT CHANGED
  SSSG% (sssg-monthly.js)
    - The current month is always the later one. Choosing Jan 2025 then Nov 2026 shows "Nov 2026 against Jan 2025", with a note
      that the months were swapped. Nov 26 against Jan 25 gives the same stores and the SSSG% for that pair.
    - The 12-month table follows the From and To months you choose (any range from Jan 2025 to Nov 2026).
    - The selectors are labelled "Current month" and "Compare with (base month)".

  Products on cancellation (cancel.js)
    - The RDC and Other columns are replaced by one column per cancellation reason (Out of stock, Restaurant closed,
      Auto-disabled, Device or power, Other reasons). Each order is counted once, under its reason, from the orders file
      joined on the invoice number. An order missing from the orders file takes the Listed flag as its reason.

  Products and comments (build_site.py)
    - The build now writes valid JSON: NaN and infinity become null. The browser cannot read NaN, which is the most likely
      reason the Products and comments section reports that the data could not be loaded. Rebuild the data to create the files
      again. If the section still fails after a rebuild, send the browser's console message for products.json.gz.

  KPT and O2D (kpt.js)
    - Day tab: a daily performance section for each day of the month to date (orders, the chosen metric, the change against
      the day before) with a chart. The brand, region, source and session tables are kept.
    - Monthly tab (new): monthly performance for every month in the file, with a chart and the change against the month before.
    - A metric filter (KPT P80, O2D P80, KPT over 12, O2D over 30, Orders) on both views. The page's filters apply to both.

  Overall rating (overall-rating.js, new)
    - A top tab "Overall rating": Swiggy, Zomato and both together over the whole period, a monthly table and an average-rating
      chart. The button is added by the script, as the KPT button is; index.html is not changed.
    - Each rating tab (Swiggy, Zomato, Google) has a monthly performance table and chart: rated orders, average rating, BT,
      Awesome, and the change against the month before.

DEPLOY
  1. Copy site/ into the site folder: sssg-monthly.js, cancel.js, kpt.js, overall-rating.js, am.js.
     am.js now loads overall-rating.js after the rating feedback script. Nothing else in index.html changes.
  2. Copy build_site.py into the repo root and run the nightly data build, so the Products and comments files are written again.

CHECK THESE FILES AGAINST YOUR SITE
  sssg-monthly.js, cancel.js and kpt.js were built against the copies in the project files. If your site has edited versions,
  send them and the changes can be merged.

TESTS (run from this folder; the cancellation tests need site/index.html copied in, as in the project files)
  node tests/test_sssg_monthly.js (31)     node tests/test_kpt_views.js (16)      node tests/test_overall_rating.js (13)
  node tests/test_cancel_reasons.js (10)   node tests/test_cancel_products.js (10)  node tests/test_cancel_tab.js (39)
  python3 tests/test_json_safe.py (3)
