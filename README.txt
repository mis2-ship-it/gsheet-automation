CITY LEVEL: STORE CITY FILE, PRODUCT LEVEL DAY-WISE BY CITY, DAILY SALES BY CITY

CITY SOURCE
  The Region_Help_Sheet tab of POS_Master_Dashboard (the same file as the link you sent), the Branch and City columns
  at the right of the store table. sync_city.py reads them and writes data/store_city.csv (Store Name, City).
  build_groups.py copies that file into every login's folder. Store names not in the file show as "Unmapped".

WHAT CHANGED
  Product Level (site/product-city.js), below the product table:
    Day-wise by city. Pick a category: the cities run down the side, the dates run across the top (oldest to latest),
    with a total row and a total column. Measure: net sales or orders. Days: 7, 14 or 31, to the selected date.
  Sales, Daily (site/city-sales.js), below the day tables:
    Sales by city for the selected day against the same weekday last week: stores selling, net sales, WoW %, orders,
    discount, Dis %, AOV. Follows the page filters.
  Loader (site/am.js): loads city.js, product-city.js and city-sales.js with the other scripts.

NOT IN THIS DELIVERY
  City tables for Rating, KPT and O2D, and Spike days. Those modules (ratings, kpt, spikes) need their row layouts
  checked first. Weekly, Monthly and Month to date sales by city are not added yet either (only Daily).

DEPLOY
  1. Copy sync_city.py and build_groups.py into the repo root.
  2. Replace .github/workflows/update-sales-dashboard.yml (adds the "Store cities" step and passes the file to the builder).
  3. Copy site/city.js, site/product-city.js and site/city-sales.js into the site folder.
  4. Replace site/am.js.

TESTS (from the repo root)
  python3 tests/test_sync_city.py       4 checks: the city block, blanks and conflicts, missing column, empty tab
  node tests/test_city_pages.js         15 checks: city lookup, Daily table figures and filter, product matrix by measure,
                                         date and category (the page's sales filter is loaded from fixtures/page_helpers.js)
