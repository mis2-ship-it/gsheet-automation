SSSG% AND MONTHLY PRESENTATION FIXES, POWERPOINT AND EXCEL DOWNLOADS, FOOD COST FROM THE DRIVE FOLDER

WHAT WAS WRONG AND IS FIXED
  Store type showed only All: the page's list of store types is in the manifest as "types". It is read from there now.
  Filters were in one long row: they are on two rows now (months, then the filters).
  Source showed only offline and online: each source is listed now (In Store, Swiggy, Zomato, Ownly and the rest).
  Download buttons did not appear: they appear when the page's sections appear, not only after a redraw. PowerPoint is added.

SSSG% TAB
  - After Source: Session-wise performance.
  - The chart has a Growth metric filter: Net sales, Orders, Dis %, Offline sales, Online sales.
  - After the chart: Store-wise performance (every store, its region, AM, both months, SSSG% and the status).

MONTHLY PRESENTATION
  - Source includes Swiggy, Zomato, Ownly and the other sources.
  - Rating: Swiggy and Zomato combined: rated orders, average rating, BT (1 and 2 stars) %, Awesome (5 stars) %, for the
    current month, the previous month and the same month last year. It uses the rating data the page already has (RAT).
  - Food cost: actual, ideal, shrinkage and variance as a share of net sales, for the last four months, with the stores above
    the base (35%). It reads data/food_cost_monthly.json.gz (see below).

DOWNLOADS (every Sales tab section)
  Excel (one sheet per section), PowerPoint (a slide per table, with the heading as the title), Print / PDF.
  Each section has its own Excel and PPT buttons. The PowerPoint library is loaded from cdnjs in the browser when first used.

FOOD COST DATA (the Drive folder)
  sync_food_cost.py       downloads the monthly files (Nov 26.xlsx, June 26.xlsx, ...) from the Drive folder into food_cost/.
                          It uses the service account (GOOGLE_CREDENTIALS), like the other syncs. NOT TESTED against your
                          Drive: it needs the folder shared with the service account (Viewer), and the first run confirms it.
  build_food_cost_monthly.py   reads food_cost/*.xlsx, adds each month's net sales from the history, and writes
                          data/food_cost_monthly.json.gz.
  Suggested workflow steps (after the sales history is built):
    python sync_food_cost.py --out food_cost
    python build_food_cost_monthly.py --folder food_cost --history historical_data/historical_sales.csv.gz --out data/food_cost_monthly.json.gz
  NOT DONE HERE: build_groups.py must copy data/food_cost_monthly.json.gz into each login's data folder, the same way it
  copies metrics.json.gz. For a store-limited login it should be cut to that login's stores. Until then the section says
  the food cost is not loaded yet.

FILES
  site/sssg-monthly.js      the SSSG% and Monthly Presentation tabs
  site/sales-export.js      the Excel and PowerPoint downloads
  sync_food_cost.py, build_food_cost_monthly.py, food_cost.py   the food cost scripts (repo root)
  (site/am.js already loads both browser modules)

TESTS (run from the repo root)
  node tests/test_sssg_monthly.js       (29 checks, synthetic stores)
  node tests/test_sales_export.js       (26 checks; needs jsdom: npm install jsdom; the deck check needs pptxgenjs)
  python3 tests/test_food_cost_monthly.py   (5 checks; uses tests/fixtures/Oct_26.xlsx)
