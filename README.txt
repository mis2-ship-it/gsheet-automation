MONTHLY PRESENTATION, RATING FEEDBACK, FOOD COST TAB, POWERPOINT FIX, 12-MONTH SSSG AND YOY

WHAT CHANGED
  PowerPoint "library could not be reached": the PowerPoint library is now served from the site (site/vendor/pptxgen.bundle.js).
  The CDN is used only if that copy cannot load.

  SSSG% tab and Monthly Presentation: "SSSG% and YoY%: last 12 months" (each month: net sales, orders, YoY %, SSSG %).
  SSSG% = the stores with sales in the month and in the same month last year, against last year. YoY % = the whole month.

  Rating (Monthly Presentation, under the rating table), for the current month, company-level:
    Top category                     the category with the most rated orders, with its average and positive share.
    Top positive feedback by product the products with at least 5 rated orders, by positive share, with what customers said.
    Bottom negative feedback by complaint the complaint types (Comments Group), by orders, with what customers said.
  I read "Bottom negative customer feedback by customer" as the complaint type. Tell me if you meant the customer or the store.

  Food Cost: a separate tab in the Sales tab, after Monthly Presentation.
    Period: LM (latest month), L2M, L3M, L4M, L6M. Filters: region, AM, store name.
    Each table has its own metric: Ideal Food Cost, Actual Food Cost, Shrinkage Cost, Variance Cost.
    Region level; AM level (click an AM to see its stores: the AM + store level).
    Stores that broke the 35% base, largest cost above base first.
  Monthly Presentation: a food cost summary for the latest month, in the overall performance (PPT too).

  Why "Failed to fetch" showed: the food cost file was not in the site yet. It is created by the food cost workflow
  (below) and copied into the site with the other data.

FOOD COST FILES IN food_cost/
  The builder reads "Nov 26.xlsx" (the Drive name) and "2026-11.xlsx" (the name the sync saves). If it says
  "No monthly food cost files", run sync_food_cost.py first (or copy the monthly files into food_cost/); the message lists
  what the folder holds. The sync needs GOOGLE_CREDENTIALS (or service_account.json) and the Drive folder shared with the
  service account. The folder is owned by Siraj Basha, so someone with share rights on it must add the service account.

FOOD COST PIPELINE (once a day)
  workflows/food-cost.yml (new, 05:45 IST, or on demand):
    sync_food_cost.py       downloads the monthly files from the Drive folder (named like "Nov 26.xlsx") into food_cost/
    build_food_cost_monthly.py  adds each month's sales from the history, writes data/food_cost_monthly.json.gz
    commits that file and starts the dashboard build.
  build_groups.py: copies the food cost into each login's data, cut to its stores (store logins see only their stores).
  workflows/update-sales-dashboard.yml: builds the rating feedback from data/ratings.csv (build_ratings_items.py), passes the
  food cost and the feedback to build_groups. The feedback is company-level: only the all-stores login gets it.

DEPLOY
  1. Copy site/ into the site folder: sssg-monthly.js, sales-export.js, food-cost-tab.js, am.js, and vendor/.
  2. Copy into the repo root: build_groups.py (replaces yours), build_ratings_items.py, sync_food_cost.py,
     build_food_cost_monthly.py, food_cost.py.
  3. Copy workflows/ into .github/workflows/: update-sales-dashboard.yml (replaces yours) and food-cost.yml (new).
  4. Share the Drive folder with the service account in GOOGLE_CREDENTIALS (Viewer), if it is not already.
  5. Run "Food cost from the Drive folder" once from the Actions tab. Its log lists each month it built.

NOT VERIFIED HERE
  - The Drive download (sync_food_cost.py) and the workflows: they need your Drive and GitHub, which I cannot reach.
  - The food cost on your real files: tested on the October file in tests/fixtures (Oct_26.xlsx) against fixture sales.
  - The sales history must have the columns Branch, Date and Net Sales, as the dashboard build uses them.

OPEN ITEMS
  - The Drive folder has no "Oct 26" file (it lists Nov, May, June, July, Aug and Sep 26). October's food cost cannot be
    shown until it is added. The Oct_26.xlsx in tests/fixtures had costs that matched the November screenshot, so check
    which month it really is before adding it.
  - The feedback needs the Item Name, Category Name and Review Text columns in the ratings file (sync_ratings.py writes them).

TESTS (run from this folder)
  node tests/test_sssg_monthly.js            35 checks
  JSDOM_PATH=... node tests/test_sales_export.js   27 checks (needs jsdom)
  node tests/test_food_cost_tab.js           18 checks
  python3 tests/test_food_cost_monthly.py     5 checks
  python3 tests/test_ratings_items.py         7 checks
  python3 tests/test_build_groups_food.py     3 checks
