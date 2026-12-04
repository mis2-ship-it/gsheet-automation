FOOD COST, SSSG% AND MONTHLY PRESENTATION, PRODUCT LEVEL, RATING FEEDBACK (ROUND 4)

WHAT CHANGED
  Food Cost tab
    - Net sales are the dashboard's own net sales for each store and month, so they match the Monthly Presentation.
      The food cost file's sales are shown only in a sales check line, which says whether the two agree.
    - One filter row: AM, Period and Metric. Region, store name and COCO/FOFO come from the filters at the top of the page.
    - Each month is shown on its own, with its change against the month before. L2M, L3M and the others no longer combine months.
  SSSG% tab (12 months): same stores this year and last year in separate columns, SSSG %; total this year and last year, YoY %.
    Same store = a store with sales in the month and in the same month last year.
  Monthly Presentation: one filter row (current month and AM). Its 12-month table has the same separate columns.
    Rating: top 5 categories and bottom 5 categories by rated orders, each with its contribution (rating-feedback.js).
  Rating tab: a "Product and category feedback" block under the tab's own content (rating-feedback.js; not for Google).
  Product Level: each product shows its share of sales; the category under it shows the category's share.

DEPLOY
  1. Copy site/ into the site folder: sssg-monthly.js, food-cost-tab.js, rating-feedback.js, product.js, am.js.
  2. Copy the repo-root files: build_ratings_items.py (updated). The other files are unchanged from the last round.
  3. Copy workflows/ into .github/workflows/ only if you have not already (they are the latest versions).

CHECK AFTER DEPLOY
  - Food Cost, Period LM: the net sales should equal the November net sales in the Monthly Presentation for the same filters.
    The "Sales check" line says whether the food cost file and the dashboard agree. Paste that line if it shows a difference.
  - The November actual % from the new November file is what the file gives with the dashboard's sales. The earlier 40% came
    from the October file's costs, so check the November file's cost total before relying on the percentage.

NOT DONE
  - KPT & O2D by category and product: the KPT data has no item or category fields. Send one sample row of the Rista
    sales/page response (the fields, with any item or category field) and the KPT block can be built.
  - The Rating tab's "Products and comments" block still reads products.json.gz and comments.json.gz. The new feedback block
    is the working product view. If the old block still fails, check whether those two files are in the site folder for
    your login (build_site.py writes them only when the ratings sheet has item rows).
  - The page's date bar (e.g. "Thu, 3 Dec 2026 / Latest") can still show above these tabs. It belongs to the page, not to these tabs.

TESTS (run from this folder)
  node tests/test_sssg_monthly.js (26)   node tests/test_food_cost_tab.js (24)   node tests/test_rating_feedback.js (15)
  node tests/test_product_tab.js (43)    JSDOM_PATH=... node tests/test_sales_export.js (27)
  python3 tests/test_food_names.py, test_food_cost_monthly.py, test_ratings_items.py, test_build_groups_food.py, test_access_rm.py
