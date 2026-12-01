CANCELLATION, PRODUCT LEVEL, TGT VS ACHD: FILTERS, PERIODS, BUCKETS, CATEGORIES, MONTHLY TABLE

CANCELLATION
  - Why the cancel columns showed zero with a store type, brand or region chosen: a cancelled order was matched to the
    page's filters by name, so it did not match the index the filter uses. A cancelled order now takes its store type and
    region from the store's own sales rows, so the filters apply to cancelled orders as they do to sales.
  - Period: FTD (yesterday) and MTD (month to date). FTD is the day chosen on the Daily tab (the latest day by default);
    MTD runs from the 1st of that month to it.
  - "Cancelled orders by reason": each cancelled order counted once under its bucket: Out of stock, Restaurant closed,
    Auto-disabled, Device or power, Other reasons, with the count and the share of cancels.
  - The product section on Cancellation follows the same period and filters.
  - Note: a cancelled order whose branch name does not match a store name is grouped as "Unmatched".

PRODUCT LEVEL
  - Categories come first, sorted by the measure. Click a category to see its products under it.
  - Growth, Dis %, AOV and Discount work at category and product level. The measure, the pivot and the filters apply as before.

TGT VS ACHD (monthly performance)
  - AM and Store name filters on the monthly table and chart.
  - Values in lakhs (2 decimals).
  - One table: Total, Offline, Online, and each brand (Frozen Bottle, Madno, Lubov, Boba Bar), each with target, achieved and %.
  - A 12-months row at the bottom; Achieved % by month under the chart.
  - The brand, region, channel and area manager views still show all stores.

NOT IN THIS STEP
  - Product data stored in monthly folders: one folder per month holding the day files, and one file per month from the
    1st to the end of the month. This changes product_sales.py (what is written and kept) and build_groups.py (what is read),
    so it is the next step. Tell us if the 62-day window should become whole months.

FILES
  site/cancel.js, site/product.js, site/target.js   replace these in site/

TESTS (run from the repo root, where site/index.html exists)
  node tests/test_cancel_tab.js       (26)
  node tests/test_cancel_products.js  (10)
  node tests/test_product_tab.js      (27)
  node tests/test_target_tab.js       (26)
