CANCELLATION: FTD DATE, MTD MONTH, HOURLY AND 06:30 PULLS; TGT STORES BY AM; PRODUCT SOURCE TABLE

CANCELLATION TAB
  - FTD: a date control. By default it is the last closed day (M.last_day). The label shows the day, e.g. "FTD: Fri, 20 Nov 2026".
  - MTD: a month selector (the last 12 months to the FTD's month). MTD runs from the month's 1st to the FTD day in the FTD's
    month, or to the month's last day for an earlier month. The label shows the range.
  - The reasons table, the product section and the brand/region/source/area manager groups follow the chosen period.

CANCELLATION SCHEDULES (GitHub Actions)
  .github/workflows/cancel-live.yml        every hour (at :30 IST): the business day in progress (--mode live)
  .github/workflows/cancel-yesterday.yml   06:30 IST every morning: yesterday's business day (--mode yesterday)
  cancel_day.py   works out the business day (a business day runs 05:00 to 05:00 IST) and writes FROM_DAY and TO_DAY
  Both use the same secrets and the same cancel_sales.py and merge_cancel.py as the Cancellation pull.
  Both share the cancel-pull lock, so they never write at once. The existing Cancellation pull (06:00 IST, last two
  business days) can stay as a backup; the 06:30 job overwrites the same rows with the closed day.
  The hourly job is limited to 50 minutes so it finishes before the next hour queues.

TGT VS ACHD
  - The Store name list follows the selected AM. If the selected store is not in that AM, it is cleared.

PRODUCT LEVEL
  - Click a product name or any value in its row (or a category value) to open its source table: Net sales, growth,
    orders, orders growth, Dis % and its change, for each source, with the total. Click again to close.

FILES
  site/cancel.js, site/target.js, site/product.js        replace these in site/
  cancel_day.py                                          repo root
  .github/workflows/cancel-live.yml, cancel-yesterday.yml

TESTS (run from the repo root, where site/index.html exists)
  node tests/test_cancel_tab.js       (31)
  node tests/test_cancel_products.js  (10)
  node tests/test_target_tab.js       (27)
  node tests/test_product_tab.js      (31)
  python3 tests/test_cancel_day.py    (8)

NOT IN THIS STEP
  - Session filter on TGT: the Session filter sits in the page's top bar (index.html). To hide it on this tab, send the id or
    class of that filter (or index.html). TGT already ignores session, so choosing a session does not change TGT numbers.
  - Monthly tab "Last 2, Last 3, Last 3 months": please confirm the three blocks (the second "Last 3 months" may be meant
    differently) and which rows they show (total, brand, region, store or AM).
