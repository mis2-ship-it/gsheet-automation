CANCELLATION FTD DEFAULT, PRODUCT LEVEL COMPARISONS, TGT ACH % ROW

CANCELLATION
  - Why the numbers were zero: the FTD defaulted to 1 Dec, the day still open. Cancelled orders are loaded to 30 Nov,
    so 1 Dec had none. The FTD now defaults to the latest day with cancelled orders loaded (30 Nov).
  - The FTD date control stops at the latest loaded day. The MTD month selector is kept.
  - The screenshot's labels ("FTD (yesterday)", "FTD: 2026-12-01") belong to an earlier cancel.js. Deploy this one.

PRODUCT LEVEL
  - New columns after Growth %: DoD %, LW %, L2W %, MoM %.
      DoD  the same days, one day back
      LW   the same days, seven days back (same weekday last week)
      L2W  the same days, fourteen days back
      MoM  the same days, the previous month (the 15th becomes the 15th of the month before, clamped to month end)
  - The comparisons apply to the selected measure, for categories, products and the total. A dash means no data.
  - Growth % is unchanged (against the previous period of the same length).

TGT VS ACHD
  - The Ach % of each month sits in its own row under the months in the chart: green at 100% or more, red below.
    It is clear of the lines. The text line that repeated it has been removed.

FILES
  site/cancel.js, site/product.js, site/target.js   replace these in site/

TESTS (run from the repo root, where site/index.html exists)
  node tests/test_cancel_tab.js       (33)
  node tests/test_cancel_products.js  (10)
  node tests/test_product_tab.js      (38)
  node tests/test_target_tab.js       (28)
