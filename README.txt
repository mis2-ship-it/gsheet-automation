SSSG% TAB AND MONTHLY PRESENTATION (SALES TAB), WITH FILTERS AND MONTH A / MONTH B

WHERE THEY SIT
  SSSG% is a new tab after Spike days. Monthly Presentation is the tab after it. Both are added by sssg-monthly.js,
  which the page loader (am.js) loads with the other tab scripts. No index.html change is needed.

SSSG% TAB
  Filters: Brand, Region, Store type, AM, Source (Offline (In Store) or Online), Store name, and Month A and Month B.
  Month A defaults to the last complete month (Nov 2026). Month B defaults to the same month last year (Nov 2025).
  - Same stores: stores with sales in both months under the filters. SSSG% = their sales in Month A against Month B.
  - Live base: the stores with sales in Month B. Stores closed in Month A are counted in the base but not in SSSG%.
  - Tables: By brand, By region, By source (Offline / Online), By area manager.
      Each row has the count of stores with sales in Month B, the sales in Month B and Month A, and the SSSG%.
      Click an area manager to see its stores. Click a store to see its brand-by-source figures for both months.
  - Chart: the live base's sales by month (₹ lakh) with the growth on the same month last year. Choose the chart's from and to months.

MONTHLY PRESENTATION (SALES TAB)
  Filters: Brand, Region, Store type, AM, Source, Store name, and the current month (Month A).
  Sections:
    Current month against the previous month (net sales, orders, average order value, trading stores)
    Last 12 months (net sales, MoM %, orders, trading stores, YoY %)
    SSSG%: current month against last year's same month
    YoY%: the month and the year to date, against last year
    Offline and online: this month against the previous month and last year, with SSSG% by channel
    Session performance: this month against the previous month and last year
    Rating: waits for the rating file (the same month filter will apply)
    Food cost (actual, variance, shrinkage): waits for the monthly food cost files

RULES APPLIED
  Sarjapura 3 (converted from FOFO to COCO) counts in the overall view only. It is left out of the COCO and FOFO views.
  Session names are trimmed (Dinner, Late Night and Snacks had a trailing space in the source data).

NOT IN THIS PACK (waiting for data)
  Food cost tab: the monthly food cost files from the Drive folder (for example Nov 26.xlsx, May 26.xlsx to Sep 26.xlsx).
  The files are not in the uploads, so the food cost cannot be calculated yet. Upload them (or export them to this chat)
  and the food cost tab, with the region, AM and store levels, the metric filters and the month filters, will follow.
  Rating: a sample of the rating file (its columns and a few rows), with the months it covers.

FILES
  site/sssg-monthly.js   the module
  site/am.js             the page loader, with sssg-monthly.js added to its list

TESTS (run from the repo root)
  node tests/test_sssg_monthly.js   (31 checks, on synthetic stores with hand-worked figures)
