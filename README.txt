KPT AND O2D, HISTORICAL: ALL SOURCES EXCEPT IN STORE

WHAT IS THE SAME AS itemkpt_o2d.py
  - stores: the COCO stores in the Help Sheet
  - the sales API (/v1/sales/page), one request per store per day
  - KPT (Mins) = order ready time - order time (invoiceDate), clipped at 0
  - O2D (Mins) = modifiedDate - order time (invoiceDate), clipped at 0
  - one row per item in each order, with the item category and short name

WHAT IS DIFFERENT
  - every source is kept except In Store. The In Store rule looks at the channel name: a name containing "In Store",
    "Instore" or "Dine In" is In Store. The run log prints the channel names it kept, so you can check that rule.
  - a date range (--start, --end) instead of yesterday
  - each day is saved to a cache folder. A run that stops, or a day where a store failed, is run again: only the days
    not saved yet are fetched. A day with a failed store is not saved, so it is fetched again.
  - retries for rate limits and server errors (429, 500, 502, 503, 504), with a wait that doubles
  - no email and no Google Sheet writes: the output is one file

RUN ON GITHUB
  Actions > "KPT and O2D historical" > Run workflow. Start: 2026-04-01. End: empty (yesterday).
  The job can take hours (one request per store per day). If it stops or a store fails, run it again with the same
  dates. The failed store-days are listed in the artifact kpt-o2d-history (data/kpt_o2d_history.csv.gz.failures.txt).

RUN ON A COMPUTER
  API_KEY=... SECRET_KEY=... GOOGLE_CREDENTIALS='{...}' python kpt_o2d_historical.py --start 2026-04-01 --out data/kpt_o2d_history.csv.gz --cache data/kpt_o2d_days

OUTPUT: data/kpt_o2d_history.csv.gz
  invoiceDay, branchCode, Store Name, Region, AM Name, Channel, invoiceNumber, item_categoryName, item_shortName,
  Order Time, Order Ready Time, Delivery Time, KPT (Mins), O2D (Mins)

FILES
  kpt_o2d_historical.py          the script
  workflows/kpt-o2d-history.yml  the workflow ("KPT and O2D historical")
  tests/test_kpt_o2d_historical.py  13 checks: In Store rule, minutes, items, day filter, store list, retries, cache

DEPLOY
  Copy kpt_o2d_historical.py into the repo root, and the workflow into .github/workflows/.

TESTS (from the repo root)
  python3 tests/test_kpt_o2d_historical.py
