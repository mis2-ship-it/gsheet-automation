DAILY TARGET: THE TARGET SHEET TAB UNDER TGT vs ACHD, AND TODAY'S TARGET ON THE LIVE TAB

WHAT IS NEW
  TGT vs ACHD (below the monthly table): Daily target. For each closed day of the month: the total, offline (In Store) and
  online targets from the Target Sheet tab, against the net sales of that day (all stores). Achieved %, and a month-to-date
  row. The month can be chosen; only months with a closed day are offered.
  Live: three cards above the KPIs. All sales, Offline (in store) and Online. Each shows today's target, the net so far,
  the end-of-day forecast (the Live forecast for that channel), and the Achievable % (forecast against target).
  Shown only with no filter set, because the target is for all stores.

DATA
  build_daily_target.py reads the Target Sheet tab of the sheet 1CVUS-BSBfDIoQI4Yk2GB4_Zp1CIJRF-9YRfpvCih-FM through Google Drive,
  the same way as the TGT vs ACHD file. It writes data/daily_target.csv.gz (Date, Total Target, Offline Target, Online Target).
  The all-stores login gets the file. Columns are matched by name; a day that appears twice keeps its last row.
  The service account must be able to read that sheet (share it with the service account email, Viewer is enough).

DEPLOY
  1. Copy build_daily_target.py and build_groups.py to the repo root.
  2. Copy site/target.js and site/live.js into the site folder.
  3. Replace .github/workflows/target.yml and .github/workflows/update-sales-dashboard.yml.
  The target workflow (01:00 UTC) reads both targets and commits them; the dashboard build then passes the daily file on.

TESTS (from the repo root)
  python3 tests/test_build_daily_target.py   7 checks: the tab, the headers, the dates and numbers, the messy cells
  node tests/test_daily_target.js            the daily section: achieved, percentages, month to date, the filter, the future months
  node tests/test_live_target.js             the live cards: the hourly net, the forecast, achievable %, the filter, a day with no target
