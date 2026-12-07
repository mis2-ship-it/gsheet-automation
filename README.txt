MD SUMMARY ON THE DASHBOARD, AND OVERALL RATING INSIDE THE RATING TAB

WHAT CHANGED
  1. Overall rating has no top tab now. It is the first part of the Rating tab: Swiggy and Zomato together and each,
     the whole period, a monthly table and a chart. Each platform tab (Swiggy, Zomato, Google) keeps its monthly table and chart.
  2. MD summary: a new last sub-tab on the Sales tab. It shows yesterday and month to date, the cause of each change (the RCA),
     the actions, and the stores, channels, brands and regions behind them. It reads data/exec-summary.json.gz, which the
     nightly job writes into the all-stores login's folder. Other logins see a message.
  3. Why it did not show before: the nightly job read the data from site/_g/<all>/data, a folder that does not exist. The data
     is in site/_g/<all>. The report step failed quietly, so no summary and no mail were made. The workflow now uses the right
     folder, builds the report before the deploy, and copies the summary into the dashboard. The mail goes out after the deploy.

DEPLOY
  1. Copy into the site folder: site/am.js, site/overall-rating.js, site/exec-summary.js. Remove any top-tab code for
     Overall rating from your copy of overall-rating.js (this file replaces it).
  2. Copy into the repo root: build_exec_report.py, send_exec_report.py, exec-dashboard-template.html.
  3. Replace .github/workflows/update-sales-dashboard.yml with the one in this package.
  4. The MD summary is built by the nightly run (01:30 UTC, about 07:00 IST). It appears in Sales > MD summary after that deploy.

TESTS (run from this folder)
  node tests/test_exec_summary.js (13)          node tests/test_overall_in_rating.js (10)
  python3 tests/test_build_exec_report.py (11)   python3 tests/test_send_exec_report.py (4)
  node tests/test_exec_dashboard.js (31)
