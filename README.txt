FIXES: MD SUMMARY NUMBERS, MAIL JOB SKIPPING, LIGHT-MODE TABS, TGT vs ACHD DAILY UNDER FILTERS

1. MD summary (site/exec-summary.js): orders and average order were read from a field that does not exist, so they showed
   NaN and a dash. They now use the order count from the same figures as the rest of the page.
2. Mail (send-md-mail.yml): the job had a condition that skipped every manual dashboard run. Every run now starts the job,
   and only a run that saved the MD summary sends the mail.
3. Light mode (site/trend.js): the selected tab was a dark fill with white text. It is now a light grey fill with dark text.
4. TGT vs ACHD daily (site/target.js): the daily table shows with any filter. Achieved follows the filters. Targets are
   for all stores, so with a filter set the target cells show a dash and a note says so.

DEPLOY
  Replace site/exec-summary.js, site/trend.js and site/target.js. Replace .github/workflows/send-md-mail.yml.

TESTS (from the repo root)
  node tests/test_exec_summary.js   18 checks (orders 14, average order ₹929 added)
  node tests/test_daily_target.js   14 checks (filter behaviour added)
