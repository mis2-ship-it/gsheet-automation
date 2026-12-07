THE DAILY EXECUTIVE REPORT (YESTERDAY, MONTH TO DATE, AND THE RCA)

WHAT IT SENDS
  To vivek@frozenbottle.in, each morning after the nightly build (about 07:05 IST):
  - a mail: headline figures (yesterday's net sales, orders, average order, month to date), then the cause of each change.
    The causes are written as rules, each with its figures: volume against basket size, the largest store, channel, brand and
    region moves, zero-sales stores, cancellation reasons and the stores behind them, discounts, ratings (one day behind sales),
    KPT and O2D, and the month to date against last month and last year. Actions are listed at the end.
  - the dashboard as an attachment (frozen-bottle-dashboard.html): open it in a browser. The page uses a light colour theme.
    Filters: period (yesterday, last 7 days, month to date), region, brand, store type, source and AM. Show by store, brand,
    region, source, store type or AM. Metric: net sales, orders, average order or discount %. Works offline; no login.

FILES (repo root, next to build_exec_report.py)
  build_exec_report.py          computes the report; writes exec-dashboard.html, exec-mail.html, exec-mail.txt, report.json
  exec-dashboard-template.html  the dashboard (the report puts the data into it)
  send_exec_report.py           mails the report (or writes a preview with --dry-run)
  workflows/update-sales-dashboard.yml   the dashboard workflow, with the report steps added after the deploy (nightly only)

SETUP (once)
  1. GitHub secrets for the repository: SMTP_HOST, SMTP_PORT (587), SMTP_USER, SMTP_PASSWORD, MAIL_FROM.
     Use a mail account that can send (for example a Google Workspace app password, or the company's SMTP relay).
  2. Copy the files above into the repo. Replace .github/workflows/update-sales-dashboard.yml with the new one.
  3. Check the data folder used by the report: the workflow reads the all-stores login's data (site/_g/<all token>/data).
     If your all-stores data is somewhere else, change the --data path in the report step.
  4. Run the workflow once from the Actions tab (mode: nightly) and read the two steps' logs. The mail step says "Sent to ..."
     or the missing setting it needs.

WHAT IS NOT VERIFIED HERE
  - The real files: the tests use a fixture with hand-worked numbers. The first nightly run is the real test.
  - The mail server: the send is tested with a stand-in server; nothing was sent from here.
  - The paths in the workflow (the all-stores data folder, data/cancel_orders.csv.gz, data/ratings.csv, data/kpt_orders.csv).
  - Data privacy: the mail carries all-India store sales. Confirm that this recipient is allowed to receive it.

TESTS (run from the repo root)
  python3 tests/test_build_exec_report.py (10)   node tests/test_exec_dashboard.js (25)   python3 tests/test_send_exec_report.py (4)
