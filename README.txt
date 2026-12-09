SSSG%: PERIOD CONTROLS, A METRIC ON EVERY TABLE, AND THE LAYOUT (DESKTOP FULL WIDTH, MOBILE PHONE WIDTH)

SSSG% PERIOD
  Current month ends the 12 months shown (12 months back from it).
  Compare with starts the period at that month.
  Chart from and Chart to set any range; the table follows them.
  Changing Chart to to a month earlier than Chart from moves Chart from back to it (it used to push Chart to forward).
  Every SSSG table follows these controls.

SSSG% METRICS
  Each SSSG table has its own Metric dropdown: Net Sales, Orders, Discount, Dis % and AOV.
  Tables: summary, by brand, by region, by source, session-wise, by area manager (with stores), SSSG% and YoY% by month,
  store-wise performance.
  Dis % shows its growth as a change in points (for example +0.4 pts), and a rise is shown in red.
  AOV and Dis % are worked out from the totals, not averaged.
  Not changed: the chart (it has its own Chart metric) and the Monthly Presentation tables.

LAYOUT (site/trend.js)
  Desktop: the full width of the screen.
  Mobile: a column 390px wide, centred, with a frame, so it looks like a phone.
  Auto: the full width on a wide screen; on a phone it is the phone's own width.

DEPLOY
  Replace site/sssg-monthly.js and site/trend.js in the site folder.

TESTS (from the repo root)
  node tests/test_sssg_metrics.js   21 checks: the period controls, the metric on each table, hand-worked figures
  node tests/test_sssg_monthly.js   31 checks (unchanged)
  node tests/test_layout.js          7 checks: the layout choices and the width rules
  node tests/test_chart.js          69 checks (the desktop width rule is now the full width)
  node tests/test_light_theme.js    22 checks (from the light theme package)
