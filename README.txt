DAILY AND WEEKLY CHARTS WITH RCA, AND MOBILE ORDER: SECTIONS, FILTERS, VISUALISATIONS

WHAT CHANGED
  site/dimension-charts.js  New. On Daily and Weekly:
     - Brand: column chart of net, a value on each column.
     - Region: bar chart of net, a value at the end of each bar.
     - Source: pie chart of net share, the share in each slice, values in the legend.
     - Area manager: line chart of net for each manager, every day of the last 7 days (or of the week), a value on each point.
     Under each chart: an RCA note (net against LW; the main drop and the main gain, each with its share of the net change)
     and a table of every item with net, LW net, change, growth and share of change.
  site/layout-shell.js      Mobile and narrow screens: sections first, then filters, then visualisations. Desktop columns are unchanged.
  site/am.js                Loader also loads dimension-charts.js (last).
  site/layout.css           Unchanged; included so the preview pages work.

VERIFIED
  tests/test_dimension_charts.js  17 checks with hand-worked figures: each chart's labels, the RCA sentences and table,
                                  the pie shares, the 14 area manager points, Weekly, and that Monthly gets no chart.
  tests/test_layout_shell.js      15 checks (unchanged).
  Headless browser (390 px and 1440 px): mobile sections y=0, filters y=325, visualisations y=753; desktop columns at x=0, 252, 1140.

NOT COVERED, AND WHY
  - Monthly, Month to Date and Live: their tables are in view files I do not have. The charts are added wherever the Daily
    and Weekly summary tables are built, plus the Area manager block at the end of the Daily and Weekly views.
  - Session chart: not requested in this round, so not built.
  - Charts use net revenue only. If you want the charts to switch between Net, Orders, Dis % and AOV like the tables, tell me.

CHECK AFTER DEPLOY
  - The Brand, Region and Source charts use the table's position numbers 2, 4 and 5 (brand, region, source). If a chart
    shows the wrong names, tell me which table it sits under.
  - The Area manager block uses storeAm(store index) and the store index in position 1 of each row. If it shows
    "No area manager" for every row, send one row sample.

DEPLOY
  Replace site/layout-shell.js and site/am.js, and add site/dimension-charts.js (it loads after slicer.js).
