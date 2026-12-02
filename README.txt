INSIGHTS: L3W ON WEEKLY, MONTHLY TRAILING PERIODS, NO WOW OR L2W ON MONTHLY

WEEKLY TAB
  - L3W (three weeks back) is added to every table: Top stores, Bottom stores, By area manager (all three groups),
    and Region and store performance (the All view and an L3W chip).
  - L2W was already in those tables; it stays.

DAILY TAB
  - WoW and L2W are in every table in this file: Top stores, Bottom stores, By area manager, and Region and store
    performance (the All view, plus WoW and L2W chips).
  - The "By brand" and "By region" tables (Today Net Rev, LW Net Rev) are built in a different file, not this one.
    Send that file and L2W will be added there.

MONTHLY TAB
  - WoW and L2W are removed from every table and from the region chips.
  - Last Month, L2M, L4M and L6M are added to every table:
      Last Month  the month before the selected month, against the month before that
      L2M         the last 2 months, against the 2 months before them
      L4M         the last 4 months, against the 4 months before them
      L6M         the last 6 months, against the 6 months before them
    Top and bottom stores and the area managers show the growth; the region table shows the period's own sales and the growth.
  - MoM and YoY are kept.

FIXES
  - Monthly YoY compared 12 days back. It now compares the same month last year.
  - Monthly store window compares with the previous month (it used the day before).
  - Area manager totals (and the region totals) sum only the stores that have both figures of a comparison, so the growth
    is like for like.

NOT IN THIS PACKAGE
  - The Monthly chart's growth metric filter (Net sales, Orders, Dis %, Offline, Online): the monthly chart is built in a
    different file. Send it and the filter will be added there.

FILES
  site/insights.js          replaces the current insights file
  tests/test_insights.js    22 checks (the page helpers are stubbed)

TESTS (run from the repo root)
  node tests/test_insights.js   (22)
