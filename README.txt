TGT vs ACHD TAB (monthly target and achieved, by brand, region, offline and online, and area manager) + THE PAGE LOADER

WHAT IT DOES
  Sales > TGT vs ACHD
    Month and store type filters. The newest month is shown first.
    Views: Brand (Frozen Bottle, Madno, Lubov, Boba Bar), Region, Offline and Online, Area manager.
    In the Area manager view, a click on a manager shows its stores underneath.
    Columns: Target, Achieved, Ach %; Offline % and Online % where it applies.

HOW THE DATA FLOWS
  target.yml (every day, 06:30 IST): reads the first tab of the TGT vs ACHD file with the service account, saves
    data/target.csv.gz in the repository when it changes, and starts the dashboard build.
  build_groups.py: each login gets the store-months of its own stores, as target.csv.gz.
  site/target.js: the tab.

THE CANCELLATION TAB (not showing)
  am.js now loads cancel.js, product.js and target.js itself when the page does not list them. Replace site/am.js and the
  tabs appear. If the Cancellation tab still says it cannot read the cancelled orders, the file is not in the repository
  yet: run the Cancel workflow by hand, then "Update sales dashboard" (the build copies the file into each login).
  In the browser, press F12 and type   typeof FB_CANCEL   : "object" means the script is loaded.

BEFORE THE FIRST RUN
  - The TGT vs ACHD file is shared with the service account email (Viewer is enough). The Google Drive API must be
    enabled, as it already is for the metrics.
  - The headers can be as they are in the sheet: line breaks and spaces are ignored (for example "Off_AC HD" and
    "Lubov ACHD" are matched). Store Name, AM Name, Region, Store Type, Month, Target, T_ACHD, Offline, Off_ACHD,
    Online, On_ACHD, and the brand Target and ACHD columns must be there.
  - Store names in the sheet should match the sales store names; a store that does not match is kept but has no
    store-level link to the sales.

STEPS
  1. Replace site/am.js, and add build_groups.py, build_target.py, target.yml and update-sales-dashboard.yml.
     Add site/target.js.   (build_target.py needs build_metrics.py, the Drive reader already in the repository.)
  2. Actions > "TGT vs ACHD from the Google Sheet" > Run workflow. The step "Read the TGT vs ACHD file" prints
     "target: N store-month rows, months ..., M stores".
  3. Run "Update sales dashboard".
  4. Open Sales > TGT vs ACHD, and Sales > Cancellation.

NOT IN THIS PACKAGE
  - L2W on the Live and Daily tables: tell us which tables (the Daily area manager and region tables already have L2W;
    the Live area manager and brand tables do not).

TESTS (run from the repo root, where build_metrics.py and the site folder are)
  python tests/test_build_target.py           (12)
  python tests/test_build_groups_target.py    (3)
  node tests/test_target_tab.js               (15)
  node tests/test_page_loader.js              (4)
  node tests/test_live_am.js                  (13)
