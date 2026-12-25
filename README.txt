UPDATE SALES DASHBOARD: "'<' not supported between 'float' and 'str'" in build_site.py

WHAT WENT WRONG
  build_site.py sorts the store names (sorted(store_attr)). Some sales or hourly rows have an empty Branch cell. Pandas reads an
  empty cell as NaN, which is a number, so the list held both NaN and text names and sorted() failed. build_groups.py then
  stopped too, because it runs build_site.py first. (The line "region managers with all stores: 0" is only information.)

WHAT CHANGED (build_site.py)
  - clean_store_names(): a blank or missing store cell becomes the store name "Unassigned". The number of such rows is
    printed in the log, e.g. "Warning: sales: 3 row(s) have no store name; they are grouped as 'Unassigned'."
  - Used for the Branch column of the sales and hourly data, and for the ratings store column.
  - No sales row is dropped, so the totals stay the same. Only the store list changes.

TO FIX THE SOURCE
  The log warning gives the number of blank rows. Find those rows in the sales (or live) sheet and enter the store name.
  Once the store name is filled in, "Unassigned" no longer appears.

VERIFIED
  tests/test_store_names.py: 4 checks. The original TypeError is reproduced; blank and "nan" cells become "Unassigned";
  names are kept as they are; and the store-list steps of build_site.py run with blank branches.
  NOT RUN: the whole workflow (it needs the data files and the workflow secrets). Run "Update sales dashboard" again after
  deploying and check the log for the warning line.

DEPLOY
  Replace build_site.py in the repository root (the same folder as the other .py files).
