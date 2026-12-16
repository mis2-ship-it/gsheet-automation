#!/usr/bin/env python3
"""
Read the city of each store from the Region_Help_Sheet tab of POS_Master_Dashboard, and write data/store_city.csv
(columns: Store Name, City). The city sits at the right of the store table: a Branch column, then a City column.
The same sheet and secret as sync_access.py (GOOGLE_CREDENTIALS). The sheet must be shared with the service account.

    python sync_city.py --out data/store_city.csv

A store name that appears twice with two different cities is reported; the first city is kept.
"""
import argparse
import json
import os
import sys

import pandas as pd

SHEET_ID = "1g4vuRZPy7qsUvDzF5yYM60VKWTL2r0VSDvtvNl06hiY"
TAB = "Region_Help_Sheet"
SCOPES = ["https://www.googleapis.com/auth/spreadsheets.readonly", "https://www.googleapis.com/auth/drive.readonly"]


def city_pairs(rows):
    """(store name, city) pairs from the rows of the tab (the first row is the header). Returns (DataFrame, conflicting names)."""
    if not rows:
        raise ValueError("the Region_Help_Sheet tab is empty")
    header = [str(h).strip().lower() for h in rows[0]]
    if "city" not in header:
        raise ValueError("no City column in Region_Help_Sheet")
    c = header.index("city")
    b = next((i for i in range(c - 1, -1, -1) if header[i] == "branch"), None)
    if b is None:
        raise ValueError("no Branch column next to the City column in Region_Help_Sheet")
    seen, pairs, conflicts = {}, [], []
    for row in rows[1:]:
        name = str(row[b]).strip() if b < len(row) else ""
        city = str(row[c]).strip() if c < len(row) else ""
        if not name or not city:
            continue
        if name in seen:
            if seen[name] != city and name not in conflicts:
                conflicts.append(name)
            continue
        seen[name] = city
        pairs.append((name, city))
    df = pd.DataFrame(pairs, columns=["Store Name", "City"]).sort_values("Store Name").reset_index(drop=True)
    return df, conflicts


def read_sheet():
    import gspread
    from google.oauth2.service_account import Credentials
    creds = Credentials.from_service_account_info(json.loads(os.environ["GOOGLE_CREDENTIALS"]), scopes=SCOPES)
    return gspread.authorize(creds).open_by_key(SHEET_ID).worksheet(TAB).get_all_values()


def main(argv=None):
    ap = argparse.ArgumentParser(description="The city of each store, from Region_Help_Sheet.")
    ap.add_argument("--out", default="data/store_city.csv")
    a = ap.parse_args(argv)
    df, conflicts = city_pairs(read_sheet())
    if df.empty:
        print("no store with a city: nothing written")
        return 1
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    df.to_csv(a.out, index=False)
    print(f"store cities: {len(df)} stores in {df['City'].nunique()} cities -> {a.out}")
    for name in conflicts:
        print(f"::warning::{name} is listed with two cities; the first is kept")
    return 0


if __name__ == "__main__":
    sys.exit(main())
