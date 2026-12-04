#!/usr/bin/env python3
"""
Read the User Access tab of POS_Master_Dashboard and write two files:
  data/access.csv           one row per store per email: Store Name, Email, Role (AM or TM), AM Name.
                            A store with an AM Name but no email still gets a row (Email blank), so its area manager is known.
  data/region_managers.csv  the region managers' emails (column Email). Each gets all stores, whatever the store rows say.
                            Read from an "RM Mail" column (or "Region Manager Mail"), from any row of the tab, store or not.

A cell may hold more than one email (comma, space or semicolon separated). Emails are lower-cased.
A login sees the stores where its email is listed in AM Mail or TM Mail (see build_groups.py).

Needs GOOGLE_CREDENTIALS. The POS_Master_Dashboard sheet must be shared with the service account.
Usage: python sync_access.py --out data/access.csv --rm-out data/region_managers.csv
"""
import argparse
import json
import os
import re
import sys

import pandas as pd

SHEET_ID = "1g4vuRZPy7qsUvDzF5yYM60VKWTL2r0VSDvtvNl06hiY"
TAB = "User Access"
EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
RM_COLUMNS = ["RM Mail", "Region Manager Mail"]


def norm(text):
    return re.sub(r"[^a-z0-9]+", " ", str(text).lower()).strip()


def clean_name(value):
    return " ".join(str(value).split())


def find(head, name):
    normed = [norm(h) for h in head]
    if norm(name) in normed:
        return head[normed.index(norm(name))]
    raise KeyError(f"No column '{name}' in the {TAB} tab. Columns found: {[h for h in head if h]}")


def find_optional(head, names):
    normed = [norm(h) for h in head]
    for name in names:
        if norm(name) in normed:
            return head[normed.index(norm(name))]
    return None


def parse(values):
    head = [h.strip() for h in values[0]]
    rows = [(list(r) + [""] * len(head))[:len(head)] for r in values[1:]]
    df = pd.DataFrame(rows, columns=head)
    store_col, am_col, tm_col = find(head, "Store Name"), find(head, "AM Mail"), find(head, "TM Mail")
    amname_col = find(head, "AM Name")
    out = []
    for _, r in df.iterrows():
        store = clean_name(r[store_col])
        if not store:
            continue
        amname = clean_name(r[amname_col])
        emails = []
        for role, col in [("AM", am_col), ("TM", tm_col)]:
            for email in sorted(set(e.lower() for e in EMAIL.findall(str(r[col])))):
                emails.append((store, email, role, amname))
        out.extend(emails if emails else [(store, "", "AM", amname)])
    return pd.DataFrame(out, columns=["Store Name", "Email", "Role", "AM Name"]).drop_duplicates()


def region_managers(values):
    """The region managers' emails, from any row of the tab (a row does not need a store).
    Returns (sorted emails, the column they were read from, or None when the tab has no such column)."""
    head = [h.strip() for h in values[0]]
    col = find_optional(head, RM_COLUMNS)
    if col is None:
        return [], None
    idx = head.index(col)
    found = set()
    for r in values[1:]:
        cell = r[idx] if idx < len(r) else ""
        found.update(e.lower() for e in EMAIL.findall(str(cell)))
    return sorted(found), col


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/access.csv")
    ap.add_argument("--rm-out", default="data/region_managers.csv")
    args = ap.parse_args()

    import gspread
    from google.oauth2.service_account import Credentials
    creds = Credentials.from_service_account_info(
        json.loads(os.environ["GOOGLE_CREDENTIALS"]),
        scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"])
    values = gspread.authorize(creds).open_by_key(SHEET_ID).worksheet(TAB).get_all_values()
    out = parse(values)
    if out.empty:
        sys.exit(f"The {TAB} tab gave no store and email rows. Check the tab and its sharing.")
    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    out.to_csv(args.out, index=False)

    rms, col = region_managers(values)
    os.makedirs(os.path.dirname(args.rm_out) or ".", exist_ok=True)
    pd.DataFrame({"Email": rms}, columns=["Email"]).to_csv(args.rm_out, index=False)
    if col is None:
        print(f"WARNING: the {TAB} tab has no 'RM Mail' column. No region manager gets all stores until it is added.")
    else:
        print(f"region managers: {len(rms)} emails from the '{col}' column")
    print(f"wrote {args.out}: {out['Store Name'].nunique()} stores, {out['Email'].replace('', pd.NA).dropna().nunique()} emails, "
          f"{out.loc[out['AM Name'] != '', 'AM Name'].nunique()} area managers")


if __name__ == "__main__":
    main()
