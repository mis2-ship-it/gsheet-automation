#!/usr/bin/env python3
"""TGT vs ACHD: the monthly targets and achieved sales of each store, from the TGT vs ACHD Google Sheet (an .xlsx file
kept in Drive, read the same way as the metrics sheet). Writes data/target.csv.gz: one row per store and month.

Headers are matched by their letters and digits only, so a line break or a space in a header does not matter.
Usage: python build_target.py --gsheet 1wLXQhFqJNU0p_wVK4MN2LH3EnNS3976D --out data/target.csv.gz
"""
import argparse
import gzip
import os
import re
import tempfile
from datetime import datetime

import pandas as pd

from build_metrics import download_sheet

TARGET_COLS = ["Month", "Store", "Store Type", "Outlet Model", "Region", "AM", "Target", "Achieved", "Off Target",
               "Off Achieved", "On Target", "On Achieved", "Frozen Bottle Target", "Frozen Bottle Achieved",
               "Madno Target", "Madno Achieved", "Lubov Target", "Lubov Achieved", "Boba Bar Target", "Boba Bar Achieved"]
KEYMAP = {"month": "Month", "storename": "Store", "storetype": "Store Type", "outletmodel": "Outlet Model",
          "region": "Region", "amname": "AM", "target": "Target", "tachd": "Achieved", "offline": "Off Target",
          "offachd": "Off Achieved", "online": "On Target", "onachd": "On Achieved", "fb": "Frozen Bottle Target",
          "fbachd": "Frozen Bottle Achieved", "madno": "Madno Target", "madnoachd": "Madno Achieved",
          "lubov": "Lubov Target", "lubovachd": "Lubov Achieved", "bobabar": "Boba Bar Target",
          "bobabarachd": "Boba Bar Achieved"}
TEXT_COLS = ["Month", "Store", "Store Type", "Outlet Model", "Region", "AM"]
NUMERIC = [c for c in TARGET_COLS if c not in TEXT_COLS]


def _key(header):
    return re.sub(r"[^a-z0-9]", "", str(header).lower())


ISO_START = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")


def month_of(v):
    """'2026-10' from 'Oct-26', 'Oct 2026', '2026-10', a date, a date with a time ('2023-01-01 00:00:00'), or a Sheets
    date. Blank gives None. Anything else raises ValueError."""
    if v is None or (not isinstance(v, str) and pd.isna(v)) or str(v).strip() == "":
        return None
    if not isinstance(v, str):
        ts = pd.Timestamp(v)
        return f"{ts.year:04d}-{ts.month:02d}"
    s = str(v).strip()
    m = ISO_START.match(s)
    if m:
        return f"{m.group(1)}-{m.group(2)}"
    for fmt in ("%b-%y", "%b %Y", "%B %Y", "%Y-%m", "%m/%d/%Y"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m")
        except ValueError:
            pass
    raise ValueError(f"unknown month: {v!r}")


def normalise(df):
    """The sheet's rows as TARGET_COLS. Rows with no store or no month are left out; blank numbers are 0."""
    cols = {h: KEYMAP[_key(h)] for h in df.columns if _key(h) in KEYMAP}
    missing = sorted(set(KEYMAP.values()) - set(cols.values()))
    if missing:
        raise SystemExit(f"columns missing in the TGT sheet: {missing}. Headers found: {list(df.columns)}")
    out = df[list(cols.keys())].rename(columns=cols).copy()
    for c in TEXT_COLS:
        out[c] = out[c].map(lambda v: "" if (not isinstance(v, str) and pd.isna(v)) else str(v).strip())
    bad = []

    def month_or_none(v):
        try:
            return month_of(v)
        except ValueError:
            bad.append(str(v))
            return None

    out["Month"] = out["Month"].map(month_or_none)
    if bad:
        examples = sorted(set(bad))[:5]
        raise SystemExit(f"{len(bad)} row(s) have a month that is not recognised, for example {examples}. "
                         "Use a month such as Oct-26, 2026-10 or a date.")
    out = out[out["Month"].notna() & (out["Store"] != "")].copy()
    for c in NUMERIC:
        out[c] = pd.to_numeric(out[c].astype(str).str.replace(",", "", regex=False).str.strip(), errors="coerce").fillna(0.0)
    return out[TARGET_COLS].reset_index(drop=True)


def write_target(df, path):
    """The file, gzipped with the same bytes for the same data (no file name or time in the header)."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    text = df.to_csv(index=False).encode("utf-8")
    with open(path, "wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz:
        gz.write(text)


def read_target(sheet_id, creds):
    """The first tab of the TGT file, through Google Drive."""
    data, name = download_sheet(sheet_id, creds)
    fd, path = tempfile.mkstemp(suffix=".xlsx")
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)
    first = pd.ExcelFile(path).sheet_names[0]
    return normalise(pd.read_excel(path, sheet_name=first)), name


def main(argv=None):
    ap = argparse.ArgumentParser(description="TGT vs ACHD: the monthly target and achieved sales of each store.")
    ap.add_argument("--gsheet", required=True, help="the TGT vs ACHD file id in Google Drive")
    ap.add_argument("--out", default="data/target.csv.gz")
    ap.add_argument("--creds", default=os.environ.get("GOOGLE_CREDENTIALS") or "service_account.json")
    a = ap.parse_args(argv)
    df, name = read_target(a.gsheet, a.creds)
    write_target(df, a.out)
    months = sorted(df["Month"].unique())
    print(f"target: {len(df)} store-month rows, months {months[0] if months else '-'} to {months[-1] if months else '-'}, "
          f"{df['Store'].nunique()} stores -> {a.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
