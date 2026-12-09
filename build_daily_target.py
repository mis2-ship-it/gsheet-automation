#!/usr/bin/env python3
"""Daily target: the company's target for each day (total, offline and online), from the Target Sheet tab of the TGT vs
ACHD Google Sheet. Writes data/daily_target.csv.gz: one row per day, sorted by date, with the targets in rupees.

Columns are matched by their letters and digits only (Date, Total Target, Offline Target, Online Target), so a line break or a
space in a header does not matter. A day that appears twice keeps its last row. Dates may be real dates or text
(2026-05-01, 01-05-2026, 01/05/2026, 01 May 2026).

Usage: python build_daily_target.py --gsheet 1CVUS-BSBfDIoQI4Yk2GB4_Zp1CIJRF-9YRfpvCih-FM --tab "Target Sheet" --out data/daily_target.csv.gz
"""
import argparse
import gzip
import os
import re
import tempfile
from datetime import date, datetime

import pandas as pd

from build_metrics import download_sheet

COLS = {"date": "Date", "totaltarget": "Total Target", "offlinetarget": "Offline Target", "onlinetarget": "Online Target"}
OUT_COLS = ["Date", "Total Target", "Offline Target", "Online Target"]
DATE_FORMATS = ["%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%Y/%m/%d", "%d %b %Y", "%d-%b-%Y"]


def _key(s):
    return re.sub(r"[^a-z0-9]", "", str(s).lower())


def find_tab(names, wanted):
    """The tab named like wanted (letters and digits only), or the one that contains it."""
    want = _key(wanted)
    for n in names:
        if _key(n) == want:
            return n
    for n in names:
        if want in _key(n):
            return n
    raise SystemExit(f"no tab named {wanted!r} in the file; its tabs are: {', '.join(names)}")


def _blank(v):
    return v is None or (isinstance(v, float) and pd.isna(v)) or str(v).strip() in ("", "nan", "NaT", "None")


def to_day(v):
    """A date from a date cell or from text, or None."""
    if _blank(v):
        return None
    if isinstance(v, (datetime, date, pd.Timestamp)):
        return pd.Timestamp(v).date()
    s = str(v).strip()
    for f in DATE_FORMATS:
        try:
            return datetime.strptime(s, f).date()
        except ValueError:
            continue
    return None


def to_rupees(v):
    """Whole rupees from a number or from text such as '2,107,000' or '₹ 1,996,000'; None if blank or not a number."""
    if _blank(v):
        return None
    if isinstance(v, (int, float)):
        return int(round(v))
    s = re.sub(r"[,₹\s]", "", str(v))
    try:
        return int(round(float(s)))
    except ValueError:
        return None


def parse_daily(path, tab="Target Sheet"):
    """The daily targets of one tab of an .xlsx file. Returns (DataFrame, report)."""
    names = pd.ExcelFile(path).sheet_names
    name = find_tab(names, tab)
    raw = pd.read_excel(path, sheet_name=name, dtype=object)
    found = {}
    for c in raw.columns:
        k = _key(c)
        if k in COLS and k not in found:
            found[k] = c
    missing = [COLS[k] for k in COLS if k not in found]
    if missing:
        raise SystemExit(f"tab {name!r}: missing column(s) {', '.join(missing)}")
    days, bad, dups = {}, 0, 0
    for _, r in raw.iterrows():
        cell = r[found["date"]]
        d = to_day(cell)
        if d is None:
            if not _blank(cell):
                bad += 1
            continue
        if d in days:
            dups += 1
        days[d] = {"Date": d.isoformat(), "Total Target": to_rupees(r[found["totaltarget"]]),
                   "Offline Target": to_rupees(r[found["offlinetarget"]]), "Online Target": to_rupees(r[found["onlinetarget"]])}
    df = pd.DataFrame([days[d] for d in sorted(days)], columns=OUT_COLS)
    return df, {"tab": name, "bad_dates": bad, "duplicates": dups}


def write_daily(df, path):
    """The file, gzipped with the same bytes for the same data (no file name or time in the header)."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    text = df.to_csv(index=False).encode("utf-8")
    with open(path, "wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz:
        gz.write(text)


def read_daily(sheet_id, creds, tab="Target Sheet"):
    """The daily targets from the Google Sheet, through Google Drive."""
    data, name = download_sheet(sheet_id, creds)
    fd, path = tempfile.mkstemp(suffix=".xlsx")
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)
    try:
        df, report = parse_daily(path, tab)
    finally:
        os.remove(path)
    return df, name, report


def main(argv=None):
    ap = argparse.ArgumentParser(description="Daily target: the company's target for each day, from the Target Sheet tab.")
    ap.add_argument("--gsheet", required=True, help="the TGT vs ACHD file id in Google Drive")
    ap.add_argument("--tab", default="Target Sheet")
    ap.add_argument("--out", default="data/daily_target.csv.gz")
    ap.add_argument("--creds", default=os.environ.get("GOOGLE_CREDENTIALS") or "service_account.json")
    a = ap.parse_args(argv)
    df, name, rep = read_daily(a.gsheet, a.creds, a.tab)
    if df.empty:
        raise SystemExit(f"no day with a date in the tab {rep['tab']!r}; nothing written")
    write_daily(df, a.out)
    print(f"daily target: {len(df)} days, {df['Date'].iloc[0]} to {df['Date'].iloc[-1]}, tab {rep['tab']!r}; "
          f"skipped {rep['bad_dates']} row(s) with a date that is not a date; replaced {rep['duplicates']} repeated day(s) -> {a.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
