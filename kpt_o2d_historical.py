#!/usr/bin/env python3
"""
KPT and O2D, historical: the calculation of itemkpt_o2d.py, run over a date range.

Kept the same as the daily script:
  - stores: the COCO stores in the Help Sheet
  - the sales API: /v1/sales/page, one request per store per day (params: branch, day)
  - KPT (Mins) = order ready time - order time (invoiceDate), clipped at 0
  - O2D (Mins) = modifiedDate - order time (invoiceDate), clipped at 0
  - item level: one row per item in each order, with the item category and short name

Changed:
  - Source: each channel gets its Source Group from the Region_Help_Sheet of POS_Master_Dashboard (the Channel and Source
    Group columns), written next to the channel. A channel that is not in that sheet is kept with Source "Unmapped"
    and listed in the log.
  - In Store is left out by Source = "In Store" (the Help Sheet decides, not the channel name). Every other source is kept.
  - a date range instead of yesterday. Days are fetched in parallel, and each day is saved to --cache, so a run that stops
    can carry on. Cache files carry the version (v2), so days fetched with the old channel-name rule are not reused.

Output: one gzipped CSV, one row per item per order, with the columns:
  invoiceDay, branchCode, Store Name, Region, AM Name, Channel, Source, invoiceNumber, item_categoryName, item_shortName,
  Order Time, Order Ready Time, Delivery Time, KPT (Mins), O2D (Mins)
A day in which any store failed is not saved to the cache, so the next run fetches it again. The failures are written to
<out>.failures.txt and the exit code is 1.

    python kpt_o2d_historical.py --start 2026-04-01 --end 2026-12-15 --out data/kpt_o2d_history.csv.gz --cache data/kpt_o2d_days

Environment (the same secrets as the daily script): API_KEY, SECRET_KEY, GOOGLE_CREDENTIALS.
"""
import argparse
import gzip
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta

import pandas as pd
import requests

try:
    import jwt
except ImportError:  # needed only when the API is called
    jwt = None

SALES_URL = "https://api.ristaapps.com/v1/sales/page"
HELP_SHEET_ID = "19z6KkVBFoLC33_wcNqVhDLyQEC2dDQ8YQE0gE38BhVg"
HELP_TAB = "Help Sheet"
POS_SHEET_ID = "1g4vuRZPy7qsUvDzF5yYM60VKWTL2r0VSDvtvNl06hiY"       # POS_Master_Dashboard
CHANNEL_TAB = "Region_Help_Sheet"
SHEET_SCOPES = ["https://www.googleapis.com/auth/spreadsheets", "https://www.googleapis.com/auth/drive"]

CACHE_VERSION = "v2"
IN_STORE = "in store"
UNMAPPED = "Unmapped"

DAY_COLS = ["invoiceDay", "branchCode", "Channel", "Source", "invoiceNumber", "item_categoryName", "item_shortName",
            "Order Time", "Order Ready Time", "Delivery Time", "KPT (Mins)", "O2D (Mins)"]
FINAL_COLS = ["invoiceDay", "branchCode", "Store Name", "Region", "AM Name", "Channel", "Source", "invoiceNumber",
              "item_categoryName", "item_shortName", "Order Time", "Order Ready Time", "Delivery Time", "KPT (Mins)", "O2D (Mins)"]
RETRY_STATUS = {429, 500, 502, 503, 504}   # retried with a wait; any other error status is not retried


class FetchError(Exception):
    pass


# =========================================================
# AUTH (the same as the daily script)
# =========================================================

def get_token():
    if jwt is None:
        raise RuntimeError("PyJWT is not installed")
    return jwt.encode({"iss": os.environ.get("API_KEY", ""), "iat": int(time.time())},
                      os.environ.get("SECRET_KEY", ""), algorithm="HS256")


def headers():
    return {"x-api-key": os.environ.get("API_KEY", ""), "x-api-token": get_token(), "content-type": "application/json"}


# =========================================================
# STORES (the Help Sheet, COCO only, as in the daily script)
# =========================================================

def coco_branches(help_rows):
    """The COCO stores from the Help Sheet rows (the first row is the header). Returns branchCode, Store Name, Region, AM Name."""
    if not help_rows:
        raise ValueError("Help Sheet is empty")
    headers_raw, safe = [str(h).strip() for h in help_rows[0]], []
    for i, h in enumerate(headers_raw):
        if h == "":
            h = f"blank_col_{i}"
        if h in safe:
            h = f"{h}_{i}"
        safe.append(h)
    n = len(safe)
    body = [(list(r) + [""] * n)[:n] for r in help_rows[1:]]
    df = pd.DataFrame(body, columns=safe)
    df.columns = [str(c).strip().lower().replace(" ", "") for c in df.columns]
    for need in ("ownership", "branchcode", "storename", "region", "amname"):
        if need not in df.columns:
            raise ValueError(f"Help Sheet column missing: {need}")
    df = df[df["ownership"].astype(str).str.upper().str.strip() == "COCO"].copy()
    df = df.rename(columns={"branchcode": "branchCode", "storename": "Store Name", "region": "Region", "amname": "AM Name"})
    df["branchCode"] = df["branchCode"].astype(str).str.strip()
    df = df[~df["branchCode"].isin(["", "nan", "None"])]
    return df[["branchCode", "Store Name", "Region", "AM Name"]].drop_duplicates("branchCode").reset_index(drop=True)


def load_help_sheet():
    import gspread
    from google.oauth2.service_account import Credentials
    creds = Credentials.from_service_account_info(json.loads(os.environ["GOOGLE_CREDENTIALS"]), scopes=SHEET_SCOPES)
    rows = gspread.authorize(creds).open_by_key(HELP_SHEET_ID).worksheet(HELP_TAB).get()
    return coco_branches(rows)


# =========================================================
# SOURCES (Channel -> Source Group, from Region_Help_Sheet)
# =========================================================

def channel_sources(rows):
    """Channel -> Source from the Region_Help_Sheet rows (first row is the header). Returns (dict, channels with two sources)."""
    if not rows:
        raise ValueError("Region_Help_Sheet is empty")
    header = [str(h).strip().lower() for h in rows[0]]
    if "channel" not in header or "source group" not in header:
        raise ValueError("Region_Help_Sheet needs the Channel and Source Group columns")
    ci, si = header.index("channel"), header.index("source group")
    out, conflicts = {}, []
    for row in rows[1:]:
        ch = str(row[ci]).strip() if ci < len(row) else ""
        src = str(row[si]).strip() if si < len(row) else ""
        if not ch or not src:
            continue
        if ch in out:
            if out[ch] != src and ch not in conflicts:
                conflicts.append(ch)
            continue
        out[ch] = src
    return out, conflicts


def load_channel_sources():
    import gspread
    from google.oauth2.service_account import Credentials
    creds = Credentials.from_service_account_info(json.loads(os.environ["GOOGLE_CREDENTIALS"]), scopes=SHEET_SCOPES)
    rows = gspread.authorize(creds).open_by_key(POS_SHEET_ID).worksheet(CHANNEL_TAB).get_all_values()
    return channel_sources(rows)


# =========================================================
# FETCH (one store, one day; a day is all its stores)
# =========================================================

def fetch_branch_day(branch, day, get=requests.get, make_headers=headers, sleep=time.sleep, retries=4):
    last = ""
    for attempt in range(retries + 1):
        try:
            r = get(SALES_URL, headers=make_headers(), params={"branch": branch, "day": day}, timeout=120)
        except requests.RequestException as e:
            last = f"network error: {e}"
        else:
            if r.status_code == 200:
                data = (r.json() or {}).get("data") or []
                return pd.json_normalize(data) if data else pd.DataFrame()
            if r.status_code not in RETRY_STATUS:
                raise FetchError(f"{branch} {day}: HTTP {r.status_code}")
            last = f"HTTP {r.status_code}"
        if attempt < retries:
            sleep(min(60, 2 ** (attempt + 1)))
    raise FetchError(f"{branch} {day}: {last} after {retries + 1} tries")


def fetch_day(day, branches, workers=8, get=requests.get, make_headers=headers, sleep=time.sleep):
    """All the stores of one day. Returns (raw rows, failures)."""
    frames, failures = [], []
    with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
        futures = {ex.submit(fetch_branch_day, b, day, get, make_headers, sleep): b for b in branches}
        for f in as_completed(futures):
            b = futures[f]
            try:
                df = f.result()
            except FetchError as e:
                failures.append(str(e))
                continue
            if not df.empty:
                if "branchCode" not in df.columns:
                    df["branchCode"] = b
                frames.append(df)
    raw = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    return raw, failures


# =========================================================
# PROCESS (the same columns and formulas as the daily script)
# =========================================================

def empty_rows():
    return pd.DataFrame(columns=DAY_COLS)


def explode_items(df):
    if "items" not in df.columns:
        return df.reset_index(drop=True)
    df = df.explode("items").reset_index(drop=True)
    item_dicts = [x if isinstance(x, dict) else {} for x in df["items"].tolist()]
    items = pd.json_normalize(item_dicts).add_prefix("item_")
    items.index = df.index
    return pd.concat([df.drop(columns=["items"]), items], axis=1)


def _dt(df, col):
    return pd.to_datetime(df[col], errors="coerce") if col in df.columns else pd.Series(pd.NaT, index=df.index)


def add_kpt_o2d(df):
    df = df.copy()
    order, ready, delivered = _dt(df, "invoiceDate"), _dt(df, "orderReadyTimestamp"), _dt(df, "modifiedDate")
    df["Order Time"], df["Order Ready Time"], df["Delivery Time"] = order, ready, delivered
    df["KPT (Mins)"] = ((ready - order).dt.total_seconds() / 60).clip(lower=0).round(1)
    df["O2D (Mins)"] = ((delivered - order).dt.total_seconds() / 60).clip(lower=0).round(1)
    return df


def process_day(raw, day, sources=None):
    """The item rows of one day, with Source, without In Store.
    Returns (rows, number of rows left out as In Store, channels with no Source)."""
    sources = sources or {}
    if raw is None or raw.empty or "branchCode" not in raw.columns:
        return empty_rows(), 0, []
    df = raw.copy()
    df["branchCode"] = df["branchCode"].astype(str).str.strip()
    if "invoiceDay" in df.columns:
        df = df[df["invoiceDay"].astype(str) == day]
    df = explode_items(df)
    if "Channel" not in df.columns:
        df["Channel"] = df["channel"] if "channel" in df.columns else ""
    if df.empty:
        return empty_rows(), 0, []
    df["Channel"] = df["Channel"].astype(str).str.strip()
    df["Source"] = df["Channel"].map(lambda c: sources.get(c, UNMAPPED))
    unmapped = sorted(df.loc[df["Source"] == UNMAPPED, "Channel"].unique().tolist())
    in_store = df["Source"].str.strip().str.lower() == IN_STORE
    excluded = int(in_store.sum())
    df = df[~in_store]
    df = add_kpt_o2d(df)
    df = df[df["KPT (Mins)"].notna()].copy()
    df["invoiceDay"] = day
    for c in DAY_COLS:
        if c not in df.columns:
            df[c] = ""
    return df[DAY_COLS].reset_index(drop=True), excluded, unmapped


# =========================================================
# FILES
# =========================================================

def write_csv_gz(df, path):
    """Gzipped CSV with the same bytes for the same data (no file name or time in the header)."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    data = df.to_csv(index=False).encode("utf-8")
    with open(path, "wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz:
        gz.write(data)


def load_or_fetch_day(day, branches, cache_dir, sources, workers=8, get=requests.get, make_headers=headers, sleep=time.sleep):
    """Returns (rows, failures, from_cache, in_store_excluded, unmapped channels). A day with a failed store is not cached."""
    path = os.path.join(cache_dir, f"{day}.{CACHE_VERSION}.csv.gz")
    if os.path.exists(path):
        return pd.read_csv(path, dtype=str, keep_default_na=False), [], True, 0, []
    raw, failures = fetch_day(day, branches, workers, get, make_headers, sleep)
    rows, excluded, unmapped = process_day(raw, day, sources)
    if not failures:
        write_csv_gz(rows, path)
    return rows, failures, False, excluded, unmapped


# =========================================================
# MAIN
# =========================================================

def main(argv=None):
    ap = argparse.ArgumentParser(description="KPT and O2D over a date range: COCO stores, all sources except In Store.")
    ap.add_argument("--start", required=True, help="first day, YYYY-MM-DD")
    ap.add_argument("--end", default=None, help="last day, YYYY-MM-DD (default: yesterday)")
    ap.add_argument("--out", default="data/kpt_o2d_history.csv.gz")
    ap.add_argument("--cache", default="data/kpt_o2d_days", help="one file per day, so a stopped run can carry on")
    ap.add_argument("--workers", type=int, default=8, help="stores fetched at the same time")
    a = ap.parse_args(argv)
    start = datetime.strptime(a.start, "%Y-%m-%d").date()
    end = datetime.strptime(a.end, "%Y-%m-%d").date() if a.end else date.today() - timedelta(days=1)
    if start > end:
        ap.error("start is after end")
    for k in ("API_KEY", "SECRET_KEY", "GOOGLE_CREDENTIALS"):
        if not os.environ.get(k):
            ap.error(f"{k} is not set")

    stores = load_help_sheet()
    branches = stores["branchCode"].tolist()
    sources, conflicts = load_channel_sources()
    for ch in conflicts:
        print(f"warning: channel {ch!r} has two source groups in Region_Help_Sheet; the first is used")
    print(f"COCO stores: {len(branches)}. Channels with a Source: {len(sources)}. Days: {start} to {end}. In Store is left out.")

    parts, failures, unmapped_all, cached_days = [], [], set(), 0
    day = start
    while day <= end:
        key = day.isoformat()
        rows, fails, cached, excluded, unmapped = load_or_fetch_day(key, branches, a.cache, sources, a.workers)
        cached_days += int(cached)
        unmapped_all.update(unmapped)
        failures += [f"{key}: {f}" for f in fails]
        parts.append(rows)
        note = " (from the cache)" if cached else f", {excluded} In Store rows left out"
        status = f" - {len(fails)} store(s) failed" if fails else ""
        print(f"{key}: {len(rows)} item rows{note}{status}")
        day += timedelta(days=1)

    final = pd.concat(parts, ignore_index=True) if parts else empty_rows()
    final = final.merge(stores, on="branchCode", how="left")
    final = final.reindex(columns=FINAL_COLS)
    write_csv_gz(final, a.out)
    print(f"Saved {len(final)} item rows for {start} to {end} -> {a.out}  ({cached_days} day(s) from the cache)")
    if len(final):
        print(final["Source"].astype(str).value_counts().to_string())
    if unmapped_all:
        print("Channels with no Source in Region_Help_Sheet (kept as Unmapped): " + ", ".join(sorted(unmapped_all)))

    if failures:
        with open(a.out + ".failures.txt", "w", encoding="utf-8") as fh:
            fh.write("\n".join(failures) + "\n")
        print(f"{len(failures)} store-day(s) failed. Run the same command again: the days already done are kept.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
