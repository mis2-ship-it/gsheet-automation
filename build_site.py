"""
Build the data files for the Frozen Bottle sales and ratings dashboard.

Inputs (CSV files, optional except --history):
  --history     historical sales file (same columns as historical_sales.csv.gz)
  --new         completed days after the history, daily rows (data/new_sales.csv.gz)
  --new-hourly  hourly rows for the last 14 business days (data/new_hourly.csv.gz)
  --live        hourly rows for today's business day (data/live_sales.csv)
                live_meta.json beside it gives the business day and the time of the pull
  --ratings     Swiggy / Zomato / Google review rows (data/ratings.csv)

Outputs (in --out, normally site/data):
  manifest.json          dimensions, store list, days, flags
  rollup.json.gz         all stores together, daily (store column is 0)
  stores/<i>.json.gz     one file per store, daily
  aov_buckets.json.gz    orders by AOV band
  disc_buckets.json.gz   orders by discount band
  hourly.json.gz         hourly rows: the last 14 business days and today
  ratings.json.gz        ratings rows (when --ratings is given)
  products.json.gz       monthly item and category rows (Swiggy and Zomato)
  comments.json.gz       recent customer comments by platform, star and month

Daily row:   [day, store, brand, store_type, region, source, session, net_paise, gross_paise, discount_paise, orders]
Hourly row:  [day, store, brand, store_type, region, source, session, hour, net_paise, gross_paise, discount_paise, orders]
Ratings row: [day, store, brand, store_type, region, platform, rated_orders, rating_sum_x100, orders]
Day 0 is 2025-01-01. Hour 0 is 9 AM.
"""
import argparse
import gzip
import json
import os
from datetime import datetime, timezone

import numpy as np
import pandas as pd

BASE = pd.Timestamp("2025-01-01")
BRAND_ORDER = ["Frozen Bottle", "Madno", "Boba Bar", "Lubov"]
SOURCE_ORDER = ["In Store", "Swiggy", "Zomato", "Others", "Ownly"]
SESSION_ORDER = ["Breakfast", "Lunch", "Snacks", "Dinner", "Post Dinner", "Not tagged"]
# Late Night and Closing in the history are the same session as Post Dinner in the live script.
SESSION_ALIASES = {"Late Night": "Post Dinner", "Closing": "Post Dinner"}
TYPE_ORDER = ["COCO", "FOFO", "Unmapped"]
PLATFORMS = ["Swiggy", "Zomato", "Google"]
AOV_LABELS = ["0-100", "100-200", "200-300", "300-400", "400-500", "500-600", "600-900", ">900"]
AOV_EDGES = [100, 200, 300, 400, 500, 600, 900]
DISC_LABELS = ["0%", "1%-10%", "10%-20%", "20%-30%", "30%-40%", "40%-50%", "50%-60%",
               "60%-70%", "70%-80%", "80%-90%", "90%-100%"]
DISC_EDGES = [10, 20, 30, 40, 50, 60, 70, 80, 90, 100]


def json_safe(o):
    """The data with NaN and infinity written as null. Browsers cannot read NaN, so a file with it fails to load in the page."""
    if isinstance(o, float):
        return None if (o != o or o in (float("inf"), float("-inf"))) else o
    if isinstance(o, dict):
        return {k: json_safe(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [json_safe(v) for v in o]
    return o

def ordered(present, preferred):
    """Preferred order first, then any unexpected values alphabetically."""
    present = set(present)
    return [p for p in preferred if p in present] + sorted(v for v in present if v not in preferred)


def parse_sales_dates(values):
    """
    Dates in the sales files, in two formats:
      2026-10-31  ISO: the history up to October, and the daily feed
      01-11-2026  day first: the monthly files (November is in the history this way)
    Each value is read with its own format, so 01-11-2026 is 1 November, not 11 January.
    A date in neither format is reported and its row is left out.
    """
    text = values.astype(str).str.strip()
    is_iso = text.str.match(r"^\d{4}-\d{2}-\d{2}$")
    iso = pd.to_datetime(text.where(is_iso), format="%Y-%m-%d", errors="coerce")
    dmy = pd.to_datetime(text.where(~is_iso), format="%d-%m-%Y", errors="coerce")
    parsed = iso.fillna(dmy)
    unreadable = parsed.isna() & values.notna()
    if unreadable.any():
        examples = sorted(set(values[unreadable].astype(str)))[:5]
        print(f"WARNING: {int(unreadable.sum())} sales rows have a date in neither format and are left out. Examples: {examples}")
    return parsed


def clean_sales(df):
    df = df.copy()
    df["Date"] = parse_sales_dates(df["Date"])
    df = df.dropna(subset=["Date"])
    df["Branch"] = df["Branch"].astype(str).str.strip()
    df["Brand Name"] = df["Brand Name"].astype(str).str.strip()
    df = df.dropna(subset=["Brand Name", "Source"])
    df = df[df["Brand Name"].isin(BRAND_ORDER)]
    df["Source"] = df["Source"].astype(str).str.strip()
    df["Session"] = df["Session"].fillna("Not tagged").astype(str).str.strip()
    df["Session"] = df["Session"].replace(SESSION_ALIASES)
    df["Store Type"] = df["Store Type"].fillna("Unmapped").astype(str).str.strip()
    df["Region"] = df["Region"].fillna("Unmapped").astype(str).str.strip()
    df["Discount"] = pd.to_numeric(df["Discount"], errors="coerce").fillna(0).abs()   # Rista sends discounts as negatives
    for c in ["Net Sales", "Gross Sales", "Discount", "Orders"]:
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0)
    return df


def clean_hourly(df):
    df = clean_sales(df)
    df["Hour"] = pd.to_numeric(df["Hour"], errors="coerce").fillna(0).astype(int)
    return df


def read_if_present(path):
    if path and os.path.exists(path) and os.path.getsize(path) > 0:
        df = pd.read_csv(path, compression="infer", low_memory=False)
        return df if not df.empty else None
    return None


ISSUE_ORDER = ["quantity", "quality", "packing", "melt", "wrong", "missing"]


def issue_index(text):
    """Map a Comments Group value to one of the six hygiene issues (0-5), or -1 for other issues."""
    t = str(text).lower()
    for i, key in enumerate(ISSUE_ORDER):
        if key in t:
            return i
    if "ice" in t:
        return 3
    if "pack" in t:
        return 2
    return -1


def make_icons(site_dir):
    """Draw the home-screen icons, so only text files need uploading. Needs Pillow."""
    try:
        from PIL import Image, ImageDraw
    except ImportError:
        print("Pillow not installed: skipping app icons")
        return
    teal = (45, 106, 110)
    for name, size in [("icon-192.png", 192), ("icon-512.png", 512), ("apple-touch-icon.png", 180)]:
        img = Image.new("RGB", (size, size), teal)
        draw = ImageDraw.Draw(img)
        left, right, base = 0.27 * size, 0.73 * size, 0.70 * size
        w = (right - left) / 5
        bars = zip([0.20, 0.32, 0.44], [(191, 227, 224), (255, 255, 255), (191, 227, 224)])
        for i, (h, colour) in enumerate(bars):
            x0 = left + i * (w * 1.67)
            x1 = x0 + w * 1.2
            top = base - h * size * 1.05
            draw.rounded_rectangle([x0, top, x1, base], radius=int(size * 0.03), fill=colour)
        img.save(os.path.join(site_dir, name), "PNG")


KPT_BRAND_ALIASES = {"Lubov- Patisserie": "Lubov", "Lubov - Patisserie": "Lubov", "Lubov-Patisserie": "Lubov"}


def _clean(text):
    return " ".join(str(text).split())


def kpt_payload(path, keep, access=None):
    """Order timings from sync_kpt.py for the KPT and O2D tab. keep = store names this login may see (None = all)."""
    if not path or not os.path.exists(path) or os.path.getsize(path) == 0:
        return None
    k = pd.read_csv(path, dtype=str, keep_default_na=False)
    if k.empty:
        return None
    k["store"] = k["store"].map(_clean)
    if keep is not None:
        k = k[k["store"].isin(keep)]
    k["brand"] = k["brand"].map(_clean).replace(KPT_BRAND_ALIASES)
    k = k[k["brand"].isin(BRAND_ORDER)]
    k["session"] = k["session"].map(_clean).replace(SESSION_ALIASES)
    k["region"] = k["region"].map(_clean)
    k["channel"] = k["channel"].map(_clean)
    k["day_ts"] = pd.to_datetime(k["day"], errors="coerce")
    k["kpt"] = pd.to_numeric(k["kpt_min"], errors="coerce")
    k["o2d"] = pd.to_numeric(k["o2d_min"], errors="coerce")
    k = k.dropna(subset=["day_ts", "kpt"])
    if k.empty:
        return None
    stores = sorted(k["store"].unique())
    regions = ordered(k["region"].unique(), ["KA", "TN", "MH", "ROI", "AP & TL", "Kerela"])
    sources = ordered(k["channel"].unique(), ["Swiggy", "Zomato"])
    sessions = ordered(k["session"].unique(), SESSION_ORDER)
    brands = [b for b in BRAND_ORDER if b in set(k["brand"])]
    si = {v: i for i, v in enumerate(stores)}
    ri = {v: i for i, v in enumerate(regions)}
    bi = {v: i for i, v in enumerate(brands)}
    so = {v: i for i, v in enumerate(sources)}
    se = {v: i for i, v in enumerate(sessions)}
    d = (k["day_ts"] - BASE).dt.days.values
    kpt10 = np.round(k["kpt"].values * 10).astype(int)
    o2d10 = np.where(k["o2d"].notna().values, np.round(k["o2d"].fillna(0).values * 10), -1).astype(int)
    rows = np.column_stack([
        d, k["store"].map(si).values, k["brand"].map(bi).values, k["region"].map(ri).values,
        k["channel"].map(so).values, k["session"].map(se).values, kpt10, o2d10]).tolist()
    return {"stores": stores, "brands": brands, "regions": regions, "sources": sources, "sessions": sessions,
            "lastDay": int(d.max()), "rows": rows, "storeAm": build_am_index(access, stores)[1]}


def build_am_index(path, stores):
    """Area manager for each store, from the User Access tab (AM Name). Index 0 is 'Unassigned'."""
    store_am = {}
    if path and os.path.exists(path) and os.path.getsize(path) > 0:
        a = pd.read_csv(path, dtype=str, keep_default_na=False)
        if "AM Name" in a.columns and "Store Name" in a.columns:
            for s_, n_ in zip(a["Store Name"].map(_clean), a["AM Name"].map(_clean)):
                if s_ and n_ and s_ not in store_am:
                    store_am[s_] = n_
    ams = ["Unassigned"] + sorted(set(store_am.values()))
    ai = {n: i for i, n in enumerate(ams)}
    idx = [ai.get(store_am.get(_clean(s_), ""), 0) for s_ in stores]
    return ams, idx


BASE_DAY = pd.Timestamp("2025-01-01")
DISC_SESSIONS = ["Breakfast", "Lunch", "Snacks", "Dinner", "Post Dinner", "Not tagged"]
AGG = dict(inv=("invoiceNumber", "nunique"), qty=("qty", "sum"), gross=("gross", "sum"),
           disc=("disc", "sum"), net=("net", "sum"))


def discount_payload(path, stores):
    """Discount Code tab data, from data/discount_rows.csv (see sync_discounts.py).
    Rows group by day, brand, region, source, session and discount label; invoice counts are unique
    invoice numbers in each group. Money is stored in paise, as in the sales files."""
    if not path or not os.path.exists(path) or os.path.getsize(path) == 0:
        return None
    d = pd.read_csv(path, dtype=str, keep_default_na=False)
    d = d[d["store"].isin(set(stores))].copy()
    if d.empty:
        return None
    for c in ["qty", "gross", "disc", "net"]:
        d[c] = pd.to_numeric(d[c], errors="coerce").fillna(0.0)
    d["disc"] = d["disc"].abs()
    d["dayi"] = (pd.to_datetime(d["day"]) - BASE_DAY).dt.days
    d["item"] = d["item"].str.strip()
    d["category"] = d["category"].str.strip()
    brands = sorted(d["brand"].unique())
    regions = sorted(d["region"].unique())
    sources = sorted(d["source"].unique())
    present = set(d["session"])
    sessions = [x for x in DISC_SESSIONS if x in present] + sorted(present - set(DISC_SESSIONS))
    labels = sorted(d["label"].unique())
    cats = sorted(d["category"].unique())
    item_cat = d.groupby("item")["category"].first()
    items = sorted(item_cat.index)
    cat_index = {c: i for i, c in enumerate(cats)}
    d["b"] = d["brand"].map({v: i for i, v in enumerate(brands)})
    d["r"] = d["region"].map({v: i for i, v in enumerate(regions)})
    d["s"] = d["source"].map({v: i for i, v in enumerate(sources)})
    d["ss"] = d["session"].map({v: i for i, v in enumerate(sessions)})
    d["l"] = d["label"].map({v: i for i, v in enumerate(labels)})
    d["i"] = d["item"].map({v: i for i, v in enumerate(items)})
    g1 = d.groupby(["dayi", "b", "r", "s", "ss", "l"]).agg(**AGG).reset_index()
    g2 = d.groupby(["dayi", "b", "r", "s", "ss", "l", "i"]).agg(**AGG).reset_index()

    def money(v):
        return int(round(v * 100))
    rows = [[int(x.dayi), int(x.b), int(x.r), int(x.s), int(x.ss), int(x.l), int(x.inv), int(round(x.qty)),
             money(x.gross), money(x.disc), money(x.net)] for x in g1.itertuples(index=False)]
    irows = [[int(x.dayi), int(x.b), int(x.r), int(x.s), int(x.ss), int(x.l), int(x.i), int(x.inv), int(round(x.qty)),
              money(x.gross), money(x.disc), money(x.net)] for x in g2.itertuples(index=False)]
    return {"brands": brands, "regions": regions, "sources": sources, "sessions": sessions,
            "labels": labels, "cats": cats, "items": [[it, cat_index[item_cat[it]]] for it in items],
            "rows": rows, "irows": irows}


CAMPAIGN_DATE_FORMATS = ["%Y-%m-%d", "%d-%m-%Y", "%d-%b-%y", "%d-%b-%Y", "%d/%m/%Y", "%d/%m/%y"]


def campaign_payload(path):
    """Offline campaign days from data/campaign_days.csv.
    Accepts Date or Business Date, and Campaign or Discount Code. Month is checked against the date if present.
    Returns {"names": [...], "days": [[day, name_index], ...]}, or None when there is no file."""
    if not path or not os.path.exists(path) or os.path.getsize(path) == 0:
        return None
    c = pd.read_csv(path, dtype=str, keep_default_na=False)
    date_col = next((x for x in ["Date", "Business Date"] if x in c.columns), None)
    if date_col is None:
        raise SystemExit(f"{path}: needs a Date or Business Date column")
    text = c[date_col].str.strip()
    parsed = pd.Series(pd.NaT, index=c.index)
    for fmt in CAMPAIGN_DATE_FORMATS:
        todo = parsed.isna()
        parsed[todo] = pd.to_datetime(text[todo], format=fmt, errors="coerce")
    bad = (text != "") & parsed.isna()
    if bad.any():
        print(f"Warning: {int(bad.sum())} campaign date(s) could not be read and were left out: "
              f"{sorted(set(text[bad]))[:5]}")
    keep = parsed.notna().values
    if "Month" in c.columns:
        mon = pd.to_datetime(c["Month"].str.strip(), format="%b-%y", errors="coerce")
        mism = keep & mon.notna().values & \
            ((mon.dt.year.values != parsed.dt.year.values) | (mon.dt.month.values != parsed.dt.month.values))
        if mism.any():
            print(f"Warning: {int(mism.sum())} row(s) where the Month label does not match the date: "
                  f"{sorted(set(c.loc[mism, 'Month']))[:5]}")
    name_col = next((x for x in ["Campaign", "Discount Code"] if x in c.columns), None)
    if name_col:
        label = c[name_col].str.strip().replace("", "Offline campaign")
    else:
        label = pd.Series("Offline campaign", index=c.index)
    days = sorted({(int((parsed[i] - BASE).days), label[i]) for i in c.index[keep]})
    names = sorted({n for _, n in days})
    idx = {n: i for i, n in enumerate(names)}
    return {"names": names, "days": [[d, idx[n]] for d, n in days]}


def clean_store_names(series, label):
    """Store names as text. A blank or missing cell (NaN) is grouped as 'Unassigned' and counted in the log, so the store
    list never mixes a missing value with names. A missing value there made sorted() fail."""
    text = series.map(lambda v: "" if pd.isna(v) else str(v).strip())
    blank = (text == "") | (text.str.lower() == "nan")
    if blank.any():
        print(f"Warning: {label}: {int(blank.sum())} row(s) have no store name; they are grouped as 'Unassigned'.")
    return text.mask(blank, "Unassigned")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--history", required=True)
    ap.add_argument("--new")
    ap.add_argument("--new-hourly")
    ap.add_argument("--live")
    ap.add_argument("--ratings")
    ap.add_argument("--kpt")
    ap.add_argument("--access")
    ap.add_argument("--discounts")
    ap.add_argument("--campaigns", default="data/campaign_days.csv", help="offline campaign days CSV (Date, Campaign)")
    ap.add_argument("--out", default="site/data")
    ap.add_argument("--only-stores", help="JSON file with a list of store names: build only those stores")
    ap.add_argument("--icons-dir", default="site")
    args = ap.parse_args()

    os.makedirs(os.path.join(args.out, "stores"), exist_ok=True)

    # Daily sales: history, then the completed days after it.
    sales = clean_sales(pd.read_csv(args.history, compression="infer", low_memory=False))
    new_raw = read_if_present(args.new)
    if new_raw is not None:
        new = clean_sales(new_raw)
        cut = new["Date"].min()
        sales = pd.concat([sales[sales["Date"] < cut], new], ignore_index=True)

    # Hourly sales: the last 14 business days, and today so far.
    nh_raw = read_if_present(args.new_hourly)
    nh = clean_hourly(nh_raw) if nh_raw is not None else None
    lh_raw = read_if_present(args.live)
    lh = clean_hourly(lh_raw) if lh_raw is not None else None
    live_meta = None
    if args.live:
        meta_path = os.path.join(os.path.dirname(args.live) or ".", "live_meta.json")
        if os.path.exists(meta_path):
            with open(meta_path, encoding="utf-8") as f:
                live_meta = json.load(f)

    ratings = None
    rat_raw = read_if_present(args.ratings)
    if rat_raw is not None:
        ratings = rat_raw
        ratings["Date"] = pd.to_datetime(ratings["Date"])
        ratings["Store Name"] = clean_store_names(ratings["Store Name"], "ratings")
        ratings["Brand Name"] = ratings["Brand Name"].astype(str).str.strip()
        ratings["Store Type"] = ratings["Store Type"].fillna("Unmapped").astype(str).str.strip()
        ratings["Region"] = ratings["Region"].fillna("Unmapped").astype(str).str.strip()
        ratings = ratings[ratings["Brand Name"].isin(BRAND_ORDER)]
        if ratings.empty:
            ratings = None

    # One login's view (see build_groups.py): keep only the stores in the list.
    if args.only_stores:
        keep = set(json.load(open(args.only_stores, encoding="utf-8")))
        sales = sales[sales["Branch"].isin(keep)].copy()
        if nh is not None:
            nh = nh[nh["Branch"].isin(keep)].copy()
            nh = nh if not nh.empty else None
        if lh is not None:
            lh = lh[lh["Branch"].isin(keep)].copy()
            lh = lh if not lh.empty else None
        if ratings is not None:
            ratings = ratings[ratings["Store Name"].isin(keep)].copy()
            ratings = ratings if not ratings.empty else None

    hourly_frames = [f for f in [nh, lh] if f is not None]
    for f in [sales] + hourly_frames:
        f["Store"] = clean_store_names(f["Branch"], "sales" if f is sales else "hourly")

    # Store master: the latest real store type and region seen for each store.
    known = sales[sales["Store Type"] != "Unmapped"].sort_values("Date").groupby("Store").last()
    names = set(sales["Store"])
    for f in hourly_frames:
        names |= set(f["Store"])
    if ratings is not None:
        names |= set(ratings["Store Name"])
    store_attr = {}
    for name in names:
        if name in known.index:
            store_attr[name] = (known.loc[name, "Store Type"], known.loc[name, "Region"])
        else:
            store_attr[name] = ("Unmapped", "Unmapped")
    stores = sorted(store_attr)
    sidx = {s: i for i, s in enumerate(stores)}

    every = [sales] + hourly_frames
    brands = ordered([b for f in every for b in f["Brand Name"]] + (list(ratings["Brand Name"]) if ratings is not None else []), BRAND_ORDER)
    bidx = {b: i for i, b in enumerate(brands)}
    types = ordered([a[0] for a in store_attr.values()] + [t for f in every for t in f["Store Type"]], TYPE_ORDER)
    tidx = {t: i for i, t in enumerate(types)}
    regions = ordered([a[1] for a in store_attr.values()] + [r for f in every for r in f["Region"]],
                      ["KA", "TN", "MH", "ROI", "AP & TL", "Kerela", "Unmapped"])
    ridx = {r: i for i, r in enumerate(regions)}
    sources = ordered([s for f in every for s in f["Source"]], SOURCE_ORDER)
    soidx = {s: i for i, s in enumerate(sources)}
    sessions = ordered([s for f in every for s in f["Session"]], SESSION_ORDER)
    sesidx = {s: i for i, s in enumerate(sessions)}

    def common(df):
        return {
            "d": (df["Date"] - BASE).dt.days,
            "st": df["Store"].map(sidx),
            "b": df["Brand Name"].map(bidx),
            "t": df["Store Type"].map(tidx),
            "r": df["Region"].map(ridx),
            "s": df["Source"].map(soidx),
            "ses": df["Session"].map(sesidx),
            "net": (df["Net Sales"] * 100).round().astype("int64"),
            "gross": (df["Gross Sales"] * 100).round().astype("int64"),
            "disc": (df["Discount"] * 100).round().astype("int64"),
            "orders": df["Orders"].round().astype("int64"),
        }

    def daily_rows(df):
        t = pd.DataFrame(common(df))
        keys = ["d", "st", "b", "t", "r", "s", "ses"]
        t = t.groupby(keys, as_index=False).sum()
        return t[keys + ["net", "gross", "disc", "orders"]]

    def hourly_rows(df):
        t = pd.DataFrame(common(df))
        t["h"] = df["Hour"].values
        keys = ["d", "st", "b", "t", "r", "s", "ses", "h"]
        t = t.groupby(keys, as_index=False).sum()
        return t[keys + ["net", "gross", "disc", "orders"]]

    def dump(path, obj):
        raw = json.dumps(json_safe(obj), separators=(",", ":"), allow_nan=False).encode("utf-8")
        with gzip.open(path, "wb", compresslevel=9) as f:
            f.write(raw)

    # Daily files. The rollup's second column is the area manager (0 = Unassigned), so the sales tabs can split by AM.
    ams, store_am_idx = build_am_index(args.access, stores)
    all_rows = daily_rows(sales)
    am_src = all_rows.copy()
    am_src["am"] = np.array(store_am_idx, dtype="int64")[am_src["st"].values]
    rollup = am_src.drop(columns="st").groupby(["d", "am", "b", "t", "r", "s", "ses"], as_index=False).sum()
    rollup = rollup[["d", "am", "b", "t", "r", "s", "ses", "net", "gross", "disc", "orders"]]
    dump(os.path.join(args.out, "rollup.json.gz"), {"rows": rollup.values.tolist()})

    per_store = 0
    by_store = dict(list(all_rows.groupby("st")))
    for i in range(len(stores)):   # every store gets a file, even if it only appears in hourly or ratings
        grp = by_store.get(i)
        dump(os.path.join(args.out, "stores", f"{i}.json.gz"), {"rows": grp.values.tolist() if grp is not None else []})
        per_store += 1

    # Bucket tables: every original row gets one AOV band and one discount band, as the history file labels them.
    base_cols = ["d", "b", "t", "r", "s"]
    orig = pd.DataFrame({
        "d": (sales["Date"] - BASE).dt.days.values,
        "b": sales["Brand Name"].map(bidx).values,
        "t": sales["Store Type"].map(tidx).values,
        "r": sales["Region"].map(ridx).values,
        "s": sales["Source"].map(soidx).values,
        "net": (sales["Net Sales"] * 100).round().astype("int64").values,
        "gross": (sales["Gross Sales"] * 100).round().astype("int64").values,
        "disc": (sales["Discount"] * 100).round().astype("int64").values,
        "orders": sales["Orders"].round().astype("int64").values,
    })
    rb = orig[orig["orders"] > 0].copy()
    rb["bk"] = np.searchsorted(AOV_EDGES, (rb["net"] / 100 / rb["orders"]).values, side="left")
    aov_out = rb.groupby(base_cols + ["bk"], as_index=False)[["orders", "net"]].sum()
    dump(os.path.join(args.out, "aov_buckets.json.gz"), {"rows": aov_out.values.tolist()})
    rg = orig[orig["gross"] > 0].copy()
    dis = (rg["disc"] / rg["gross"] * 100).values
    rg["bk"] = np.where(dis == 0, 0, np.searchsorted(DISC_EDGES, dis, side="left") + 1)
    disc_out = rg.groupby(base_cols + ["bk"], as_index=False)[["orders", "net"]].sum()
    dump(os.path.join(args.out, "disc_buckets.json.gz"), {"rows": disc_out.values.tolist()})
    store_brands = {int(k): sorted(int(x) for x in v) for k, v in all_rows.groupby("st")["b"].unique().items()}

    # Hourly file: last 14 business days and today.
    hourly_parts = [hourly_rows(f) for f in hourly_frames]
    hourly_all = pd.concat(hourly_parts, ignore_index=True) if hourly_parts else pd.DataFrame()
    hourly_values = hourly_all.values.tolist() if not hourly_all.empty else []
    dump(os.path.join(args.out, "hourly.json.gz"), {"rows": hourly_values})
    stale = os.path.join(args.out, "live.json")
    if os.path.exists(stale):
        os.remove(stale)

    live_day = None
    if live_meta is not None:
        live_day = int((pd.to_datetime(live_meta["business_day"]) - BASE).days)
    elif lh is not None:
        live_day = int((lh["Date"].max() - BASE).days)

    product_counts = {}
    has_ratings = False
    if ratings is not None:
        rt = ratings
        rated_flag = (pd.to_numeric(rt["Rated Orders"], errors="coerce").fillna(0).values > 0) & \
                     (pd.to_numeric(rt["Avg Rating"], errors="coerce").fillna(0).values > 0)
        orders_n = pd.to_numeric(rt["Orders"], errors="coerce").fillna(0).values
        rating = pd.to_numeric(rt["Avg Rating"], errors="coerce").fillna(0).values
        w = np.where(rated_flag, orders_n, 0.0)          # rated orders = Orders Count of rows that have a rating
        star = np.clip(np.round(rating), 1, 5).astype(int)
        comm = rt["Comments Group"].fillna("").astype(str).str.strip().values if "Comments Group" in rt.columns \
            else np.array([""] * len(rt))
        issue = rated_flag & (comm != "")
        cat = np.array([issue_index(c) if c else -1 for c in comm])
        rf = pd.DataFrame({
            "d": (rt["Date"] - BASE).dt.days.values,
            "st": rt["Store Name"].map(sidx).values,
            "b": rt["Brand Name"].map(bidx).values,
            "t": rt["Store Type"].map(tidx).values,
            "r": rt["Region"].map(ridx).values,
            "p": rt["Platform"].map(PLATFORMS.index).values,
            "rated": w.astype("int64"),
            "rsum": np.round(rating * w * 100).astype("int64"),
            "orders": orders_n.round().astype("int64"),
        })
        for k in range(1, 6):
            rf[f"s{k}"] = (w * (star == k)).astype("int64")
        rf["iss"] = (w * issue).astype("int64")
        for j in range(6):
            rf[f"c{j}"] = (w * (issue & (cat == j))).astype("int64")
        keys = ["d", "st", "b", "t", "r", "p"]
        rf = rf.groupby(keys, as_index=False).sum()
        rcols = ["rated", "rsum", "orders", "s1", "s2", "s3", "s4", "s5", "iss", "c0", "c1", "c2", "c3", "c4", "c5"]
        dump(os.path.join(args.out, "ratings.json.gz"), {"rows": rf[keys + rcols].values.tolist()})
        has_ratings = True

        # Product level (monthly): items and categories, by platform, brand and region.
        mon = ((rt["Date"].dt.year - 2025) * 12 + rt["Date"].dt.month - 1).values
        item_txt = rt["Item Name"].fillna("").astype(str).str.strip().values if "Item Name" in rt.columns else np.array([""] * len(rt))
        cat_txt = rt["Category Name"].fillna("").astype(str).str.strip().values if "Category Name" in rt.columns else np.array([""] * len(rt))
        review = rt["Review Text"].fillna("").astype(str).str.replace(r"\s+", " ", regex=True).str.strip().str.slice(0, 220).values \
            if "Review Text" in rt.columns else np.array([""] * len(rt))
        for pname in PLATFORMS:
            on = (rt["Platform"].values == pname)
            product_counts[pname] = {"items": int(np.sum(on & (item_txt != ""))),
                                     "categories": int(np.sum(on & (cat_txt != "")))}
        prod_names, prod_id = [], {}

        def name_id(text):
            if not text:
                return -1
            if text not in prod_id:
                prod_id[text] = len(prod_names)
                prod_names.append(text)
            return prod_id[text]

        base = pd.DataFrame({
            "m": mon, "p": rt["Platform"].map(PLATFORMS.index).values,
            "b": rt["Brand Name"].map(bidx).values, "r": rt["Region"].map(ridx).values,
            "rated": w.astype("int64"), "rsum": np.round(rating * w * 100).astype("int64"),
            "orders": orders_n.round().astype("int64"),
        })
        for k in range(1, 6):
            base[f"s{k}"] = (w * (star == k)).astype("int64")
        prod_rows = []
        for kind, txt in [(0, item_txt), (1, cat_txt)]:
            sub = base.copy()
            sub["n"] = [name_id(t) for t in txt]
            sub = sub[sub["n"] >= 0]
            if sub.empty:
                continue
            g = sub.groupby(["m", "p", "b", "r", "n"], as_index=False).sum()
            g["kind"] = kind
            prod_rows += g[["m", "p", "b", "r", "kind", "n", "rated", "rsum", "orders", "s1", "s2", "s3", "s4", "s5"]].values.tolist()
        dump(os.path.join(args.out, "products.json.gz"), {"names": prod_names, "rows": prod_rows})

        # Customer comments: the 200 most recent with text, per platform, star and month.
        cdf = pd.DataFrame({
            "d": (rt["Date"] - BASE).dt.days.values, "m": mon,
            "p": rt["Platform"].map(PLATFORMS.index).values, "star": star,
            "b": rt["Brand Name"].map(bidx).values, "r": rt["Region"].map(ridx).values,
            "st": rt["Store Name"].map(sidx).values,
            "item": [name_id(t) for t in item_txt], "cat": [name_id(t) for t in cat_txt],
            "text": review,
        })
        cdf = cdf[(review != "") & (rating > 0)]
        cdf = cdf.sort_values("d", ascending=False).groupby(["p", "star", "m"]).head(200)
        comm_rows = cdf[["d", "p", "star", "b", "r", "st", "item", "cat", "text"]].values.tolist()
        dump(os.path.join(args.out, "comments.json.gz"), {"rows": comm_rows})

    # Offline campaign days: data/campaigns.json for the Campaign tab.
    camp = campaign_payload(args.campaigns)
    camp_path = os.path.join(args.out, "campaigns.json")
    if camp is not None:
        with open(camp_path, "w", encoding="utf-8") as f:
            json.dump(camp, f, separators=(",", ":"))
        print(f"campaigns: {len(camp['days'])} days written to {camp_path}")
    else:
        print(f"campaigns: no calendar at {args.campaigns}; campaigns.json not written")
        if os.path.exists(camp_path):
            os.remove(camp_path)

    # KPT and O2D tab: order timings from sync_kpt.py, limited to this login's stores.
    keep_names = set(json.load(open(args.only_stores, encoding="utf-8"))) if args.only_stores else None
    kpt = kpt_payload(args.kpt, keep_names, args.access)
    if kpt is not None:
        dump(os.path.join(args.out, "kpt.json.gz"), kpt)

    # The store list shows only stores with sales or live rows. Names that come only from the rating sheets are kept in the data, but not listed.
    has_rows = set(sales["Store"]) | {n for f in hourly_frames for n in f["Store"]}
    disc = discount_payload(args.discounts, stores)
    if disc is not None:
        dump(os.path.join(args.out, "discounts.json.gz"), disc)
    listed_stores = [s for s in stores if s in has_rows]

    s26 = sales[sales["Date"].dt.year == 2026]
    manifest = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "base": BASE.strftime("%Y-%m-%d"),
        "last_day": int((sales["Date"].max() - BASE).days),
        "ratings_last_day": int((pd.to_datetime(ratings["Date"]).max() - BASE).days) if has_ratings else None,
        "live_day": live_day,
        "live_as_of": live_meta.get("as_of") if live_meta else None,
        "brands": brands,
        "regions": regions,
        "types": types,
        "sources": sources,
        "sessions": sessions,
        "platforms": PLATFORMS,
        "aov_labels": AOV_LABELS,
        "disc_labels": DISC_LABELS,
        "stores": [{"i": sidx[s], "name": s, "type": store_attr[s][0], "region": store_attr[s][1],
                    "brands": store_brands.get(sidx[s], []), "a": store_am_idx[sidx[s]]} for s in listed_stores],
        "has_live": live_meta is not None,
        "has_hourly": bool(hourly_values),
        "has_ratings": has_ratings,
        "ams": ams,
        "has_kpt": kpt is not None,
        "has_discounts": disc is not None,
        "has_campaigns": camp is not None,
        "kpt_last_day": kpt["lastDay"] if kpt is not None else None,
        "has_products": has_ratings and bool(prod_rows),
        "product_counts": product_counts,
        "stats": {
            "sales_rows": int(len(sales)),
            "unmapped_store_type_share_2026_pct": round(
                float(s26.loc[s26["Store Type"] == "Unmapped", "Net Sales"].sum()) / float(s26["Net Sales"].sum()) * 100, 2)
            if len(s26) and s26["Net Sales"].sum() else 0,
            "store_files": per_store,
        },
    }
    with open(os.path.join(args.out, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=1)
    make_icons(args.icons_dir)
    print(f"daily rows {len(sales)}, rollup rows {len(rollup)}, store files {per_store}, "
          f"hourly rows {len(hourly_values)}, live {manifest['has_live']}, ratings {has_ratings}, "
          f"last day {manifest['last_day']}")


if __name__ == "__main__":
    main()
