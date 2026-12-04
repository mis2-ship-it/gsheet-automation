#!/usr/bin/env python3
"""
Build the rating feedback for the dashboard, from the ratings file (data/ratings.csv, written by sync_ratings.py).

For each month, Swiggy and Zomato (rows that have a rating):
  categories   the rated orders, average rating and positive share of each category
  items        the same for each product, with what customers said (positive: 4 and 5 stars; negative: 1 and 2 stars)
  complaints   the complaint types (Comments Group), with how many orders and what customers said

Company-level: it is not split by store. The pipeline gives it to the all-stores login only.

    python build_ratings_items.py --ratings data/ratings.csv --out data/ratings_items.json.gz
"""
import argparse
import gzip
import json
import os
import sys
from datetime import datetime, timezone

import pandas as pd

PLATFORMS = ("Swiggy", "Zomato")
POSITIVE_FROM = 4.0   # 4 and 5 stars
NEGATIVE_TO = 2.0     # 1 and 2 stars
SAMPLES = 3
TEXT_MAX = 200
REQUIRED = ["Date", "Platform", "Rated Orders", "Avg Rating", "Comments Group", "Item Name", "Category Name", "Review Text"]


def read_ratings(path):
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    missing = [c for c in REQUIRED if c not in df.columns]
    if missing:
        raise SystemExit(f"The ratings file is missing the column(s): {', '.join(missing)}")
    df["Platform"] = df["Platform"].str.strip()
    df = df[df["Platform"].isin(PLATFORMS)].copy()
    df["rating"] = pd.to_numeric(df["Avg Rating"], errors="coerce")
    df["rated"] = pd.to_numeric(df["Rated Orders"], errors="coerce").fillna(0)
    df = df[(df["rated"] == 1) & df["rating"].notna()].copy()
    df["month"] = pd.to_datetime(df["Date"], errors="coerce").dt.strftime("%Y-%m")
    df = df[df["month"].notna()].copy()
    for c in ["Comments Group", "Item Name", "Category Name", "Review Text"]:
        df[c] = df[c].astype(str).str.strip()
        if c != "Review Text":
            df[c] = df[c].replace({"0": ""})   # the sheet shows a blank category as 0
    return df


def texts(frame):
    """Up to SAMPLES different review texts, in the order of the rows."""
    out = []
    for t in frame["Review Text"]:
        t = " ".join(str(t).split())[:TEXT_MAX]
        if t and t not in out:
            out.append(t)
        if len(out) >= SAMPLES:
            break
    return out


def summary(g):
    r = g["rating"]
    return {"rated": int(len(g)), "avg": round(float(r.mean()), 2),
            "pos": int((r >= POSITIVE_FROM).sum()), "neg": int((r <= NEGATIVE_TO).sum())}


def build(df):
    months = {}
    for month, m in df.groupby("month"):
        cats = []
        for name, g in m.groupby(m["Category Name"].where(m["Category Name"] != "", "Unassigned")):
            cats.append({"name": name, **summary(g)})
        items = []
        named = m[m["Item Name"] != ""]
        for name, g in named.groupby("Item Name"):
            cat = g["Category Name"].replace("", "Unassigned").mode()
            items.append({"name": name, "category": cat.iloc[0] if len(cat) else "Unassigned", **summary(g),
                          "positive": texts(g[g["rating"] >= POSITIVE_FROM]),
                          "negative": texts(g[g["rating"] <= NEGATIVE_TO])})
        complaints = []
        tagged = m[m["Comments Group"] != ""]
        for name, g in tagged.groupby("Comments Group"):
            complaints.append({"name": name, "count": int(len(g)), "sample": texts(g)})
        months[month] = {"categories": sorted(cats, key=lambda x: -x["rated"]),
                         "items": sorted(items, key=lambda x: -x["rated"]),
                         "complaints": sorted(complaints, key=lambda x: -x["count"])}
    return {"built": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "platforms": list(PLATFORMS),
            "months": dict(sorted(months.items()))}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ratings", default="data/ratings.csv")
    ap.add_argument("--out", default="data/ratings_items.json.gz")
    a = ap.parse_args(argv)
    df = read_ratings(a.ratings)
    if df.empty:
        print("No rated Swiggy or Zomato rows in the ratings file: nothing written.")
        return 1
    data = build(df)
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with gzip.open(a.out, "wt", encoding="utf-8") as f:
        json.dump(data, f, separators=(",", ":"))
    for month, m in data["months"].items():
        print(f"{month}: {len(m['categories'])} categories, {len(m['items'])} products, {len(m['complaints'])} complaint types")
    print(f"Written: {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
