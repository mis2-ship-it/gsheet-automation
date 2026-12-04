#!/usr/bin/env python3
"""
Build the monthly food cost data for the dashboard, from the monthly food cost files.

Each month's file gives the costs of each store (ideal, audit variance, shrinkage, actual, variance). The month's net sales
come from the sales history. The output (data/food_cost_monthly.json.gz) holds, for each month, each store's sales and costs.
The dashboard works out the shares of sales, and the stores above the base.

    python build_food_cost_monthly.py --folder food_cost --history historical_data/historical_sales.csv.gz \
        --out data/food_cost_monthly.json.gz
"""
import argparse
import gzip
import json
import os
import re
import sys
from datetime import datetime, timezone

import food_cost as fc

from food_names import month_of_file_name


def month_of_file(name):
    return month_of_file_name(name)


def month_rows(path, month, history):
    """The stores of one month's file, with the month's net sales from the history."""
    cost = fc.read_cost(path)
    stores = fc.costs_by_store(cost)
    sales = fc.read_sales_history(history, month) if history else None
    if sales is not None:
        stores = stores.merge(sales, on="key", how="left")
    else:
        stores["Sales"] = None
    out = []
    for _, r in stores.iterrows():
        sale = None if r.get("Sales") is None or r["Sales"] != r["Sales"] else round(float(r["Sales"]), 2)
        out.append({
            "name": str(r["Store"]),
            "sales": sale,
            "ideal": round(float(r["Ideal Cost"]), 2),
            "audit": round(float(r["Audit Variance Cost"]), 2),
            "shrink": round(float(r["Shrinkage Cost"]), 2),
            "actual": round(float(r["Actual Cost"]), 2),
            "variance": round(float(r["Variance In Cost"]), 2),
        })
    return out


def build(folder, history, base=35.0):
    months = {}
    names = sorted(os.listdir(folder)) if os.path.isdir(folder) else []
    for name in names:
        month = month_of_file(name)
        if not month:
            continue
        months[month] = {"stores": month_rows(os.path.join(folder, name), month, history)}
    return {"base": base, "built": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "months": months}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--folder", default="food_cost")
    ap.add_argument("--history", required=True, help="the sales history file (csv or csv.gz)")
    ap.add_argument("--out", default="data/food_cost_monthly.json.gz")
    ap.add_argument("--base", type=float, default=35.0)
    a = ap.parse_args(argv)
    data = build(a.folder, a.history, a.base)
    if not data["months"]:
        if not os.path.isdir(a.folder):
            print(f"The folder {os.path.abspath(a.folder)}/ does not exist. Run sync_food_cost.py first, or copy the monthly files into it.")
        else:
            found = sorted(os.listdir(a.folder))
            shown = ", ".join(found[:8]) + (" ..." if len(found) > 8 else "")
            print(f"No monthly food cost files in {os.path.abspath(a.folder)}/. Found {len(found)} file(s)" + (f": {shown}" if found else "") +
                  ". Expected names: 'Nov 26.xlsx' or '2026-11.xlsx'.")
        return 1
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with gzip.open(a.out, "wt", encoding="utf-8") as f:
        json.dump(data, f, separators=(",", ":"))
    for month, m in sorted(data["months"].items()):
        with_sales = sum(1 for s in m["stores"] if s["sales"])
        print(f"{month}: {len(m['stores'])} stores, {with_sales} with sales")
    print(f"Written: {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
