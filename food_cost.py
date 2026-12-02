#!/usr/bin/env python3
"""
Food cost by store, region and area manager.

The monthly food cost file has one row per store and SKU. For each store, the cost columns are added up, and each is
divided by the net sales of the same month:

    Food cost % = cost / net sales of the month

Base food cost is 35%. A store whose actual food cost % is above the base has broken it. The excess is the cost above
the base: actual cost minus 35% of the month's net sales.

Cost and sales must be for the same month. Use the same month's sales file for the cost file.

    python food_cost.py --cost Oct_26.xlsx --sales sales_oct26.csv --out food_cost_oct26.xlsx
    python food_cost.py --cost Oct_26.xlsx --history historical_sales.csv.gz --month 2026-10 --out food_cost_oct26.xlsx
    python food_cost.py --cost Oct_26.xlsx --sales sales.csv --stores store_master.csv --out food_cost.xlsx
    python food_cost.py --cost Oct_26.xlsx --sales-sheet "Sales_Data.csv" --month "Nov-26" --out food_cost_nov26.xlsx

Sales file (--sales): columns "Store Name" and "Net Sales" (rupees, for the month). Several rows for a store are added up.
History (--history --month): the sales history file (the same as historical_sales.csv.gz). Dates may be ISO (2026-10-31)
or day first (01-11-2026). Net sales of the month are added up by Branch.
Sales Data sheet (--sales-sheet with --month "Nov-26"): the sheet with Month, Store Name, Outlet Type, Region, AM Name,
Sales. It gives the sales, region and area manager of each store for the month. Stores in the cost file but not in the
sheet show "Unassigned" and "No sales this month".
Store master (--stores, optional): columns "Store Name", "Region", "AM Name". Without it, the Region in the cost file
is used and the AM view shows "Unassigned".
"""
import argparse
import calendar
import gzip
import re
from datetime import date
from pathlib import Path

import pandas as pd

BASE_PCT = 35.0
COST_COLS = ["Ideal Cost", "Audit Variance Cost", "Shrinkage Cost", "Actual Cost", "Variance In Cost"]
REQUIRED = ["Store Name", "Region"] + COST_COLS
ISO = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def store_key(value) -> str:
    return re.sub(r"\s+", " ", str(value)).strip().lower()


def read_cost(path) -> pd.DataFrame:
    path = Path(path)
    df = pd.read_excel(path) if path.suffix.lower() in (".xlsx", ".xls") else pd.read_csv(path, low_memory=False)
    df.columns = [str(c).strip() for c in df.columns]
    missing = [c for c in REQUIRED if c not in df.columns]
    if missing:
        raise ValueError(f"The cost file is missing: {', '.join(missing)}")
    for c in COST_COLS:
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0)
    df["Store Name"] = df["Store Name"].astype(str).str.strip()
    df = df[df["Store Name"].ne("") & df["Store Name"].ne("nan")]
    return df


def costs_by_store(cost: pd.DataFrame) -> pd.DataFrame:
    cost = cost.assign(_key=cost["Store Name"].map(store_key))
    grouped = cost.groupby("_key").agg(
        Store=("Store Name", "first"),
        Region=("Region", lambda s: next((v for v in s if pd.notna(v) and str(v).strip()), "")),
        **{c: (c, "sum") for c in COST_COLS},
    ).reset_index().rename(columns={"_key": "key"})
    return grouped


def read_sales_file(path) -> pd.DataFrame:
    df = pd.read_csv(path)
    df.columns = [str(c).strip() for c in df.columns]
    if "Store Name" not in df.columns or "Net Sales" not in df.columns:
        raise ValueError('The sales file needs the columns "Store Name" and "Net Sales"')
    df["key"] = df["Store Name"].map(store_key)
    df["Net Sales"] = pd.to_numeric(df["Net Sales"], errors="coerce").fillna(0.0)
    return df.groupby("key", as_index=False)["Net Sales"].sum().rename(columns={"Net Sales": "Sales"})


def read_sales_history(path, month: str) -> pd.DataFrame:
    """Net sales of one month (YYYY-MM) by store, from the sales history file."""
    path = Path(path)
    opener = gzip.open if path.suffix == ".gz" else open
    df = pd.read_csv(path, compression="gzip" if path.suffix == ".gz" else None, low_memory=False, dtype={"Date": str})
    text = df["Date"].astype(str).str.strip()
    is_iso = text.str.match(ISO)
    day = pd.to_datetime(text.where(is_iso), format="%Y-%m-%d", errors="coerce").fillna(
        pd.to_datetime(text.where(~is_iso), format="%d-%m-%Y", errors="coerce"))
    year, mon = (int(x) for x in month.split("-"))
    start, end = pd.Timestamp(year, mon, 1), pd.Timestamp(year, mon, calendar.monthrange(year, mon)[1])
    keep = (day >= start) & (day <= end)
    part = df.loc[keep, ["Branch", "Net Sales"]].copy()
    part["key"] = part["Branch"].map(store_key)
    part["Net Sales"] = pd.to_numeric(part["Net Sales"], errors="coerce").fillna(0.0)
    return part.groupby("key", as_index=False)["Net Sales"].sum().rename(columns={"Net Sales": "Sales"})


def read_sales_sheet(path, month: str):
    """The Sales Data sheet (Month, Store Name, Outlet Type, Region, AM Name, Sales) for one month, e.g. "Nov-26".
    Returns the sales by store, and the region and AM of each store for that month."""
    df = pd.read_csv(path, dtype=str)
    df.columns = [str(c).strip() for c in df.columns]
    missing = [c for c in ("Month", "Store Name", "Region", "AM Name", "Sales") if c not in df.columns]
    if missing:
        raise ValueError(f"The sales sheet is missing: {', '.join(missing)}")
    df = df[df["Month"].astype(str).str.strip().str.lower() == month.strip().lower()].copy()
    if df.empty:
        raise ValueError(f'No rows for "{month}" in the sales sheet')
    df["key"] = df["Store Name"].map(store_key)
    df["Sales"] = pd.to_numeric(df["Sales"].astype(str).str.replace(",", "", regex=False).str.strip(),
                                errors="coerce").fillna(0.0)
    sales = df.groupby("key", as_index=False)["Sales"].sum()
    master = df.drop_duplicates("key", keep="last")[["key", "Region", "AM Name"]].copy()
    return sales, master


def read_store_master(path) -> pd.DataFrame:
    m = pd.read_csv(path)
    m.columns = [str(c).strip() for c in m.columns]
    for c in ("Store Name", "Region", "AM Name"):
        if c not in m.columns:
            raise ValueError(f'The store master needs the column "{c}"')
    m["key"] = m["Store Name"].map(store_key)
    return m[["key", "Region", "AM Name"]].drop_duplicates("key")


def pct(part, whole):
    return None if not whole or pd.isna(whole) else round(part / whole * 100, 2)


def build(cost: pd.DataFrame, sales: pd.DataFrame, master: pd.DataFrame | None = None, base: float = BASE_PCT):
    stores = costs_by_store(cost).merge(sales, on="key", how="left")
    if master is not None:
        stores = stores.merge(master, on="key", how="left", suffixes=("", "_master"))
        stores["Region"] = stores["Region_master"].fillna(stores["Region"])
        stores["AM"] = stores["AM Name"].fillna("Unassigned")
        stores = stores.drop(columns=["Region_master", "AM Name"])
    else:
        stores["AM"] = "Unassigned"
    stores["Has sales"] = stores["Sales"].notna() & (stores["Sales"] > 0)
    rows = []
    for _, r in stores.iterrows():
        s = float(r["Sales"]) if r["Has sales"] else None
        actual = float(r["Actual Cost"])
        ideal = float(r["Ideal Cost"])
        audit = float(r["Audit Variance Cost"])
        shrink = float(r["Shrinkage Cost"])
        row = {
            "AM": r["AM"], "Store": r["Store"], "Region": r["Region"], "Sales": round(s, 2) if s is not None else None,
            "Ideal Cost": round(ideal, 2), "Audit Variance": round(audit, 2), "Shrinkage": round(shrink, 2),
            "Actual Cost": round(actual, 2), "Variance (Actual - Ideal)": round(float(r["Variance In Cost"]), 2),
            "Unexplained (Actual - Ideal - Audit - Shrinkage)": round(actual - ideal - audit - shrink, 2),
            "Ideal %": pct(ideal, s), "Audit %": pct(audit, s), "Shrinkage %": pct(shrink, s),
            "Actual %": pct(actual, s), "Variance %": pct(float(r["Variance In Cost"]), s),
            "Base %": base if s is not None else None,
        }
        if s is None:
            row.update({"Above base (pts)": None, "Cost above base": None, "Status": "No sales this month"})
        else:
            above = row["Actual %"] - base
            excess = actual - base / 100 * s
            row.update({"Above base (pts)": round(above, 2), "Cost above base": round(excess, 2),
                        "Status": "Broke base" if above > 0 else "Within base"})
        rows.append(row)
    table = pd.DataFrame(rows)
    return table


def rollup(table: pd.DataFrame, by: str, base: float = BASE_PCT) -> pd.DataFrame:
    live = table[table["Sales"].notna()]
    sums = table.groupby(by, dropna=False).agg(
        Stores=("Store", "count"),
        **{"Stores with sales": ("Sales", lambda s: int(s.notna().sum()))},
    )
    money = ["Sales", "Ideal Cost", "Audit Variance", "Shrinkage", "Actual Cost"]
    part = table.assign(**{c: table[c].where(table["Sales"].notna(), 0.0) for c in money}).groupby(by, dropna=False)[money].sum()
    out = sums.join(part)
    out["Ideal %"] = (out["Ideal Cost"] / out["Sales"] * 100).round(2).where(out["Sales"] > 0)
    out["Audit %"] = (out["Audit Variance"] / out["Sales"] * 100).round(2).where(out["Sales"] > 0)
    out["Shrinkage %"] = (out["Shrinkage"] / out["Sales"] * 100).round(2).where(out["Sales"] > 0)
    out["Actual %"] = (out["Actual Cost"] / out["Sales"] * 100).round(2).where(out["Sales"] > 0)
    out["Variance %"] = ((out["Actual Cost"] - out["Ideal Cost"]) / out["Sales"] * 100).round(2).where(out["Sales"] > 0)
    out["Above base (pts)"] = (out["Actual %"] - base).round(2)
    out["Cost above base"] = (out["Actual Cost"] - base / 100 * out["Sales"]).round(2).where(out["Sales"] > 0)
    out["Stores broke base"] = table[table["Status"].eq("Broke base")].groupby(by, dropna=False).size().reindex(out.index).fillna(0).astype(int)
    return out.reset_index()


def checks(cost: pd.DataFrame, table: pd.DataFrame, sales: pd.DataFrame) -> pd.DataFrame:
    cost_keys = set(table["Store"].map(store_key))
    sales_keys = set(sales["key"])
    items = [
        ("Stores in the cost file", len(table)),
        ("Stores with sales this month", int(table["Sales"].notna().sum())),
        ("Stores with no sales this month", int(table["Sales"].isna().sum())),
        ("Stores that broke base", int((table["Status"] == "Broke base").sum())),
        ("Total actual cost (all stores)", round(table["Actual Cost"].sum(), 2)),
        ("Total ideal cost (all stores)", round(table["Ideal Cost"].sum(), 2)),
        ("Total of the cost file's variance column", round(cost["Variance In Cost"].sum(), 2)),
        ("Stores with sales but not in the cost file", len(sales_keys - {store_key(s) for s in table["Store"]})),
    ]
    return pd.DataFrame(items, columns=["Check", "Value"])


def write_excel(table, regions, ams, path, base, check_table):
    broke = table[table["Status"] == "Broke base"].sort_values("Cost above base", ascending=False)
    with pd.ExcelWriter(path, engine="openpyxl") as xl:
        table.sort_values(["AM", "Store"]).to_excel(xl, sheet_name="Stores", index=False)
        broke.to_excel(xl, sheet_name="Broke base", index=False)
        regions.to_excel(xl, sheet_name="Region", index=False)
        ams.to_excel(xl, sheet_name="AM", index=False)
        check_table.to_excel(xl, sheet_name="Checks", index=False)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cost", required=True, help="the monthly food cost file (xlsx or csv)")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--sales", help="net sales by store for the month (csv)")
    src.add_argument("--history", help="sales history file; use with --month")
    src.add_argument("--sales-sheet", help="the Sales Data sheet (Month, Store Name, Region, AM Name, Sales)")
    ap.add_argument("--month", help="YYYY-MM, with --history; the sheet's label (e.g. Nov-26), with --sales-sheet")
    ap.add_argument("--stores", help="store master (csv): Store Name, Region, AM Name")
    ap.add_argument("--base", type=float, default=BASE_PCT, help="base food cost % (default 35)")
    ap.add_argument("--out", required=True, help="the Excel file to write")
    a = ap.parse_args()

    cost = read_cost(a.cost)
    master = None
    if a.sales_sheet:
        if not a.month:
            raise SystemExit('--month is needed with --sales-sheet, e.g. --month "Nov-26"')
        sales, master = read_sales_sheet(a.sales_sheet, a.month)
    elif a.sales:
        sales = read_sales_file(a.sales)
    else:
        if not a.month:
            raise SystemExit("--month is needed with --history")
        sales = read_sales_history(a.history, a.month)
    if master is None and a.stores:
        master = read_store_master(a.stores)
    table = build(cost, sales, master, a.base)
    regions = rollup(table.assign(Region=table["Region"].replace("", "Unmapped")), "Region", a.base)
    ams = rollup(table, "AM", a.base)
    write_excel(table, regions, ams, a.out, a.base, checks(cost, table, sales))
    broke = int((table["Status"] == "Broke base").sum())
    print(f"Stores: {len(table)} | with sales: {int(table['Sales'].notna().sum())} | broke {a.base:.0f}% base: {broke}")
    print(f"Written: {a.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
