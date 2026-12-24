"""
Item-Level Availability & Estimated Revenue Loss Email (Today vs LW, L2W, L3W)
------------------------------------------------------------------------------
Reads item-level Availability % from the 'Today' tab of the availability workbook.
Uses Rista /v1/sales/page for Today, LW (-7d), L2W (-14d), and L3W (-21d)
item-level sales (Closed, COCO), matched at the same business-hour cutoff.
Net Sales = item.netDiscountAmount + item.netAmount
Estimated loss = Baseline item revenue * (1 - Item Availability %).

Required GitHub Actions secrets:
  API_KEY, SECRET_KEY, GOOGLE_CREDENTIALS,
  EMAIL_USER, EMAIL_PASS
Optional:
  EMAIL_TO_REVENUE_LOSS (falls back to EMAIL_TO)
  EMAIL_CC_REVENUE_LOSS (falls back to EMAIL_CC)
"""

import os
import re
import json
import time
import smtplib
import logging
from datetime import datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from concurrent.futures import ThreadPoolExecutor, as_completed

import jwt
import requests
import pandas as pd
import gspread
from google.oauth2.service_account import Credentials

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("revenue_loss")

AVAILABILITY_SHEET_ID = "1vSoZh0KNTXV65tlQFSxu18eSJaukPXb7-SpKE3IaFyo"
AVAILABILITY_ITEM_TAB = "Today"
# Use "Stock Avail %" (excludes store-off min) or change to "Item Avail %"
ITEM_AVAIL_COL = "Stock Avail %"

# "AVG_3W" uses average of (LW + L2W + L3W) / 3 for Revenue Loss;
# change to "LW" to use only Last Week revenue.
LOSS_BASELINE = "AVG_3W"

SALES_MASTER_SHEET_NAME = "Sales Dashboard"
BRANDS = ["Frozen Bottle", "Madno"]
BRAND_ALIAS_MAP = {
    "fb": "Frozen Bottle",
    "frozen bottle": "Frozen Bottle",
    "madno": "Madno",
    "md": "Madno",
}


def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)


def norm_text(value):
    return " ".join(str(value or "").strip().casefold().split())


def norm_alnum(value):
    return re.sub(r"[^a-z0-9]+", "", str(value or "").casefold())


def normalize_brand(value):
    key = norm_text(value)
    return BRAND_ALIAS_MAP.get(key, str(value or "").strip())


def get_api_headers():
    api_key = os.environ["API_KEY"]
    secret = os.environ["SECRET_KEY"]
    token = jwt.encode(
        {"iss": api_key, "iat": int(time.time())},
        secret,
        algorithm="HS256"
    )
    return {
        "x-api-key": api_key,
        "x-api-token": token,
        "content-type": "application/json"
    }


def get_gspread_client():
    info = json.loads(os.environ["GOOGLE_CREDENTIALS"])
    log.info("Authenticating with service account: %s", info.get("client_email", "unknown"))
    credentials = Credentials.from_service_account_info(
        info,
        scopes=[
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive"
        ]
    )
    return gspread.authorize(credentials)


def get_business_day(now):
    return (now - timedelta(days=1)).date() if now.hour < 6 else now.date()


def fetch_branch_sales_page(branch, day, request_headers):
    rows = []
    last_key = None
    while True:
        params = {"branch": branch, "day": day}
        if last_key:
            params["lastKey"] = last_key
        payload = None
        for attempt in range(3):
            try:
                response = requests.get(
                    "https://api.ristaapps.com/v1/sales/page",
                    headers=request_headers,
                    params=params,
                    timeout=45
                )
                response.raise_for_status()
                payload = response.json()
                break
            except requests.RequestException:
                if attempt == 2:
                    raise
                time.sleep(1.5 * (attempt + 1))
        batch = payload.get("data", []) if isinstance(payload, dict) else []
        if batch:
            rows.extend(batch)
        last_key = payload.get("lastKey") if isinstance(payload, dict) else None
        if not last_key or not batch:
            break
    return rows


def fetch_sales_page_for_day(branches, day, request_headers):
    all_invoices = []
    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = [
            pool.submit(fetch_branch_sales_page, branch, day, request_headers)
            for branch in branches
        ]
        for future in as_completed(futures):
            all_invoices.extend(future.result())
    return all_invoices


def prepare_item_sales(invoices, data_type):
    if not invoices:
        return pd.DataFrame()

    records = []
    for inv in invoices:
        status = str(inv.get("status") or "").strip()
        if status.lower() != "closed":
            continue
        invoice_date = inv.get("invoiceDate")
        branch_name = str(inv.get("branchName") or "").strip()
        channel = str(inv.get("channel") or "").strip().upper()
        items = inv.get("items") or []
        for item in items:
            net_amount = float(item.get("netAmount") or 0)
            net_discount = float(item.get("netDiscountAmount") or 0)
            net_sales = net_discount + net_amount
            short_name = str(item.get("shortName") or "").strip()
            long_name = str(item.get("longName") or "").strip()
            records.append({
                "invoiceDate": invoice_date,
                "branchName": branch_name,
                "channel": channel,
                "status": status,
                "shortName": short_name,
                "longName": long_name,
                "Item Name": short_name or long_name or "Unknown Item",
                "Rista Category": str(item.get("categoryName") or "").strip() or "Uncategorized",
                "Net Sales": net_sales,
                "Data_Type": data_type,
            })

    if not records:
        return pd.DataFrame()

    df = pd.DataFrame(records)
    df["invoiceDate"] = pd.to_datetime(df["invoiceDate"], errors="coerce")
    try:
        if df["invoiceDate"].dt.tz is not None:
            df["invoiceDate"] = df["invoiceDate"].dt.tz_localize(None)
    except (AttributeError, TypeError):
        pass
    df["Hour"] = df["invoiceDate"].dt.hour
    df["Date"] = df["invoiceDate"].apply(
        lambda x: (x - pd.Timedelta(days=1)).date()
        if pd.notna(x) and x.hour < 5
        else (x.date() if pd.notna(x) else pd.NaT)
    )
    return df


def read_master_maps(client):
    ws = client.open(SALES_MASTER_SHEET_NAME).worksheet("Help Sheet")
    branch_values = ws.get("G:N")
    if not branch_values or len(branch_values) < 2:
        raise ValueError("Help Sheet G:N store master is empty")
    branch_master = pd.DataFrame(branch_values[1:], columns=branch_values[0])
    branch_master.columns = [str(c).strip() for c in branch_master.columns]
    for col in branch_master.columns:
        branch_master[col] = branch_master[col].fillna("").astype(str).str.strip()

    required = {"Store Name", "Ownership", "Region"}
    missing = required - set(branch_master.columns)
    if missing:
        raise ValueError(f"Help Sheet G:N missing columns: {sorted(missing)}")

    source_values = ws.get("D:F")
    source_master = pd.DataFrame(source_values[1:], columns=source_values[0])
    source_master.columns = [str(c).strip() for c in source_master.columns]
    for col in source_master.columns:
        source_master[col] = source_master[col].fillna("").astype(str).str.strip()

    source_master["Channel"] = source_master["Channel"].str.upper()
    branch_master["Store Name"] = branch_master["Store Name"].str.strip()
    store_type = dict(zip(branch_master["Store Name"], branch_master["Ownership"]))
    region_map = dict(zip(branch_master["Store Name"], branch_master["Region"]))
    city_col = next((c for c in branch_master.columns if c.lower() == "city"), None)
    city_map = (
        {
            k: (v if v else "Unmapped")
            for k, v in zip(branch_master["Store Name"], branch_master[city_col])
        }
        if city_col else {}
    )
    source_map = dict(zip(source_master["Channel"].str.upper(), source_master["Source Group"]))
    brand_map = dict(zip(source_master["Channel"].str.upper(), source_master["Brand"]))
    return store_type, region_map, city_map, source_map, brand_map, bool(city_col)


def parse_percent(value):
    if value is None:
        return None
    s = str(value).strip().replace(",", "")
    if not s or s.lower() in {"nan", "none", "-", "n/a"}:
        return None
    try:
        number = float(s.replace("%", "").strip())
    except ValueError:
        return None
    if number > 1:
        number /= 100.0
    return min(max(number, 0.0), 1.0)


def read_item_availability(client, now):
    spreadsheet = client.open_by_key(AVAILABILITY_SHEET_ID)
    ws = spreadsheet.worksheet(AVAILABILITY_ITEM_TAB)
    values = ws.get_all_values()
    if len(values) < 2:
        raise ValueError(f"'{AVAILABILITY_ITEM_TAB}' tab has no data rows")

    headers = [str(h).strip() for h in values[0]]
    header_map = {h.lower(): idx for idx, h in enumerate(headers) if h}

    def col_idx(*candidates):
        for name in candidates:
            if name.lower() in header_map:
                return header_map[name.lower()]
        return None

    store_i = col_idx("Store", "Store Name")
    brand_i = col_idx("Brand")
    item_i = col_idx("Item", "Item Name")
    cat_i = col_idx("Category")
    date_i = col_idx("Biz Date", "Date")
    avail_i = col_idx(ITEM_AVAIL_COL, "Stock Avail %", "Item Avail %")

    missing = [
        name for name, idx in [
            ("Store", store_i), ("Brand", brand_i),
            ("Item", item_i), ("Category", cat_i),
            (ITEM_AVAIL_COL, avail_i)
        ] if idx is None
    ]
    if missing:
        raise ValueError(f"'{AVAILABILITY_ITEM_TAB}' tab missing columns: {missing}")

    today_str = get_business_day(now).strftime("%Y-%m-%d")
    max_i = max(store_i, brand_i, item_i, cat_i, avail_i)
    rows = []
    for row in values[1:]:
        if len(row) <= max_i:
            row = row + [""] * (max_i + 1 - len(row))
        store = str(row[store_i]).strip()
        item_name = str(row[item_i]).strip()
        if not store or not item_name:
            continue
        brand = normalize_brand(row[brand_i])
        if brand not in BRANDS:
            continue
        avail = parse_percent(row[avail_i])
        if avail is None:
            continue
        biz_date = str(row[date_i]).strip() if date_i is not None and date_i < len(row) else ""
        rows.append({
            "Biz Date": biz_date,
            "Store Key": norm_text(store),
            "Brand": brand,
            "Item Key": norm_text(item_name),
            "Item Alnum": norm_alnum(item_name),
            "Sheet Category": str(row[cat_i]).strip() or "Uncategorized",
            "Availability %": avail,
        })

    avail_df = pd.DataFrame(rows)
    if avail_df.empty:
        raise ValueError(f"No valid item availability rows found in '{AVAILABILITY_ITEM_TAB}' tab")

    if date_i is not None and (avail_df["Biz Date"] == today_str).any():
        avail_df = avail_df[avail_df["Biz Date"] == today_str].copy()

    avail_exact = (
        avail_df.groupby(["Store Key", "Brand", "Item Key"], as_index=False)
        .agg({"Availability %": "mean", "Sheet Category": "first"})
    )
    avail_alnum = (
        avail_df.groupby(["Store Key", "Brand", "Item Alnum"], as_index=False)
        .agg({"Availability %": "mean", "Sheet Category": "first"})
    )
    log.info(
        "Loaded %s item availability rows from '%s' using column '%s'",
        len(avail_exact), AVAILABILITY_ITEM_TAB, headers[avail_i]
    )
    return avail_exact, avail_alnum


def make_sales_frames(store_type, now):
    request_headers = get_api_headers()
    branch_response = requests.get(
        "https://api.ristaapps.com/v1/branch/list",
        headers=request_headers,
        timeout=30
    )
    branch_response.raise_for_status()
    branch_payload = branch_response.json()
    branch_list = branch_payload.get("data", []) if isinstance(branch_payload, dict) else branch_payload

    coco_names = {k.strip().casefold() for k, v in store_type.items() if str(v).strip().upper() == "COCO"}
    active_branches = [
        b for b in branch_list
        if b.get("status") == "Active" and b.get("branchCode")
    ]
    coco_codes = [
        b["branchCode"] for b in active_branches
        if str(b.get("branchName") or "").strip().casefold() in coco_names
    ]
    branches = coco_codes if coco_codes else [b["branchCode"] for b in active_branches]
    if not branches:
        raise ValueError("Rista returned no active branches")

    business_day = get_business_day(now)
    period_days = {
        "Today": business_day.strftime("%Y-%m-%d"),
        "LW": (business_day - timedelta(days=7)).strftime("%Y-%m-%d"),
        "L2W": (business_day - timedelta(days=14)).strftime("%Y-%m-%d"),
        "L3W": (business_day - timedelta(days=21)).strftime("%Y-%m-%d"),
    }
    log.info(
        "Fetching /sales/page for %s COCO branches across %s...",
        len(branches), ", ".join(f"{k}={v}" for k, v in period_days.items())
    )

    frames = {}
    for label, day_str in period_days.items():
        raw = fetch_sales_page_for_day(branches, day_str, request_headers)
        frames[label] = prepare_item_sales(raw, label)
    return frames


def business_hour_cut(df, now):
    if df.empty:
        return df.copy()
    df = df.copy()
    df["BusinessHour"] = df["Hour"].apply(lambda h: h if h >= 8 else h + 24)
    current_hour = now.hour
    cutoff_hour = current_hour + 24 if current_hour < 8 else current_hour - 1
    return df[
        (df["BusinessHour"] >= 8) &
        (df["BusinessHour"] <= cutoff_hour)
    ].copy()


def build_item_loss_dataset(frames, maps, avail_exact, avail_alnum, now):
    store_type, region_map, city_map, source_map, brand_map, has_city = maps
    key = ["branchName", "Brand", "Source", "Item Key"]

    def prep_and_agg(df, rev_col, suffix):
        if df.empty:
            return pd.DataFrame(columns=key + [
                rev_col, f"Item Name{suffix}", f"Long Key{suffix}",
                f"Item Alnum{suffix}", f"Rista Category{suffix}"
            ])
        d = df.copy()
        d["Store Type"] = d["branchName"].map(store_type).fillna("UNKNOWN")
        d["Brand"] = d["channel"].map(brand_map).fillna("Unknown")
        d["Source"] = d["channel"].map(source_map).fillna("Other")
        d = d[
            (d["Store Type"].str.upper() == "COCO") &
            (d["status"].str.lower() == "closed") &
            (d["Brand"].isin(BRANDS))
        ].copy()
        d = business_hour_cut(d, now)
        if d.empty:
            return pd.DataFrame(columns=key + [
                rev_col, f"Item Name{suffix}", f"Long Key{suffix}",
                f"Item Alnum{suffix}", f"Rista Category{suffix}"
            ])
        d["Item Key"] = d["shortName"].where(d["shortName"] != "", d["longName"]).apply(norm_text)
        d["Long Key"] = d["longName"].apply(norm_text)
        d["Item Alnum"] = d["Item Name"].apply(norm_alnum)
        return d.groupby(key, dropna=False).agg(
            **{
                rev_col: ("Net Sales", "sum"),
                f"Item Name{suffix}": ("Item Name", "first"),
                f"Long Key{suffix}": ("Long Key", "first"),
                f"Item Alnum{suffix}": ("Item Alnum", "first"),
                f"Rista Category{suffix}": ("Rista Category", "first"),
            }
        ).reset_index()

    today_agg = prep_and_agg(frames["Today"], "Today's Rev", "")
    lw_agg = prep_and_agg(frames["LW"], "LW Rev", "_lw")
    l2w_agg = prep_and_agg(frames["L2W"], "L2W Rev", "_l2w")
    l3w_agg = prep_and_agg(frames["L3W"], "L3W Rev", "_l3w")

    items = (
        today_agg
        .merge(lw_agg, on=key, how="outer")
        .merge(l2w_agg, on=key, how="outer")
        .merge(l3w_agg, on=key, how="outer")
    )

    for col in ["Today's Rev", "LW Rev", "L2W Rev", "L3W Rev"]:
        items[col] = items[col].fillna(0.0)

    items["Avg 3W Rev"] = (items["LW Rev"] + items["L2W Rev"] + items["L3W Rev"]) / 3.0
    items["Baseline Rev"] = items["Avg 3W Rev"] if LOSS_BASELINE == "AVG_3W" else items["LW Rev"]

    for base in ["Item Name", "Long Key", "Item Alnum", "Rista Category"]:
        items[base] = (
            items[base]
            .fillna(items[f"{base}_lw"])
            .fillna(items[f"{base}_l2w"])
            .fillna(items[f"{base}_l3w"])
            .fillna("Uncategorized" if base == "Rista Category" else "")
        )

    items["Store Key"] = items["branchName"].apply(norm_text)

    exact_lookup = {
        (r["Store Key"], r["Brand"], r["Item Key"]): (r["Availability %"], r["Sheet Category"])
        for _, r in avail_exact.iterrows()
    }
    alnum_lookup = {
        (r["Store Key"], r["Brand"], r["Item Alnum"]): (r["Availability %"], r["Sheet Category"])
        for _, r in avail_alnum.iterrows()
    }

    avails = []
    categories = []
    for _, r in items.iterrows():
        sk, br = r["Store Key"], r["Brand"]
        match = (
            exact_lookup.get((sk, br, r["Item Key"]))
            or exact_lookup.get((sk, br, r["Long Key"]))
            or alnum_lookup.get((sk, br, r["Item Alnum"]))
        )
        if match is not None:
            avails.append(match[0])
            categories.append(match[1] or r["Rista Category"])
        else:
            avails.append(None)
            categories.append(r["Rista Category"])

    items["Availability %"] = avails
    items["Category"] = categories
    items["Revenue Loss"] = items.apply(
        lambda r: (
            max(float(r["Baseline Rev"]), 0.0) * (1.0 - float(r["Availability %"]))
            if pd.notna(r["Availability %"]) else None
        ),
        axis=1
    )
    items["City"] = (
        items["branchName"].map(city_map).fillna("Unmapped")
        if has_city else "City mapping required"
    )
    items["Region"] = items["branchName"].map(region_map).fillna("UNKNOWN")
    return items, has_city


def weighted_availability(part):
    valid = part[part["Availability %"].notna()]
    if valid.empty:
        return None
    weights = valid["Baseline Rev"].clip(lower=0)
    weight_sum = weights.sum()
    if weight_sum > 0:
        return (weights * valid["Availability %"]).sum() / weight_sum
    return valid["Availability %"].mean()


def aggregate_report(df, group_cols, label_col):
    cols = [
        label_col, "Availability %", "Today's Rev",
        "LW Rev", "L2W Rev", "L3W Rev", "Avg 3W Rev", "Revenue Loss"
    ]
    if df.empty:
        return pd.DataFrame(columns=cols)

    grouped = df.groupby(group_cols, dropna=False)
    rows = []
    for key, part in grouped:
        if not isinstance(key, tuple):
            key = (key,)
        label = " / ".join(str(x) for x in key)
        valid_part = part[part["Availability %"].notna()]
        rows.append({
            label_col: label,
            "Availability %": weighted_availability(part),
            "Today's Rev": part["Today's Rev"].sum(),
            "LW Rev": part["LW Rev"].sum(),
            "L2W Rev": part["L2W Rev"].sum(),
            "L3W Rev": part["L3W Rev"].sum(),
            "Avg 3W Rev": part["Avg 3W Rev"].sum(),
            "Revenue Loss": valid_part["Revenue Loss"].sum(min_count=1),
        })
    result = pd.DataFrame(rows).sort_values("Revenue Loss", ascending=False, na_position="last")
    total_valid = df[df["Availability %"].notna()]
    total_row = pd.DataFrame([{
        label_col: "TOTAL",
        "Availability %": weighted_availability(df),
        "Today's Rev": df["Today's Rev"].sum(),
        "LW Rev": df["LW Rev"].sum(),
        "L2W Rev": df["L2W Rev"].sum(),
        "L3W Rev": df["L3W Rev"].sum(),
        "Avg 3W Rev": df["Avg 3W Rev"].sum(),
        "Revenue Loss": total_valid["Revenue Loss"].sum(min_count=1),
    }])
    return pd.concat([result, total_row], ignore_index=True)


def build_category_source_matrix(item_df):
    loss_df = item_df[item_df["Revenue Loss"].fillna(0) > 0].copy()
    if loss_df.empty:
        return pd.DataFrame(columns=["Category", "Total Loss"])

    pivot = pd.pivot_table(
        loss_df,
        index="Category",
        columns="Source",
        values="Revenue Loss",
        aggfunc="sum",
        fill_value=0.0
    )

    source_order = pivot.sum(axis=0).sort_values(ascending=False).index.tolist()
    pivot = pivot[source_order]
    pivot.insert(0, "Total Loss", pivot.sum(axis=1))
    pivot = pivot.sort_values("Total Loss", ascending=False)

    total_row = pd.DataFrame([pivot.sum(axis=0)], index=["TOTAL"])
    pivot = pd.concat([pivot, total_row])
    pivot = pivot.reset_index().rename(columns={"index": "Category"})
    return pivot


def build_category_store_matrix(item_df):
    loss_df = item_df[item_df["Revenue Loss"].fillna(0) > 0].copy()
    if loss_df.empty:
        return pd.DataFrame(columns=["Category", "Total Loss"])

    pivot = pd.pivot_table(
        loss_df,
        index="Category",
        columns="branchName",
        values="Revenue Loss",
        aggfunc="sum",
        fill_value=0.0
    )

    store_order = pivot.sum(axis=0).sort_values(ascending=False).index.tolist()
    pivot = pivot[store_order]
    pivot.insert(0, "Total Loss", pivot.sum(axis=1))
    pivot = pivot.sort_values("Total Loss", ascending=False)

    total_row = pd.DataFrame([pivot.sum(axis=0)], index=["TOTAL"])
    pivot = pd.concat([pivot, total_row])
    pivot = pivot.reset_index().rename(columns={"index": "Category"})
    return pivot


def build_store_wide(item_df):
    rows = []
    stores = sorted(item_df["branchName"].dropna().unique())
    for store in stores:
        row = {"Store Name": store}
        for brand in BRANDS:
            part = item_df[(item_df["branchName"] == store) & (item_df["Brand"] == brand)]
            valid = part[part["Availability %"].notna()]
            row[f"{brand} Availability %"] = weighted_availability(part)
            row[f"{brand} Today's Rev"] = part["Today's Rev"].sum()
            row[f"{brand} LW Rev"] = part["LW Rev"].sum()
            row[f"{brand} L2W Rev"] = part["L2W Rev"].sum()
            row[f"{brand} L3W Rev"] = part["L3W Rev"].sum()
            row[f"{brand} Revenue Loss"] = valid["Revenue Loss"].sum(min_count=1) if not valid.empty else None
        rows.append(row)

    result = pd.DataFrame(rows)
    total = {"Store Name": "TOTAL"}
    for brand in BRANDS:
        part = item_df[item_df["Brand"] == brand]
        valid = part[part["Availability %"].notna()]
        total[f"{brand} Availability %"] = weighted_availability(part)
        total[f"{brand} Today's Rev"] = part["Today's Rev"].sum()
        total[f"{brand} LW Rev"] = part["LW Rev"].sum()
        total[f"{brand} L2W Rev"] = part["L2W Rev"].sum()
        total[f"{brand} L3W Rev"] = part["L3W Rev"].sum()
        total[f"{brand} Revenue Loss"] = valid["Revenue Loss"].sum(min_count=1) if not valid.empty else None
    return pd.concat([result, pd.DataFrame([total])], ignore_index=True)


def format_money(v, hide_zero=False):
    if pd.isna(v):
        return ""
    val = float(v)
    if hide_zero and round(val) == 0:
        return "-"
    return f"₹{val:,.0f}"


def format_pct(v):
    return "N/A" if pd.isna(v) else f"{float(v) * 100:.1f}%"


def html_table(df, percentage_cols=None, money_cols=None, all_money_except=None, hide_zero=False):
    percentage_cols = set(percentage_cols or [])
    money_cols = set(money_cols or [])
    all_money_except = set(all_money_except or [])
    money_suffixes = ("Today's Rev", "LW Rev", "L2W Rev", "L3W Rev", "Avg 3W Rev", "Revenue Loss")
    show = df.copy()
    for col in show.columns:
        if all_money_except and col not in all_money_except:
            show[col] = show[col].apply(lambda v: format_money(v, hide_zero=hide_zero))
        elif col in percentage_cols or col.endswith("Availability %"):
            show[col] = show[col].apply(format_pct)
        elif col in money_cols or col.endswith(money_suffixes):
            show[col] = show[col].apply(lambda v: format_money(v, hide_zero=hide_zero))
    return show.to_html(index=False, escape=True, border=0, na_rep="N/A").replace(
        '<table border="0" class="dataframe">',
        '<table style="border-collapse:collapse;font-family:Arial;font-size:12px;background:#fff;">'
    ).replace(
        "<th>",
        '<th style="background:#1f4e78;color:#fff;padding:8px;border:1px solid #d9d9d9;text-align:center;white-space:nowrap;">'
    ).replace(
        "<td>",
        '<td style="padding:7px;border:1px solid #e5e5e5;white-space:nowrap;">'
    )


def create_insights(brand_df, city_df, item_df, cat_matrix, has_city):
    usable_brand = brand_df[brand_df["Brand"] != "TOTAL"].copy()
    usable_brand["LossSort"] = pd.to_numeric(usable_brand["Revenue Loss"], errors="coerce").fillna(0)
    worst_brand = usable_brand.sort_values("LossSort", ascending=False).head(1)
    brand_text = (
        f"{worst_brand.iloc[0]['Brand']} has the highest estimated loss "
        f"({format_money(worst_brand.iloc[0]['Revenue Loss'])})."
        if not worst_brand.empty else "Brand loss insight unavailable."
    )

    usable_cat = cat_matrix[cat_matrix["Category"] != "TOTAL"].copy() if not cat_matrix.empty else pd.DataFrame()
    if not usable_cat.empty:
        top_cat = usable_cat.iloc[0]
        cat_text = (
            f"Top impacted category is <b>{top_cat['Category']}</b> "
            f"({format_money(top_cat['Total Loss'])})."
        )
    else:
        cat_text = "No category-level revenue loss recorded."

    if has_city:
        c = city_df[city_df["City"] != "TOTAL"].copy()
        c["LossSort"] = pd.to_numeric(c["Revenue Loss"], errors="coerce").fillna(0)
        worst_city = c.sort_values("LossSort", ascending=False).head(1)
        city_text = (
            f"{worst_city.iloc[0]['City']} has the highest estimated loss "
            f"({format_money(worst_city.iloc[0]['Revenue Loss'])})."
            if not worst_city.empty else "City loss insight unavailable."
        )
    else:
        city_text = (
            "City ranking is not available: add a City column to Help Sheet G:N. "
            "The report will not mislabel state/region codes as cities."
        )

    store_totals = (
        item_df.groupby(["branchName", "Brand"], as_index=False)["Revenue Loss"]
        .sum(min_count=1)
    )
    store_totals["LossSort"] = pd.to_numeric(store_totals["Revenue Loss"], errors="coerce").fillna(0)
    worst_store = store_totals.sort_values("LossSort", ascending=False).head(1)
    store_text = (
        f"{worst_store.iloc[0]['branchName']} ({worst_store.iloc[0]['Brand']}) "
        f"has the highest estimated loss ({format_money(worst_store.iloc[0]['Revenue Loss'])})."
        if not worst_store.empty else "Store loss insight unavailable."
    )
    return brand_text, cat_text, city_text, store_text


def send_report(brand_table, city_table, cat_source_matrix, cat_matrix, store_table, item_df, has_city, now):
    user = os.environ["EMAIL_USER"]
    password = os.environ["EMAIL_PASS"]
    to_email = os.getenv("EMAIL_TO_REVENUE_LOSS") or os.getenv("EMAIL_TO", "")
    cc_email = os.getenv("EMAIL_CC_REVENUE_LOSS") or os.getenv("EMAIL_CC", "")
    if not to_email.strip():
        raise ValueError("Set EMAIL_TO_REVENUE_LOSS or EMAIL_TO for the separate Revenue Loss email")

    brand_total = brand_table[brand_table["Brand"] == "TOTAL"].iloc[0]
    total_avail = brand_total["Availability %"]
    total_loss = brand_total["Revenue Loss"]
    brand_insight, cat_insight, city_insight, store_insight = create_insights(
        brand_table, city_table, item_df, cat_matrix, has_city
    )
    city_heading = "City Level" if has_city else "Region Level (add City column to Help Sheet for city view)"
    baseline_label = "Avg 3W (LW, L2W, L3W)" if LOSS_BASELINE == "AVG_3W" else "Last Week (LW)"

    cat_source_html = (
        f'<div style="overflow-x:auto;">{html_table(cat_source_matrix, all_money_except=["Category"], hide_zero=True)}</div>'
        if not cat_source_matrix.empty
        else "<p>No source-wise category revenue loss detected.</p>"
    )

    cat_matrix_html = (
        f'<div style="overflow-x:auto;">{html_table(cat_matrix, all_money_except=["Category"], hide_zero=True)}</div>'
        if not cat_matrix.empty
        else "<p>No item-level revenue loss detected across categories/stores.</p>"
    )

    body = f"""
    <div style="font-family:Arial;background:#f4f6f9;padding:20px;color:#222">
      <h1 style="color:#1f4e78">📉 Item-Level Availability & Estimated Revenue Loss</h1>
      <p>Business date: <b>{get_business_day(now).strftime('%d %b %Y')}</b>
      | Data till: <b>{now.strftime('%I:%M %p')}</b></p>
      <div style="background:#fff;padding:16px;border-radius:8px;margin-bottom:18px">
        <h2>Executive Insights</h2>
        <p><b>Overall Item Availability ({ITEM_AVAIL_COL}):</b> {format_pct(total_avail)}</p>
        <p><b>Total Estimated Revenue Loss:</b> {format_money(total_loss)}</p>
        <ul>
          <li>{brand_insight}</li>
          <li>{cat_insight}</li>
          <li>{city_insight}</li>
          <li>{store_insight}</li>
        </ul>
        <p style="font-size:11px;color:#666">
          Calculated at item level using Rista /sales/page (Closed, COCO; Net Sales =
          item_netDiscountAmount + item_netAmount) and '{ITEM_AVAIL_COL}' from the
          '{AVAILABILITY_ITEM_TAB}' tab: {baseline_label} item revenue × (1 − Item Avail %).
        </p>
      </div>
      <h2>1. Overall Brand Performance</h2>
      <div style="overflow-x:auto;">
        {html_table(brand_table, percentage_cols=['Availability %'])}
      </div>
      <br/>
      <h2>2. {city_heading}</h2>
      <div style="overflow-x:auto;">
        {html_table(city_table, percentage_cols=['Availability %'])}
      </div>
      <br/>
      <h2>3. Source × Category Estimated Revenue Loss</h2>
      <p style="font-size:12px;color:#555">Rows: Category | Columns: Source Group (sorted highest to lowest)</p>
      {cat_source_html}
      <br/>
      <h2>4. Category × Store Estimated Revenue Loss</h2>
      <p style="font-size:12px;color:#555">Rows: Category | Columns: Stores with revenue loss (sorted highest to lowest)</p>
      {cat_matrix_html}
      <br/>
      <h2>5. Brand × Store Performance</h2>
      <p><b>Frozen Bottle and Madno</b></p>
      <div style="overflow-x:auto;">
        {html_table(store_table)}
      </div>
      <p style="font-size:11px;color:#666">
        Availability is weighted by {baseline_label} item revenue where available. Revenue values
        compare Today, LW, L2W, and L3W at the same reporting-hour cutoff. Lubov is excluded.
      </p>
    </div>
    """

    msg = MIMEMultipart("alternative")
    msg["From"] = user
    msg["To"] = to_email
    if cc_email:
        msg["Cc"] = cc_email
    msg["Subject"] = f"📉 Item Availability Revenue Loss - {get_business_day(now).strftime('%d %b %Y')}"
    msg.attach(MIMEText(body, "html", "utf-8"))

    recipients = [x.strip() for x in (to_email + "," + cc_email).split(",") if x.strip()]
    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
        server.starttls()
        server.login(user, password)
        server.sendmail(user, recipients, msg.as_string())
    log.info("Separate Revenue Loss email sent to %s", ", ".join(recipients))


def run_revenue_loss_report():
    now = ist_now()
    client = get_gspread_client()
    maps = read_master_maps(client)
    store_type = maps[0]
    avail_exact, avail_alnum = read_item_availability(client, now)
    frames = make_sales_frames(store_type, now)
    if frames["Today"].empty:
        raise RuntimeError("No Rista item sales returned for today; Revenue Loss email not sent")

    item_df, has_city = build_item_loss_dataset(
        frames, maps, avail_exact, avail_alnum, now
    )

    brand_table = aggregate_report(item_df, ["Brand"], "Brand")
    city_col = "City" if has_city else "Region"
    city_table = aggregate_report(item_df, [city_col], city_col)
    cat_source_matrix = build_category_source_matrix(item_df)
    cat_matrix = build_category_store_matrix(item_df)
    store_table = build_store_wide(item_df)

    log.info(
        "Item-level rows=%s; matched availability=%s/%s item-store-source pairs; stores=%s",
        len(item_df),
        item_df["Availability %"].notna().sum(),
        len(item_df),
        item_df["branchName"].nunique()
    )
    send_report(brand_table, city_table, cat_source_matrix, cat_matrix, store_table, item_df, has_city, now)


if __name__ == "__main__":
    run_revenue_loss_report()
