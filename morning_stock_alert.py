"""
Daily 9:00 AM IST Store Raw-Material Closing Stock (Critical) &
Out-of-Stock Finished Products Alert
----------------------------------------------------------------
Part A — Raw Material Closing Stock by Store (Critical):
  - Fetches store-level inventory activity via Rista GET /v1/inventory/item/activity/page
    for Yesterday (closingBalance, openingBalance, consumption) plus LW (-7d) and L2W (-14d)
    consumption to calculate Avg Daily Usage and Days Cover.
  - Filters strictly to Raw Materials (from Rista BOM materials) tracked at each COCO store.
  - Flags Critical Raw Materials per store:
      * LESS STOCK : 0 < Closing Stock <= Min Stock OR Days Cover <= LOW_STOCK_DAYS (2.5 days)
      * ZERO STOCK : Closing Stock <= 0 (for raw materials actively consumed at that store)

Part B — Out-of-Stock Finished Products (Separate Section):
  - Fetches live Sold-Out finished products per COCO store via Rista GET /v1/items/soldout.
  - Enriches with Brand, Category, and 3-week Avg Daily Sales (LW, L2W, L3W /v1/sales/page).

Recipient:
  - Sent ONLY to ops.all@frozenbottle.in
"""

import os
import re
import html
import json
import time
import uuid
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
log = logging.getLogger("morning_stock_alert")

RECIPIENT_EMAIL = "ops.all@frozenbottle.in"
SALES_MASTER_SHEET_NAME = "Sales Dashboard"
BRANDS = ["Frozen Bottle", "Madno"]
BRAND_ALIAS_MAP = {
    "fb": "Frozen Bottle",
    "frozen bottle": "Frozen Bottle",
    "madno": "Madno",
    "md": "Madno",
}
LOW_STOCK_DAYS = 2.5  # Flag raw materials with <= 2.5 days of closing stock cover as LESS STOCK


def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)


def norm_text(value):
    return " ".join(str(value or "").strip().casefold().split())


def norm_alnum(value):
    return re.sub(r"[^a-z0-9]+", "", str(value or "").casefold())


def normalize_brand(value):
    key = norm_text(value)
    return BRAND_ALIAS_MAP.get(key, str(value or "").strip())


def parse_float(value, default=0.0):
    if value is None:
        return default
    s = str(value).strip().replace(",", "")
    if not s or s.lower() in {"nan", "none", "-", "n/a"}:
        return default
    try:
        return float(s)
    except ValueError:
        return default


def get_api_headers():
    api_key = os.environ["API_KEY"]
    secret = os.environ["SECRET_KEY"]
    msg_id = str(uuid.uuid4())
    token = jwt.encode(
        {"iss": api_key, "iat": int(time.time()), "jti": msg_id},
        secret,
        algorithm="HS256"
    )
    return {
        "x-api-key": api_key,
        "x-api-token": token,
        "x-message-id": msg_id,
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


def api_request_with_retry(method, url, params=None, json_body=None, timeout=45):
    for attempt in range(3):
        req_headers = get_api_headers()
        try:
            response = requests.request(
                method=method,
                url=url,
                headers=req_headers,
                params=params,
                json=json_body,
                timeout=timeout
            )
            response.raise_for_status()
            return response.json()
        except requests.HTTPError as err:
            status = err.response.status_code if err.response is not None else 0
            if 400 <= status < 500 and status != 429:
                raise
            if attempt == 2:
                raise
            time.sleep(1.5 * (attempt + 1))
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(1.5 * (attempt + 1))
    return {}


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

    am_col = next((c for c in branch_master.columns if c.lower() in {"am name", "am"}), None)
    am_map = (
        {k: (v if v else "Unmapped") for k, v in zip(branch_master["Store Name"], branch_master[am_col])}
        if am_col else {}
    )

    city_col = next((c for c in branch_master.columns if c.lower() == "city"), None)
    city_map = (
        {k: (v if v else "Unmapped") for k, v in zip(branch_master["Store Name"], branch_master[city_col])}
        if city_col else {}
    )

    code_col = next((c for c in branch_master.columns if c.lower() == "branchcode"), None)
    sheet_branch_codes = {}
    if code_col:
        for _, r in branch_master.iterrows():
            if r["Ownership"].upper() == "COCO" and r[code_col]:
                sheet_branch_codes[r[code_col]] = r["Store Name"]

    source_map = dict(zip(source_master["Channel"].str.upper(), source_master["Source Group"]))
    brand_map = dict(zip(source_master["Channel"].str.upper(), source_master["Brand"]))
    return store_type, region_map, city_map, am_map, source_map, brand_map, sheet_branch_codes, bool(city_col)


def fetch_inventory_catalog():
    """
    Fetches Rista /v1/inventory/items to separate:
      - rm_catalog: Raw Material SKUs (used in BOM materials) + metadata
      - product_catalog: Finished Product SKUs + Brand / Category metadata
    """
    all_items = []
    last_key = None
    seen_keys = set()

    while True:
        params = {"lastKey": last_key} if last_key else None
        payload = api_request_with_retry(
            "GET",
            "https://api.ristaapps.com/v1/inventory/items",
            params=params,
            timeout=60
        )
        if isinstance(payload, list):
            all_items.extend(payload)
            break
        if not isinstance(payload, dict):
            break
        batch = payload.get("data") or payload.get("items") or []
        if batch:
            all_items.extend(batch)
        next_key = payload.get("lastKey")
        if not next_key or next_key in seen_keys or not batch:
            break
        seen_keys.add(next_key)
        last_key = next_key

    if not all_items:
        raise ValueError("Rista /v1/inventory/items returned no items")

    inactive_statuses = {"inactive", "deleted", "archived"}
    raw_item_map = {}
    product_catalog = {}
    rm_sku_set = set()

    for it in all_items:
        sku = str(it.get("skuCode") or it.get("itemCode") or "").strip()
        if not sku:
            continue
        status = str(it.get("status") or "active").strip().lower()
        name = str(it.get("shortName") or it.get("name") or it.get("longName") or sku).strip()
        cat = str(it.get("categoryName") or "Uncategorized").strip() or "Uncategorized"
        unit = str(it.get("measuringUnit") or it.get("uom") or "").strip()
        brand = normalize_brand(it.get("brandName") or "")

        min_stock = 0.0
        for field in ("minStock", "minimumStock", "reorderLevel", "reorderPoint", "parLevel", "minQuantity"):
            if it.get(field) is not None:
                val = parse_float(it.get(field), 0.0)
                if val > 0:
                    min_stock = val
                    break

        raw_item_map[sku] = {
            "name": name,
            "category": cat,
            "unit": unit,
            "status": status,
            "minStock": min_stock,
            "brand": brand,
        }

        if status not in inactive_statuses:
            product_catalog[sku] = {
                "Product Name": name,
                "Product Key": norm_text(name),
                "Category": cat,
                "Brand": brand if brand in BRANDS else "",
            }

        variants = it.get("bomVariants") or []
        if not variants and it.get("materials"):
            variants = [{"materials": it.get("materials")}]
        for var in variants:
            if not isinstance(var, dict):
                continue
            for mat in var.get("materials") or []:
                if not isinstance(mat, dict):
                    continue
                rm_sku = str(mat.get("skuCode") or mat.get("materialSkuCode") or mat.get("itemCode") or "").strip()
                if rm_sku:
                    rm_sku_set.add(rm_sku)
                    if rm_sku not in raw_item_map:
                        raw_item_map[rm_sku] = {
                            "name": str(mat.get("name") or mat.get("shortName") or rm_sku).strip(),
                            "category": str(mat.get("categoryName") or "Raw Material").strip() or "Raw Material",
                            "unit": str(mat.get("measuringUnit") or mat.get("uom") or "").strip(),
                            "status": "active",
                            "minStock": 0.0,
                            "brand": "",
                        }

    rm_catalog = {}
    for rm_sku in rm_sku_set:
        info = raw_item_map.get(rm_sku, {})
        if info.get("status") in inactive_statuses:
            continue
        rm_catalog[rm_sku] = {
            "RM Name": info.get("name") or rm_sku,
            "RM Category": info.get("category") or "Raw Material",
            "RM Unit": info.get("unit") or "",
            "RM Min Stock": info.get("minStock", 0.0),
        }

    log.info(
        "Catalog loaded: %s active BOM Raw Material SKUs | %s total catalog items",
        len(rm_catalog), len(product_catalog)
    )
    return rm_catalog, product_catalog


def get_coco_branches(store_type, sheet_branch_codes):
    payload = api_request_with_retry(
        "GET",
        "https://api.ristaapps.com/v1/branch/list",
        timeout=30
    )
    branch_list = payload.get("data", []) if isinstance(payload, dict) else (payload or [])
    coco_name_lookup = {
        norm_text(store): store
        for store, own in store_type.items()
        if str(own).strip().upper() == "COCO"
    }

    coco_branches = {}
    for b in branch_list:
        if b.get("status") != "Active":
            continue
        code = str(b.get("branchCode") or "").strip()
        b_name = str(b.get("branchName") or "").strip()
        if not code:
            continue
        if code in sheet_branch_codes:
            coco_branches[code] = sheet_branch_codes[code]
        elif norm_text(b_name) in coco_name_lookup:
            coco_branches[code] = coco_name_lookup[norm_text(b_name)]

    if not coco_branches:
        raise ValueError("No active COCO branches matched between Help Sheet and Rista /v1/branch/list")
    log.info("Matched %s active COCO branches", len(coco_branches))
    return coco_branches


def fetch_activity_page_for_branch_day(branch_code, branch_name, day_str):
    """
    Fetches Rista GET /v1/inventory/item/activity/page for a single branch & day.
    Extracts openingBalance, closingBalance, and outbound consumption (Sales / Transfer Out / Shrinkage).
    """
    rows = []
    last_key = None
    seen_keys = set()

    while True:
        params = {"branch": branch_code, "day": day_str}
        if last_key:
            params["lastKey"] = last_key
        payload = api_request_with_retry(
            "GET",
            "https://api.ristaapps.com/v1/inventory/item/activity/page",
            params=params,
            timeout=45
        )
        if isinstance(payload, list):
            batch = payload
        elif isinstance(payload, dict):
            batch = payload.get("data") or payload.get("items") or payload.get("activities") or []
        else:
            batch = []

        for entry in batch:
            if not isinstance(entry, dict):
                continue
            sku = str(entry.get("skuCode") or entry.get("itemCode") or "").strip()
            if not sku:
                continue

            item_name = str(entry.get("itemName") or entry.get("name") or sku).strip()
            opening_bal = parse_float(
                entry.get("openingBalance") if entry.get("openingBalance") is not None else entry.get("openingStock"),
                0.0
            )
            closing_bal = parse_float(
                entry.get("closingBalance") if entry.get("closingBalance") is not None else entry.get("closingStock"),
                0.0
            )

            sale_qty = 0.0
            total_out_qty = 0.0
            activities = entry.get("activities") or []
            if isinstance(activities, list):
                for act in activities:
                    if not isinstance(act, dict):
                        continue
                    act_type = str(act.get("type") or act.get("activityType") or "").strip().lower()
                    q = abs(parse_float(act.get("quantity") if act.get("quantity") is not None else act.get("qty"), 0.0))
                    if "sale" in act_type or "consum" in act_type:
                        sale_qty += q
                        total_out_qty += q
                    elif any(k in act_type for k in ("transfer out", "shrink", "wast", "damage", "issue")):
                        total_out_qty += q

            # Fallback if consumption is at top level rather than nested activities
            if sale_qty == 0.0 and entry.get("saleQuantity") is not None:
                sale_qty = abs(parse_float(entry.get("saleQuantity"), 0.0))
                total_out_qty = max(total_out_qty, sale_qty)

            rows.append({
                "branchCode": branch_code,
                "branchName": branch_name,
                "day": day_str,
                "RM SKU": sku,
                "Item Name": item_name,
                "Opening Stock": opening_bal,
                "Closing Stock": closing_bal,
                "Sale Consumption": sale_qty,
                "Total Out Qty": total_out_qty,
            })

        next_key = payload.get("lastKey") if isinstance(payload, dict) else None
        if not next_key or next_key in seen_keys or not batch:
            break
        seen_keys.add(next_key)
        last_key = next_key

    return rows


def fetch_raw_material_closing_stock(coco_branches, rm_catalog, now):
    """
    Pulls Raw Material Closing Stock from /v1/inventory/item/activity/page:
      - Yesterday (business_day - 1d): Primary Closing Stock & Yesterday Consumption
      - LW (business_day - 7d) & L2W (business_day - 14d): Historical daily consumption
        to calculate reliable Avg Daily Usage and Days Cover.
    """
    business_day = get_business_day(now)
    yest_str = (business_day - timedelta(days=1)).strftime("%Y-%m-%d")
    lw_str = (business_day - timedelta(days=7)).strftime("%Y-%m-%d")
    l2w_str = (business_day - timedelta(days=14)).strftime("%Y-%m-%d")

    log.info(
        "Fetching /v1/inventory/item/activity/page across %s COCO stores for Closing Stock (%s) & Usage (%s, %s)...",
        len(coco_branches), yest_str, lw_str, l2w_str
    )

    def fetch_day_all_stores(day_str):
        rows = []
        with ThreadPoolExecutor(max_workers=12) as pool:
            futures = [
                pool.submit(fetch_activity_page_for_branch_day, code, name, day_str)
                for code, name in coco_branches.items()
            ]
            for f in as_completed(futures):
                rows.extend(f.result())
        return pd.DataFrame(rows) if rows else pd.DataFrame(columns=[
            "branchCode", "branchName", "day", "RM SKU", "Item Name",
            "Opening Stock", "Closing Stock", "Sale Consumption", "Total Out Qty"
        ])

    yest_df = fetch_day_all_stores(yest_str)
    lw_df = fetch_day_all_stores(lw_str)
    l2w_df = fetch_day_all_stores(l2w_str)

    rm_skus = set(rm_catalog.keys())
    yest_rm = yest_df[yest_df["RM SKU"].isin(rm_skus)].copy()
    lw_rm = lw_df[lw_df["RM SKU"].isin(rm_skus)].copy()
    l2w_rm = l2w_df[l2w_df["RM SKU"].isin(rm_skus)].copy()

    # Deduplicate per (branchName, RM SKU) for yesterday's closing stock
    if not yest_rm.empty:
        yest_rm = yest_rm.drop_duplicates(subset=["branchName", "RM SKU"], keep="last")

    # Compute 3-day average daily consumption per (branchName, RM SKU)
    usage_frames = []
    for df_part, col_name in [(yest_rm, "Yest_Use"), (lw_rm, "LW_Use"), (l2w_rm, "L2W_Use")]:
        if not df_part.empty:
            grp = df_part.groupby(["branchName", "RM SKU"], as_index=False)["Sale Consumption"].sum()
            grp = grp.rename(columns={"Sale Consumption": col_name})
            usage_frames.append(grp)

    if usage_frames:
        usage_df = usage_frames[0]
        for nxt in usage_frames[1:]:
            usage_df = usage_df.merge(nxt, on=["branchName", "RM SKU"], how="outer")
        for c in ["Yest_Use", "LW_Use", "L2W_Use"]:
            if c not in usage_df.columns:
                usage_df[c] = 0.0
            usage_df[c] = usage_df[c].fillna(0.0)
        usage_df["Avg Daily Usage"] = (usage_df["Yest_Use"] + usage_df["LW_Use"] + usage_df["L2W_Use"]) / 3.0
    else:
        usage_df = pd.DataFrame(columns=["branchName", "RM SKU", "Yest_Use", "LW_Use", "L2W_Use", "Avg Daily Usage"])

    # Merge yesterday's closing stock with usage
    merged = yest_rm.merge(usage_df, on=["branchName", "RM SKU"], how="outer")
    merged["Opening Stock"] = merged["Opening Stock"].fillna(0.0)
    merged["Closing Stock"] = merged["Closing Stock"].fillna(0.0)
    merged["Yest_Use"] = merged["Yest_Use"].fillna(0.0)
    merged["Avg Daily Usage"] = merged["Avg Daily Usage"].fillna(0.0)

    # Keep only rows that exist in yesterday's store ledger OR had positive historical usage at that store
    merged = merged[(merged["day"].notna()) | (merged["Avg Daily Usage"] > 0)].copy()

    log.info(
        "Raw Material Closing Stock records: %s across %s COCO stores (Closing > 0: %s | Closing <= 0: %s)",
        len(merged),
        merged["branchName"].nunique() if not merged.empty else 0,
        int((merged["Closing Stock"] > 0).sum()) if not merged.empty else 0,
        int((merged["Closing Stock"] <= 0).sum()) if not merged.empty else 0,
    )
    return merged


def build_critical_rm_tables(rm_stock_df, rm_catalog, maps):
    """
    Identifies Critical Raw Material Closing Stock per store:
      - LESS STOCK : 0 < Closing Stock <= Min Stock OR Days Cover <= LOW_STOCK_DAYS
      - ZERO STOCK : Closing Stock <= 0 (for raw materials actively used at that store)
    """
    _, region_map, city_map, am_map, _, _, _, has_city = maps
    geo_col = "City" if has_city else "Region"
    geo_map = city_map if has_city else region_map

    if rm_stock_df.empty:
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), has_city

    alert_rows = []
    for _, r in rm_stock_df.iterrows():
        store = r["branchName"]
        rm_sku = r["RM SKU"]
        meta = rm_catalog.get(rm_sku, {})
        rm_name = meta.get("RM Name") or r.get("Item Name") or rm_sku
        rm_unit = meta.get("RM Unit") or ""
        min_stock = float(meta.get("RM Min Stock") or 0.0)

        opening_stk = float(r["Opening Stock"])
        closing_stk = float(r["Closing Stock"])
        yest_use = float(r["Yest_Use"])
        daily_use = float(r["Avg Daily Usage"])

        days_cover = (closing_stk / daily_use) if (closing_stk > 0 and daily_use > 0) else (0.0 if closing_stk <= 0 else None)

        status = None
        if closing_stk <= 0 and (daily_use > 0 or opening_stk > 0):
            status = "ZERO STOCK"
        elif closing_stk > 0:
            if (min_stock > 0 and closing_stk <= min_stock) or (days_cover is not None and days_cover <= LOW_STOCK_DAYS):
                status = "LESS STOCK"

        if status:
            alert_rows.append({
                "Store Name": store,
                geo_col: geo_map.get(store, "Unmapped"),
                "AM": am_map.get(store, "Unmapped"),
                "RM SKU": rm_sku,
                "Raw Material": rm_name,
                "Unit": rm_unit,
                "Opening Stock": round(opening_stk, 2),
                "Yesterday Used": round(yest_use, 2),
                "Closing Stock": round(closing_stk, 2),
                "Avg Daily Usage": round(daily_use, 2) if daily_use > 0 else None,
                "Days Cover": round(days_cover, 1) if days_cover is not None else None,
                "Stock Status": status,
            })

    rm_detail_df = pd.DataFrame(alert_rows)
    if rm_detail_df.empty:
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), has_city

    # Sort LESS STOCK (lowest Days Cover first) and ZERO STOCK (highest Avg Daily Usage first)
    rm_detail_df["StatusOrder"] = rm_detail_df["Stock Status"].map({"LESS STOCK": 0, "ZERO STOCK": 1}).fillna(2)
    rm_detail_df = (
        rm_detail_df.sort_values(
            by=["StatusOrder", "Days Cover", "Avg Daily Usage", "Store Name"],
            ascending=[True, True, False, True],
            na_position="last"
        )
        .drop(columns=["StatusOrder"])
        .reset_index(drop=True)
    )

    # Store-Wise Critical Raw Material Closing Stock Summary
    store_rows = []
    for (store, geo_val, am_val), part in rm_detail_df.groupby(["Store Name", geo_col, "AM"], dropna=False):
        less_cnt = int((part["Stock Status"] == "LESS STOCK").sum())
        zero_cnt = int((part["Stock Status"] == "ZERO STOCK").sum())
        sample_items = ", ".join(
            f"{row['Raw Material']} ({row['Closing Stock']:g} {row['Unit']})".strip()
            for _, row in part.head(4).iterrows()
        )
        if len(part) > 4:
            sample_items += f" (+{len(part) - 4} more)"

        store_rows.append({
            "Store Name": store,
            geo_col: geo_val,
            "AM": am_val,
            "Less Stock RMs": less_cnt,
            "Zero Stock RMs": zero_cnt,
            "Total Critical RMs": less_cnt + zero_cnt,
            "Critical Raw Materials (Closing Stock)": sample_items,
        })

    rm_store_summary_df = pd.DataFrame(store_rows).sort_values(
        by=["Total Critical RMs", "Zero Stock RMs", "Less Stock RMs", "Store Name"],
        ascending=[False, False, False, True]
    ).reset_index(drop=True)

    tot_rm_store = pd.DataFrame([{
        "Store Name": "TOTAL",
        geo_col: "",
        "AM": "",
        "Less Stock RMs": int(rm_store_summary_df["Less Stock RMs"].sum()),
        "Zero Stock RMs": int(rm_store_summary_df["Zero Stock RMs"].sum()),
        "Total Critical RMs": int(rm_store_summary_df["Total Critical RMs"].sum()),
        "Critical Raw Materials (Closing Stock)": "",
    }])
    rm_store_summary_df = pd.concat([rm_store_summary_df, tot_rm_store], ignore_index=True)

    # Consolidated Raw Material Rollup (Warehouse / Purchase View)
    rm_rollup_df = (
        rm_detail_df.groupby(["RM SKU", "Raw Material", "Unit"], as_index=False)
        .agg(
            **{
                "Less Stock Stores": ("Stock Status", lambda s: int((s == "LESS STOCK").sum())),
                "Zero Stock Stores": ("Stock Status", lambda s: int((s == "ZERO STOCK").sum())),
                "Total Critical Stores": ("Store Name", "nunique"),
                "Total Closing Stock": ("Closing Stock", "sum"),
                "Avg Daily Usage (All Stores)": ("Avg Daily Usage", "sum"),
            }
        )
        .sort_values(
            by=["Total Critical Stores", "Zero Stock Stores", "Less Stock Stores"],
            ascending=[False, False, False]
        )
        .reset_index(drop=True)
    )

    return rm_store_summary_df, rm_detail_df, rm_rollup_df, has_city


def fetch_branch_sales_page(branch_code, day):
    rows = []
    last_key = None
    seen_keys = set()
    while True:
        params = {"branch": branch_code, "day": day}
        if last_key:
            params["lastKey"] = last_key
        payload = api_request_with_retry(
            "GET",
            "https://api.ristaapps.com/v1/sales/page",
            params=params,
            timeout=45
        )
        batch = payload.get("data", []) if isinstance(payload, dict) else []
        if batch:
            rows.extend(batch)
        next_key = payload.get("lastKey") if isinstance(payload, dict) else None
        if not next_key or next_key in seen_keys or not batch:
            break
        seen_keys.add(next_key)
        last_key = next_key
    return rows


def fetch_out_of_stock_finished_products(coco_branches, product_catalog, maps, now):
    """
    Fetches Out-of-Stock Finished Products separately via Rista GET /v1/items/soldout
    across all active COCO stores, enriched with 3-week Avg Daily Sales from /v1/sales/page.
    """
    store_type, region_map, city_map, am_map, _, brand_map, _, has_city = maps
    geo_col = "City" if has_city else "Region"
    geo_map = city_map if has_city else region_map
    business_day = get_business_day(now)
    today_str = business_day.strftime("%Y-%m-%d")

    log.info("Fetching Out-of-Stock Finished Products via /v1/items/soldout across %s COCO stores...", len(coco_branches))

    def fetch_soldout_branch(code, name):
        rows = []
        last_key = None
        seen_keys = set()
        while True:
            params = {"branch": code, "day": today_str}
            if last_key:
                params["lastKey"] = last_key
            try:
                payload = api_request_with_retry("GET", "https://api.ristaapps.com/v1/items/soldout", params=params, timeout=30)
            except requests.HTTPError:
                break
            if isinstance(payload, list):
                batch = payload
            elif isinstance(payload, dict):
                batch = payload.get("data") or payload.get("items") or payload.get("soldOutItems") or []
            else:
                batch = []

            for it in batch:
                if not isinstance(it, dict):
                    continue
                sku = str(it.get("skuCode") or it.get("itemCode") or "").strip()
                item_name = str(it.get("shortName") or it.get("name") or it.get("longName") or sku).strip()
                cat = str(it.get("categoryName") or "").strip()
                channel = str(it.get("channel") or "").strip().upper()
                brand = brand_map.get(channel) or normalize_brand(it.get("brandName") or "")
                if sku or item_name:
                    rows.append({
                        "Store Name": name,
                        "Product SKU": sku,
                        "Product Name": item_name,
                        "Product Key": norm_text(item_name),
                        "Sheet Category": cat,
                        "Raw Brand": brand if brand in BRANDS else "",
                    })

            next_key = payload.get("lastKey") if isinstance(payload, dict) else None
            if not next_key or next_key in seen_keys or not batch:
                break
            seen_keys.add(next_key)
            last_key = next_key
        return rows

    soldout_rows = []
    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = [pool.submit(fetch_soldout_branch, code, name) for code, name in coco_branches.items()]
        for f in as_completed(futures):
            soldout_rows.extend(f.result())

    if not soldout_rows:
        log.info("No finished products marked Sold Out in /v1/items/soldout today.")
        return pd.DataFrame(), pd.DataFrame()

    so_df = pd.DataFrame(soldout_rows).drop_duplicates(subset=["Store Name", "Product SKU", "Product Key"], keep="first")

    # Fetch 3-week product sales (LW, L2W, L3W) to enrich Brand, Category, and Avg Daily Sales
    period_days = [
        (business_day - timedelta(days=7)).strftime("%Y-%m-%d"),
        (business_day - timedelta(days=14)).strftime("%Y-%m-%d"),
        (business_day - timedelta(days=21)).strftime("%Y-%m-%d"),
    ]
    branch_codes = list(coco_branches.keys())
    sales_records = []
    for day_str in period_days:
        invoices = []
        with ThreadPoolExecutor(max_workers=12) as pool:
            futures = [pool.submit(fetch_branch_sales_page, code, day_str) for code in branch_codes]
            for f in as_completed(futures):
                invoices.extend(f.result())
        for inv in invoices:
            if str(inv.get("status") or "").strip().lower() != "closed":
                continue
            b_code = str(inv.get("branchCode") or "").strip()
            b_name = coco_branches.get(b_code, str(inv.get("branchName") or "").strip())
            if str(store_type.get(b_name, "")).strip().upper() != "COCO":
                continue
            ch = str(inv.get("channel") or "").strip().upper()
            brand = brand_map.get(ch, "")
            if brand not in BRANDS:
                continue
            for item in inv.get("items") or []:
                net_sales = parse_float(item.get("netDiscountAmount"), 0.0) + parse_float(item.get("netAmount"), 0.0)
                sku = str(item.get("skuCode") or "").strip()
                p_name = str(item.get("shortName") or item.get("longName") or sku).strip()
                sales_records.append({
                    "Store Name": b_name,
                    "Product SKU": sku,
                    "Product Key": norm_text(p_name),
                    "Brand": brand,
                    "Category": str(item.get("categoryName") or "Uncategorized").strip() or "Uncategorized",
                    "Net Sales": net_sales,
                })

    sales_by_sku = {}
    sales_by_key = {}
    if sales_records:
        s_df = pd.DataFrame(sales_records)
        s_grp = s_df.groupby(["Store Name", "Product SKU", "Product Key"], as_index=False).agg({
            "Brand": "first",
            "Category": "first",
            "Net Sales": "sum",
        })
        s_grp["Avg Daily Sales"] = (s_grp["Net Sales"] / 3.0).clip(lower=0.0)
        for _, sr in s_grp.iterrows():
            if sr["Product SKU"]:
                sales_by_sku[(sr["Store Name"], sr["Product SKU"])] = sr
            if sr["Product Key"]:
                sales_by_key[(sr["Store Name"], sr["Product Key"])] = sr

    detail_rows = []
    for _, r in so_df.iterrows():
        store = r["Store Name"]
        sku = r["Product SKU"]
        pkey = r["Product Key"]
        cat_meta = product_catalog.get(sku, {})
        s_match = sales_by_sku.get((store, sku)) if sku else None
        if s_match is None:
            s_match = sales_by_key.get((store, pkey))

        brand = (
            r["Raw Brand"]
            or (s_match["Brand"] if s_match is not None else "")
            or cat_meta.get("Brand")
            or "Frozen Bottle"
        )
        category = (
            r["Sheet Category"]
            or (s_match["Category"] if s_match is not None else "")
            or cat_meta.get("Category")
            or "Uncategorized"
        )
        avg_sales = float(s_match["Avg Daily Sales"]) if s_match is not None else 0.0

        detail_rows.append({
            "Store Name": store,
            geo_col: geo_map.get(store, "Unmapped"),
            "AM": am_map.get(store, "Unmapped"),
            "Brand": brand,
            "Category": category,
            "Product SKU": sku,
            "Finished Product": r["Product Name"],
            "Avg Daily Sales (3W)": avg_sales,
        })

    prod_detail_df = pd.DataFrame(detail_rows).sort_values(
        by=["Avg Daily Sales (3W)", "Store Name", "Finished Product"],
        ascending=[False, True, True]
    ).reset_index(drop=True)

    # Store-Wise Out-of-Stock Finished Products Summary
    store_prod_rows = []
    for (store, geo_val, am_val), part in prod_detail_df.groupby(["Store Name", geo_col, "AM"], dropna=False):
        fb_cnt = int((part["Brand"] == "Frozen Bottle").sum())
        md_cnt = int((part["Brand"] == "Madno").sum())
        sample_prods = ", ".join(part["Finished Product"].head(4).tolist())
        if len(part) > 4:
            sample_prods += f" (+{len(part) - 4} more)"

        store_prod_rows.append({
            "Store Name": store,
            geo_col: geo_val,
            "AM": am_val,
            "Frozen Bottle OOS": fb_cnt,
            "Madno OOS": md_cnt,
            "Total OOS Products": len(part),
            "Avg Daily Sales (3W)": float(part["Avg Daily Sales (3W)"].sum()),
            "Out-of-Stock Products": sample_prods,
        })

    prod_store_summary_df = pd.DataFrame(store_prod_rows).sort_values(
        by=["Total OOS Products", "Avg Daily Sales (3W)", "Store Name"],
        ascending=[False, False, True]
    ).reset_index(drop=True)

    tot_prod_store = pd.DataFrame([{
        "Store Name": "TOTAL",
        geo_col: "",
        "AM": "",
        "Frozen Bottle OOS": int(prod_store_summary_df["Frozen Bottle OOS"].sum()),
        "Madno OOS": int(prod_store_summary_df["Madno OOS"].sum()),
        "Total OOS Products": int(prod_store_summary_df["Total OOS Products"].sum()),
        "Avg Daily Sales (3W)": float(prod_store_summary_df["Avg Daily Sales (3W)"].sum()),
        "Out-of-Stock Products": "",
    }])
    prod_store_summary_df = pd.concat([prod_store_summary_df, tot_prod_store], ignore_index=True)

    log.info(
        "Out-of-Stock Finished Products: %s items across %s COCO stores",
        len(prod_detail_df), prod_detail_df["Store Name"].nunique()
    )
    return prod_store_summary_df, prod_detail_df


def format_money(v):
    if pd.isna(v):
        return "-"
    return f"₹{float(v):,.0f}"


def format_num(v):
    if pd.isna(v):
        return "-"
    return f"{float(v):g}"


def render_html_table(df, int_cols=None, stock_cols=None, money_cols=None, header_bg="#1f4e78"):
    if df.empty:
        return "<p>No alerts recorded.</p>"

    int_cols = set(int_cols or [])
    stock_cols = set(stock_cols or [])
    money_cols = set(money_cols or [])

    th_style = (
        f"background:{header_bg};color:#fff;padding:8px;border:1px solid #d9d9d9;"
        "text-align:center;white-space:nowrap;"
    )
    header_html = "".join(f'<th style="{th_style}">{html.escape(str(c))}</th>' for c in df.columns)

    body_rows = []
    first_col = df.columns[0]
    for _, row in df.iterrows():
        is_total = str(row[first_col]).strip().upper() == "TOTAL"
        row_bg = "background:#eef2f7;font-weight:bold;" if is_total else ""
        cells = []
        for col in df.columns:
            raw_val = row[col]
            cell_style = f"padding:7px;border:1px solid #e5e5e5;white-space:nowrap;{row_bg}"
            text_align = "left"

            if col == "Stock Status":
                status_txt = str(raw_val or "").strip().upper()
                text_align = "center"
                if status_txt == "ZERO STOCK":
                    cell_style += "background:#fde8e8;color:#9b1c1c;font-weight:bold;"
                elif status_txt == "LESS STOCK":
                    cell_style += "background:#fef3c7;color:#92400e;font-weight:bold;"
                disp = status_txt or "-"
            elif col in stock_cols:
                text_align = "right"
                disp = format_num(raw_val)
                if pd.notna(raw_val) and float(raw_val) <= 0:
                    cell_style += "background:#fde8e8;color:#9b1c1c;font-weight:bold;"
                else:
                    cell_style += "background:#fef3c7;color:#92400e;font-weight:bold;"
            elif col in int_cols:
                text_align = "right"
                disp = f"{int(round(float(raw_val))):,}" if pd.notna(raw_val) else "0"
            elif col in money_cols:
                text_align = "right"
                disp = format_money(raw_val)
            elif col in {"Opening Stock", "Yesterday Used", "Total Closing Stock", "Avg Daily Usage", "Avg Daily Usage (All Stores)", "Days Cover"}:
                text_align = "right"
                disp = format_num(raw_val)
            else:
                disp = "-" if pd.isna(raw_val) or not str(raw_val).strip() else str(raw_val)
                if col in {"Critical Raw Materials (Closing Stock)", "Out-of-Stock Products"}:
                    cell_style = f"padding:7px;border:1px solid #e5e5e5;min-width:240px;max-width:400px;white-space:normal;{row_bg}"

            cells.append(f'<td style="{cell_style}text-align:{text_align};">{html.escape(disp)}</td>')
        body_rows.append(f"<tr>{''.join(cells)}</tr>")

    return (
        '<table style="border-collapse:collapse;font-family:Arial;font-size:12px;background:#fff;">'
        f"<thead><tr>{header_html}</tr></thead>"
        f"<tbody>{''.join(body_rows)}</tbody>"
        "</table>"
    )


def send_morning_email(
    rm_store_summary_df,
    rm_detail_df,
    rm_rollup_df,
    prod_store_summary_df,
    prod_detail_df,
    total_coco_stores,
    now
):
    user = os.environ["EMAIL_USER"]
    password = os.environ["EMAIL_PASS"]

    less_rm_count = int((rm_detail_df["Stock Status"] == "LESS STOCK").sum()) if not rm_detail_df.empty else 0
    zero_rm_count = int((rm_detail_df["Stock Status"] == "ZERO STOCK").sum()) if not rm_detail_df.empty else 0
    rm_alert_stores = (
        int(rm_store_summary_df[rm_store_summary_df["Store Name"] != "TOTAL"]["Store Name"].nunique())
        if not rm_store_summary_df.empty else 0
    )

    oos_prod_count = len(prod_detail_df)
    oos_prod_stores = (
        int(prod_store_summary_df[prod_store_summary_df["Store Name"] != "TOTAL"]["Store Name"].nunique())
        if not prod_store_summary_df.empty else 0
    )
    oos_sales_at_risk = float(prod_detail_df["Avg Daily Sales (3W)"].sum()) if not prod_detail_df.empty else 0.0

    rm_detail_view = rm_detail_df.head(100)
    prod_detail_view = prod_detail_df.head(100)

    body = f"""
    <div style="font-family:Arial;background:#f4f6f9;padding:20px;color:#222">
      <h1 style="color:#1f4e78">🌅 9:00 AM Critical Raw Material Closing Stock &amp; Out-of-Stock Products</h1>
      <p>Business date: <b>{get_business_day(now).strftime('%d %b %Y')}</b>
      | Report generated at: <b>{now.strftime('%I:%M %p')} IST</b></p>

      <div style="background:#fff;padding:16px;border-radius:8px;margin-bottom:18px">
        <h2>Executive Snapshot</h2>
        <p style="margin:6px 0;">
          <b>1. Raw Material Closing Stock (Critical):</b>
          <b>{rm_alert_stores} / {total_coco_stores}</b> COCO stores affected &nbsp;|&nbsp;
          <span style="color:#92400e;"><b>Less Stock RMs:</b> {less_rm_count}</span> &nbsp;|&nbsp;
          <span style="color:#9b1c1c;"><b>Zero Closing Stock RMs:</b> {zero_rm_count}</span>
        </p>
        <p style="margin:6px 0;">
          <b>2. Out-of-Stock Finished Products:</b>
          <b>{oos_prod_count}</b> items marked Sold Out across <b>{oos_prod_stores} / {total_coco_stores}</b> COCO stores &nbsp;|&nbsp;
          <b>Avg Daily Sales (3W):</b> <b>{format_money(oos_sales_at_risk)}</b>
        </p>
        <p style="font-size:11px;color:#666;margin-top:8px;">
          <b>LESS STOCK:</b> Closing Stock &gt; 0 but &le; {LOW_STOCK_DAYS:g} days cover (based on 3-day average inventory consumption) or at/below min stock. &nbsp;|&nbsp;
          <b>ZERO STOCK:</b> Closing Stock &le; 0 in Rista Inventory activity ledger.
        </p>
      </div>

      <!-- PART A: RAW MATERIAL CLOSING STOCK BY STORE (CRITICAL) -->
      <h2 style="color:#1f4e78;border-bottom:2px solid #1f4e78;padding-bottom:4px;">
        PART A: Raw Material Closing Stock by Store (Critical)
      </h2>

      <h3>1. Store-Wise Critical Raw Material Closing Stock Summary ({rm_alert_stores} Stores)</h3>
      <div style="overflow-x:auto;">
        {render_html_table(
            rm_store_summary_df,
            int_cols=["Less Stock RMs", "Zero Stock RMs", "Total Critical RMs"],
            header_bg="#1f4e78"
        )}
      </div>
      <br/>

      <h3>2. Store-Wise Critical Raw Material Closing Stock Details (Showing {len(rm_detail_view)} of {len(rm_detail_df)})</h3>
      <div style="overflow-x:auto;">
        {render_html_table(
            rm_detail_view,
            stock_cols=["Closing Stock"],
            header_bg="#1f4e78"
        )}
      </div>
      <br/>

      <h3>3. Consolidated Critical Raw Material Rollup (Warehouse / Indent View)</h3>
      <div style="overflow-x:auto;">
        {render_html_table(
            rm_rollup_df,
            int_cols=["Less Stock Stores", "Zero Stock Stores", "Total Critical Stores"],
            header_bg="#1f4e78"
        )}
      </div>
      <br/>

      <!-- PART B: FINISHED PRODUCTS OUT OF STOCK (SEPARATE SECTION) -->
      <h2 style="color:#6a1b9a;border-bottom:2px solid #6a1b9a;padding-bottom:4px;margin-top:28px;">
        PART B: Out-of-Stock Finished Products by Store
      </h2>

      <h3>4. Store-Wise Out-of-Stock Finished Products Summary ({oos_prod_stores} Stores)</h3>
      <div style="overflow-x:auto;">
        {render_html_table(
            prod_store_summary_df,
            int_cols=["Frozen Bottle OOS", "Madno OOS", "Total OOS Products"],
            money_cols=["Avg Daily Sales (3W)"],
            header_bg="#6a1b9a"
        )}
      </div>
      <br/>

      <h3>5. Store-Wise Out-of-Stock Finished Products List (Showing {len(prod_detail_view)} of {len(prod_detail_df)})</h3>
      <div style="overflow-x:auto;">
        {render_html_table(
            prod_detail_view,
            money_cols=["Avg Daily Sales (3W)"],
            header_bg="#6a1b9a"
        )}
      </div>
    </div>
    """

    msg = MIMEMultipart("alternative")
    msg["From"] = user
    msg["To"] = RECIPIENT_EMAIL
    msg["Subject"] = f"🌅 Morning Critical RM Closing Stock & OOS Products - {get_business_day(now).strftime('%d %b %Y')}"
    msg.attach(MIMEText(body, "html", "utf-8"))

    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
        server.starttls()
        server.login(user, password)
        server.sendmail(user, [RECIPIENT_EMAIL], msg.as_string())
    log.info("Morning Stock Alert email sent exclusively to %s", RECIPIENT_EMAIL)


def run_morning_stock_alert():
    now = ist_now()
    client = get_gspread_client()
    maps = read_master_maps(client)
    store_type = maps[0]
    sheet_branch_codes = maps[6]

    rm_catalog, product_catalog = fetch_inventory_catalog()
    coco_branches = get_coco_branches(store_type, sheet_branch_codes)

    # Part A: Raw Material Closing Stock by Store (Critical)
    rm_stock_df = fetch_raw_material_closing_stock(coco_branches, rm_catalog, now)
    rm_store_summary_df, rm_detail_df, rm_rollup_df, _ = build_critical_rm_tables(
        rm_stock_df, rm_catalog, maps
    )

    # Part B: Out-of-Stock Finished Products by Store (Separate)
    prod_store_summary_df, prod_detail_df = fetch_out_of_stock_finished_products(
        coco_branches, product_catalog, maps, now
    )

    log.info(
        "Morning Report Ready -> Critical RM Stores: %s (Less Stock: %s, Zero Stock: %s) | OOS Finished Products: %s across %s stores",
        len(rm_store_summary_df) - 1 if not rm_store_summary_df.empty else 0,
        int((rm_detail_df["Stock Status"] == "LESS STOCK").sum()) if not rm_detail_df.empty else 0,
        int((rm_detail_df["Stock Status"] == "ZERO STOCK").sum()) if not rm_detail_df.empty else 0,
        len(prod_detail_df),
        prod_detail_df["Store Name"].nunique() if not prod_detail_df.empty else 0,
    )

    send_morning_email(
        rm_store_summary_df=rm_store_summary_df,
        rm_detail_df=rm_detail_df,
        rm_rollup_df=rm_rollup_df,
        prod_store_summary_df=prod_store_summary_df,
        prod_detail_df=prod_detail_df,
        total_coco_stores=len(coco_branches),
        now=now,
    )


if __name__ == "__main__":
    run_morning_stock
