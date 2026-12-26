"""
Hourly Intraday Moving Raw-Material Stock (Zero / Critical / Less) &
Out-of-Stock Finished Products Alert — Tiered Email Distribution
-----------------------------------------------------------------------------
Email Routing (from Sales Dashboard > Help Sheet G:N):
  1. Overall Report      -> mis2@frozenbottle.in, faraz@frozenbottle.in
  2. Store-Level by AM   -> Each store's AM Mail (Col J), filtered to that AM's stores
  3. Region-Wise by TM   -> Each Region's TM Mail (Col K), filtered to that TM's stores

Intraday Stock & Sales Logic:
  - Fetches Rista GET /v1/inventory/item/activity/page for:
      * Today (live intraday Closing Stock & Today Used qty)
      * Yesterday (carry-forward Closing Stock for items with no movement yet today)
      * Last Week (-7d) Sales Qty & Sales Cost (benchmark & sorting)
  - Excludes zero / non-moving stock (LW Sales Qty <= 0).
  - Classifies moving RMs per COCO store into 3 alert tiers:
      * ZERO STOCK     : Live Closing Stock <= 0
      * CRITICAL STOCK : 0 < Live Closing Stock < 1.0 day of LW Sales Qty (< 1x LW Sales Qty)
      * LESS STOCK     : 1.0 to 2.0 days of LW Sales Qty (or <= configured Min Stock)
  - Threads all same-day hourly alerts into one Gmail thread per recipient group.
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
log = logging.getLogger("hourly_stock_alert")

OVERALL_RECIPIENTS = ["mis2@frozenbottle.in", "faraz@frozenbottle.in"]
SALES_MASTER_SHEET_NAME = "Sales Dashboard"
BRANDS = ["Frozen Bottle", "Madno"]
BRAND_ALIAS_MAP = {
    "fb": "Frozen Bottle",
    "frozen bottle": "Frozen Bottle",
    "madno": "Madno",
    "md": "Madno",
}

CRITICAL_DAYS_COVER = 1.0  # < 1.0 day of LW Sales Qty -> CRITICAL STOCK
LESS_DAYS_COVER = 2.0      # <= 2.0 days of LW Sales Qty -> LESS STOCK
TOP_DETAIL_ITEMS = 200     # Top 200 moving items sorted by LW Sales Cost descending


def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)


def norm_text(value):
    return " ".join(str(value or "").strip().casefold().split())


def slugify(value):
    return re.sub(r"[^a-z0-9]+", "-", str(value or "").strip().lower()).strip("-") or "default"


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


def parse_emails(raw_value):
    """Extracts clean, valid lowercase email addresses from a cell."""
    if not raw_value:
        return []
    emails = []
    for part in str(raw_value).replace(";", ",").split(","):
        addr = part.strip().lower()
        if "@" in addr and "." in addr.split("@")[-1] and " " not in addr:
            if addr not in emails:
                emails.append(addr)
    return emails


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

    am_mail_col = next((c for c in branch_master.columns if c.lower() in {"am mail", "am email"}), None)
    am_mail_map = (
        dict(zip(branch_master["Store Name"], branch_master[am_mail_col]))
        if am_mail_col else {}
    )

    tm_mail_col = next((c for c in branch_master.columns if c.lower() in {"tm mail", "tm email"}), None)
    tm_mail_map = (
        dict(zip(branch_master["Store Name"], branch_master[tm_mail_col]))
        if tm_mail_col else {}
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

    return {
        "store_type": store_type,
        "region_map": region_map,
        "city_map": city_map,
        "am_map": am_map,
        "am_mail_map": am_mail_map,
        "tm_mail_map": tm_mail_map,
        "source_map": source_map,
        "brand_map": brand_map,
        "sheet_branch_codes": sheet_branch_codes,
        "has_city": bool(city_col),
    }


def fetch_inventory_catalog():
    """
    Fetches Rista /v1/inventory/items to separate:
      - rm_catalog: Raw Material SKUs (used in BOM materials) + unit cost & metadata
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

        unit_cost = 0.0
        for c_field in ("costPrice", "unitCost", "averageCost", "purchasePrice", "buyingPrice", "cost"):
            if it.get(c_field) is not None:
                c_val = parse_float(it.get(c_field), 0.0)
                if c_val > 0:
                    unit_cost = c_val
                    break

        raw_item_map[sku] = {
            "name": name,
            "category": cat,
            "unit": unit,
            "status": status,
            "minStock": min_stock,
            "unitCost": unit_cost,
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
                            "unitCost": parse_float(mat.get("cost") or mat.get("unitCost"), 0.0),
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
            "RM Unit Cost": info.get("unitCost", 0.0),
        }

    log.info(
        "Catalog loaded: %s active BOM Raw Material SKUs | %s total catalog items",
        len(rm_catalog), len(product_catalog)
    )
    return rm_catalog, product_catalog


def get_coco_branches(maps):
    store_type = maps["store_type"]
    sheet_branch_codes = maps["sheet_branch_codes"]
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
    Extracts openingBalance, closingBalance, Sales Qty, and Sales Cost.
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
            entry_unit_cost = parse_float(
                entry.get("unitCost") or entry.get("averageCost") or entry.get("costPrice"),
                0.0
            )

            sale_qty = 0.0
            sale_cost = 0.0
            activities = entry.get("activities") or []
            if isinstance(activities, list):
                for act in activities:
                    if not isinstance(act, dict):
                        continue
                    act_type = str(act.get("type") or act.get("activityType") or "").strip().lower()
                    if "sale" in act_type or "consum" in act_type:
                        q = abs(parse_float(act.get("quantity") if act.get("quantity") is not None else act.get("qty"), 0.0))
                        c = abs(parse_float(
                            act.get("cost") if act.get("cost") is not None else (
                                act.get("totalCost") if act.get("totalCost") is not None else act.get("amount")
                            ),
                            0.0
                        ))
                        sale_qty += q
                        sale_cost += c

            if sale_qty == 0.0:
                for field in ("saleQuantity", "salesQuantity", "consumedQuantity", "consumption"):
                    if entry.get(field) is not None:
                        sale_qty = abs(parse_float(entry.get(field), 0.0))
                        break

            if sale_cost == 0.0:
                for c_field in ("saleCost", "salesCost", "consumedCost", "consumptionCost"):
                    if entry.get(c_field) is not None:
                        sale_cost = abs(parse_float(entry.get(c_field), 0.0))
                        break

            rows.append({
                "branchCode": branch_code,
                "branchName": branch_name,
                "day": day_str,
                "RM SKU": sku,
                "Item Name": item_name,
                "Opening Stock": opening_bal,
                "Closing Stock": closing_bal,
                "Entry Unit Cost": entry_unit_cost,
                "Sales Qty": sale_qty,
                "Sales Cost": sale_cost,
            })

        next_key = payload.get("lastKey") if isinstance(payload, dict) else None
        if not next_key or next_key in seen_keys or not batch:
            break
        seen_keys.add(next_key)
        last_key = next_key

    return rows


def fetch_intraday_raw_material_stock_and_lw_sales(coco_branches, rm_catalog, now):
    """
    Pulls live intraday Raw Material stock & Last Week Sales Qty / Sales Cost:
      - Today (business_day)       : Live intraday Opening Stock, Today Used, and Live Closing Stock
      - Yesterday (business_day-1d): Carry-forward Closing Stock for items with no movement yet today
      - Last Week (business_day-7d): Last Week Sales Qty & Sales Cost (LW Sales Cost)
    """
    business_day = get_business_day(now)
    today_str = business_day.strftime("%Y-%m-%d")
    yest_str = (business_day - timedelta(days=1)).strftime("%Y-%m-%d")
    lw_str = (business_day - timedelta(days=7)).strftime("%Y-%m-%d")

    log.info(
        "Fetching /v1/inventory/item/activity/page across %s COCO stores for Live Stock (%s, carry-forward %s) & LW Sales Cost (%s)...",
        len(coco_branches), today_str, yest_str, lw_str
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
            "Opening Stock", "Closing Stock", "Entry Unit Cost", "Sales Qty", "Sales Cost"
        ])

    today_df = fetch_day_all_stores(today_str)
    yest_df = fetch_day_all_stores(yest_str)
    lw_df = fetch_day_all_stores(lw_str)

    rm_skus = set(rm_catalog.keys())
    today_rm = today_df[today_df["RM SKU"].isin(rm_skus)].copy()
    yest_rm = yest_df[yest_df["RM SKU"].isin(rm_skus)].copy()
    lw_rm = lw_df[lw_df["RM SKU"].isin(rm_skus)].copy()

    if not today_rm.empty:
        today_grp = (
            today_rm.groupby(["branchName", "RM SKU"], as_index=False)
            .agg({
                "Item Name": "first",
                "Opening Stock": "first",
                "Closing Stock": "last",
                "Entry Unit Cost": "max",
                "Sales Qty": "sum",
            })
            .rename(columns={
                "Item Name": "Item Name_td",
                "Opening Stock": "Today Opening Stock",
                "Closing Stock": "Today Closing Stock",
                "Entry Unit Cost": "Entry Unit Cost_td",
                "Sales Qty": "Today Used",
            })
        )
        today_grp["Has Today Activity"] = True
    else:
        today_grp = pd.DataFrame(columns=[
            "branchName", "RM SKU", "Item Name_td", "Today Opening Stock",
            "Today Closing Stock", "Entry Unit Cost_td", "Today Used", "Has Today Activity"
        ])

    if not yest_rm.empty:
        yest_grp = (
            yest_rm.groupby(["branchName", "RM SKU"], as_index=False)
            .agg({
                "Item Name": "first",
                "Closing Stock": "last",
                "Entry Unit Cost": "max",
            })
            .rename(columns={
                "Item Name": "Item Name_yd",
                "Closing Stock": "Yest Closing Stock",
                "Entry Unit Cost": "Entry Unit Cost_yd",
            })
        )
    else:
        yest_grp = pd.DataFrame(columns=[
            "branchName", "RM SKU", "Item Name_yd", "Yest Closing Stock", "Entry Unit Cost_yd"
        ])

    if not lw_rm.empty:
        lw_grp = (
            lw_rm.groupby(["branchName", "RM SKU"], as_index=False)
            .agg({
                "Item Name": "first",
                "Entry Unit Cost": "max",
                "Sales Qty": "sum",
                "Sales Cost": "sum",
            })
            .rename(columns={
                "Item Name": "Item Name_lw",
                "Entry Unit Cost": "Entry Unit Cost_lw",
                "Sales Qty": "LW Sales Qty",
                "Sales Cost": "LW Sales Cost",
            })
        )
    else:
        lw_grp = pd.DataFrame(columns=[
            "branchName", "RM SKU", "Item Name_lw", "Entry Unit Cost_lw", "LW Sales Qty", "LW Sales Cost"
        ])

    merged = (
        lw_grp
        .merge(today_grp, on=["branchName", "RM SKU"], how="left")
        .merge(yest_grp, on=["branchName", "RM SKU"], how="left")
    )

    merged["Item Name"] = (
        merged["Item Name_td"]
        .fillna(merged["Item Name_yd"])
        .fillna(merged["Item Name_lw"])
        .fillna("")
    )
    merged["Has Today Activity"] = merged["Has Today Activity"].fillna(False)
    merged["Today Used"] = merged["Today Used"].fillna(0.0)
    merged["Yest Closing Stock"] = merged["Yest Closing Stock"].fillna(0.0)

    # Opening Stock today = Today Opening Stock if active today, else Yesterday's Closing Stock
    merged["Opening Stock"] = merged["Today Opening Stock"].where(
        merged["Has Today Activity"], merged["Yest Closing Stock"]
    ).fillna(0.0)

    # Live Closing Stock = Today's live Closing Stock if active today, else Yesterday's Closing Stock
    merged["Closing Stock"] = merged["Today Closing Stock"].where(
        merged["Has Today Activity"], merged["Yest Closing Stock"]
    ).fillna(0.0)

    merged["LW Sales Qty"] = merged["LW Sales Qty"].fillna(0.0)
    merged["LW Sales Cost"] = merged["LW Sales Cost"].fillna(0.0)
    merged["Entry Unit Cost"] = merged[["Entry Unit Cost_td", "Entry Unit Cost_yd", "Entry Unit Cost_lw"]].fillna(0.0).max(axis=1)

    def resolve_lw_cost(row):
        cost = float(row["LW Sales Cost"])
        if cost > 0:
            return cost
        qty = float(row["LW Sales Qty"])
        if qty <= 0:
            return 0.0
        u_cost = float(row["Entry Unit Cost"]) or float(rm_catalog.get(row["RM SKU"], {}).get("RM Unit Cost", 0.0))
        return qty * u_cost

    merged["LW Sales Cost"] = merged.apply(resolve_lw_cost, axis=1)

    # Exclude zero / non-moving items (must have LW Sales Qty > 0)
    moving_df = merged[merged["LW Sales Qty"].round(2) > 0].copy()

    log.info(
        "Intraday Moving RM records (LW Sales Qty > 0): %s across %s COCO stores (Total LW Sales Cost: ₹%.0f)",
        len(moving_df),
        moving_df["branchName"].nunique() if not moving_df.empty else 0,
        float(moving_df["LW Sales Cost"].sum()) if not moving_df.empty else 0.0,
    )
    return moving_df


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


def fetch_all_oos_finished_products(coco_branches, product_catalog, maps, now):
    """
    Fetches live Out-of-Stock Finished Products across all COCO stores via GET /v1/items/soldout,
    enriched with Brand, Category, and 3-week Avg Daily Sales from /v1/sales/page.
    """
    store_type = maps["store_type"]
    region_map = maps["region_map"]
    city_map = maps["city_map"]
    am_map = maps["am_map"]
    brand_map = maps["brand_map"]
    has_city = maps["has_city"]

    geo_col = "City" if has_city else "Region"
    geo_map = city_map if has_city else region_map
    business_day = get_business_day(now)
    today_str = business_day.strftime("%Y-%m-%d")

    log.info("Fetching live Out-of-Stock Finished Products via /v1/items/soldout across %s COCO stores...", len(coco_branches))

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
        log.info("No finished products marked Sold Out in /v1/items/soldout right now.")
        return pd.DataFrame()

    so_df = pd.DataFrame(soldout_rows).drop_duplicates(subset=["Store Name", "Product SKU", "Product Key"], keep="first")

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

    prod_detail_all = pd.DataFrame(detail_rows).sort_values(
        by=["Avg Daily Sales (3W)", "Store Name", "Finished Product"],
        ascending=[False, True, True]
    ).reset_index(drop=True)

    log.info(
        "Out-of-Stock Finished Products: %s items across %s COCO stores",
        len(prod_detail_all), prod_detail_all["Store Name"].nunique()
    )
    return prod_detail_all


def build_report_tables_for_stores(target_stores, moving_rm_all, prod_detail_all, rm_catalog, maps):
    """
    Builds all 5 report tables filtered exclusively to `target_stores`.
    Used identically for:
      - Overall Report (all COCO stores)
      - Store-Level AM Report (stores under that AM Mail)
      - Region-Wise TM Report (stores under that TM Mail)
    """
    region_map = maps["region_map"]
    city_map = maps["city_map"]
    am_map = maps["am_map"]
    has_city = maps["has_city"]
    geo_col = "City" if has_city else "Region"
    geo_map = city_map if has_city else region_map

    target_set = set(target_stores)

    # --- PART A: Moving Raw Material Alerts ---
    sub_rm = moving_rm_all[moving_rm_all["branchName"].isin(target_set)].copy() if not moving_rm_all.empty else pd.DataFrame()
    alert_rows = []
    for _, r in sub_rm.iterrows():
        store = r["branchName"]
        rm_sku = r["RM SKU"]
        meta = rm_catalog.get(rm_sku, {})
        rm_name = meta.get("RM Name") or r.get("Item Name") or rm_sku
        rm_unit = meta.get("RM Unit") or ""
        min_stock = round(float(meta.get("RM Min Stock") or 0.0), 2)

        opening_stk = round(float(r["Opening Stock"]), 2)
        today_used = round(float(r["Today Used"]), 2)
        closing_stk = round(float(r["Closing Stock"]), 2)
        lw_sales = round(float(r["LW Sales Qty"]), 2)
        lw_cost = round(float(r["LW Sales Cost"]), 2)

        if lw_sales <= 0:
            continue

        days_cover = round(closing_stk / lw_sales, 2) if closing_stk > 0 else 0.0

        status = None
        if closing_stk <= 0:
            status = "ZERO STOCK"
        elif closing_stk < (CRITICAL_DAYS_COVER * lw_sales):
            status = "CRITICAL STOCK"
        elif closing_stk <= (LESS_DAYS_COVER * lw_sales) or (min_stock > 0 and closing_stk <= min_stock):
            status = "LESS STOCK"

        if status:
            alert_rows.append({
                "Store Name": store,
                geo_col: geo_map.get(store, "Unmapped"),
                "AM": am_map.get(store, "Unmapped"),
                "RM SKU": rm_sku,
                "Raw Material": rm_name,
                "Unit": rm_unit,
                "LW Sales Qty": lw_sales,
                "LW Sales Cost": lw_cost,
                "Opening Stock": opening_stk,
                "Today Used": today_used,
                "Live Stock": closing_stk,
                "Days Cover": days_cover,
                "Stock Status": status,
            })

    rm_detail_all = pd.DataFrame(alert_rows)
    if not rm_detail_all.empty:
        rm_detail_all = rm_detail_all.sort_values(
            by=["LW Sales Cost", "LW Sales Qty", "Days Cover", "Store Name"],
            ascending=[False, False, True, True]
        ).reset_index(drop=True)

        rm_detail_top200 = rm_detail_all.head(TOP_DETAIL_ITEMS).copy()

        # 1. Store-Wise Moving RM Stock Alert Summary
        store_rows = []
        for (store, geo_val, am_val), part in rm_detail_all.groupby(["Store Name", geo_col, "AM"], dropna=False):
            zero_cnt = int((part["Stock Status"] == "ZERO STOCK").sum())
            crit_cnt = int((part["Stock Status"] == "CRITICAL STOCK").sum())
            less_cnt = int((part["Stock Status"] == "LESS STOCK").sum())

            top_items = ", ".join(
                f"{row['Raw Material']} (Live: {row['Live Stock']:g} {row['Unit']} | LW Cost: ₹{row['LW Sales Cost']:,.0f})".strip()
                for _, row in part.head(4).iterrows()
            )
            if len(part) > 4:
                top_items += f" (+{len(part) - 4} more)"

            store_rows.append({
                "Store Name": store,
                geo_col: geo_val,
                "AM": am_val,
                "Zero Stock RMs": zero_cnt,
                "Critical Stock RMs": crit_cnt,
                "Less Stock RMs": less_cnt,
                "Total Alert RMs": zero_cnt + crit_cnt + less_cnt,
                "Affected LW Sales Cost": float(part["LW Sales Cost"].sum()),
                "Top Moving Alert RMs (by LW Sales Cost)": top_items,
            })

        rm_store_summary_df = pd.DataFrame(store_rows).sort_values(
            by=["Affected LW Sales Cost", "Zero Stock RMs", "Critical Stock RMs", "Less Stock RMs"],
            ascending=[False, False, False, False]
        ).reset_index(drop=True)

        tot_rm_store = pd.DataFrame([{
            "Store Name": "TOTAL",
            geo_col: "",
            "AM": "",
            "Zero Stock RMs": int(rm_store_summary_df["Zero Stock RMs"].sum()),
            "Critical Stock RMs": int(rm_store_summary_df["Critical Stock RMs"].sum()),
            "Less Stock RMs": int(rm_store_summary_df["Less Stock RMs"].sum()),
            "Total Alert RMs": int(rm_store_summary_df["Total Alert RMs"].sum()),
            "Affected LW Sales Cost": float(rm_store_summary_df["Affected LW Sales Cost"].sum()),
            "Top Moving Alert RMs (by LW Sales Cost)": "",
        }])
        rm_store_summary_df = pd.concat([rm_store_summary_df, tot_rm_store], ignore_index=True)

        # 3. RM-Wise Stores Facing Stock Issue (All Affected Store Names Listed)
        status_rank = {"ZERO STOCK": 0, "CRITICAL STOCK": 1, "LESS STOCK": 2}
        short_tag = {"ZERO STOCK": "Zero", "CRITICAL STOCK": "Critical", "LESS STOCK": "Less"}

        rm_rollup_rows = []
        for (rm_sku, rm_name, rm_unit), part in rm_detail_all.groupby(["RM SKU", "Raw Material", "Unit"], dropna=False):
            part_sorted = part.assign(_rank=part["Stock Status"].map(status_rank).fillna(3)).sort_values(
                by=["_rank", "LW Sales Cost", "Live Stock", "Store Name"],
                ascending=[True, False, True, True]
            )
            zero_stores = int((part["Stock Status"] == "ZERO STOCK").sum())
            crit_stores = int((part["Stock Status"] == "CRITICAL STOCK").sum())
            less_stores = int((part["Stock Status"] == "LESS STOCK").sum())

            all_store_labels = ", ".join(
                f"{row['Store Name']} ({row['Live Stock']:g} - {short_tag.get(row['Stock Status'], row['Stock Status'])})"
                for _, row in part_sorted.iterrows()
            )

            rm_rollup_rows.append({
                "RM SKU": rm_sku,
                "Raw Material": rm_name,
                "Unit": rm_unit,
                "Total LW Sales Qty": round(float(part["LW Sales Qty"].sum()), 2),
                "Total LW Sales Cost": float(part["LW Sales Cost"].sum()),
                "Zero Stock Stores": zero_stores,
                "Critical Stock Stores": crit_stores,
                "Less Stock Stores": less_stores,
                "Total Issue Stores": int(part["Store Name"].nunique()),
                "All Stores Facing Issue (Live Stock & Status)": all_store_labels,
            })

        rm_rollup_df = pd.DataFrame(rm_rollup_rows).sort_values(
            by=["Total LW Sales Cost", "Total Issue Stores", "Zero Stock Stores"],
            ascending=[False, False, False]
        ).reset_index(drop=True)
    else:
        rm_detail_top200 = pd.DataFrame()
        rm_store_summary_df = pd.DataFrame()
        rm_rollup_df = pd.DataFrame()

    # --- PART B: Out-of-Stock Finished Products ---
    sub_prod = (
        prod_detail_all[prod_detail_all["Store Name"].isin(target_set)].copy().reset_index(drop=True)
        if not prod_detail_all.empty else pd.DataFrame()
    )
    if not sub_prod.empty:
        store_prod_rows = []
        for (store, geo_val, am_val), part in sub_prod.groupby(["Store Name", geo_col, "AM"], dropna=False):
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
            by=["Avg Daily Sales (3W)", "Total OOS Products", "Store Name"],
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
    else:
        prod_store_summary_df = pd.DataFrame()

    return {
        "rm_store_summary_df": rm_store_summary_df,
        "rm_detail_top200_df": rm_detail_top200,
        "rm_rollup_df": rm_rollup_df,
        "total_moving_alerts": len(rm_detail_all),
        "prod_store_summary_df": prod_store_summary_df,
        "prod_detail_df": sub_prod,
        "total_scope_stores": len(target_set),
    }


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
                elif status_txt == "CRITICAL STOCK":
                    cell_style += "background:#ffedd5;color:#9a3412;font-weight:bold;"
                elif status_txt == "LESS STOCK":
                    cell_style += "background:#fef9c3;color:#854d0e;font-weight:bold;"
                disp = status_txt or "-"
            elif col in stock_cols:
                text_align = "right"
                disp = format_num(raw_val)
                st_label = str(row.get("Stock Status") or "").strip().upper()
                if st_label == "ZERO STOCK" or (pd.notna(raw_val) and float(raw_val) <= 0):
                    cell_style += "background:#fde8e8;color:#9b1c1c;font-weight:bold;"
                elif st_label == "CRITICAL STOCK":
                    cell_style += "background:#ffedd5;color:#9a3412;font-weight:bold;"
                else:
                    cell_style += "background:#fef9c3;color:#854d0e;font-weight:bold;"
            elif col in int_cols:
                text_align = "right"
                disp = f"{int(round(float(raw_val))):,}" if pd.notna(raw_val) else "0"
            elif col in money_cols:
                text_align = "right"
                disp = format_money(raw_val)
                if col in {"LW Sales Cost", "Affected LW Sales Cost", "Total LW Sales Cost"}:
                    cell_style += "font-weight:bold;"
            elif col in {"LW Sales Qty", "Total LW Sales Qty", "Opening Stock", "Today Used", "Days Cover"}:
                text_align = "right"
                disp = format_num(raw_val)
            else:
                disp = "-" if pd.isna(raw_val) or not str(raw_val).strip() else str(raw_val)
                if col == "All Stores Facing Issue (Live Stock & Status)":
                    cell_style = f"padding:7px;border:1px solid #e5e5e5;min-width:340px;max-width:560px;white-space:normal;line-height:1.4;{row_bg}"
                elif col in {"Top Moving Alert RMs (by LW Sales Cost)", "Out-of-Stock Products"}:
                    cell_style = f"padding:7px;border:1px solid #e5e5e5;min-width:240px;max-width:420px;white-space:normal;{row_bg}"

            cells.append(f'<td style="{cell_style}text-align:{text_align};">{html.escape(disp)}</td>')
        body_rows.append(f"<tr>{''.join(cells)}</tr>")

    return (
        '<table style="border-collapse:collapse;font-family:Arial;font-size:12px;background:#fff;">'
        f"<thead><tr>{header_html}</tr></thead>"
        f"<tbody>{''.join(body_rows)}</tbody>"
        "</table>"
    )


def build_email_html(report_data, scope_title, scope_subtitle, now):
    rm_store_summary_df = report_data["rm_store_summary_df"]
    rm_detail_top200_df = report_data["rm_detail_top200_df"]
    rm_rollup_df = report_data["rm_rollup_df"]
    total_moving_alerts = report_data["total_moving_alerts"]
    prod_store_summary_df = report_data["prod_store_summary_df"]
    prod_detail_df = report_data["prod_detail_df"]
    total_scope_stores = report_data["total_scope_stores"]

    if not rm_store_summary_df.empty and "TOTAL" in rm_store_summary_df["Store Name"].values:
        tot_row = rm_store_summary_df[rm_store_summary_df["Store Name"] == "TOTAL"].iloc[0]
        zero_rm_count = int(tot_row["Zero Stock RMs"])
        crit_rm_count = int(tot_row["Critical Stock RMs"])
        less_rm_count = int(tot_row["Less Stock RMs"])
        total_lw_cost_at_risk = float(tot_row["Affected LW Sales Cost"])
        rm_alert_stores = int(rm_store_summary_df[rm_store_summary_df["Store Name"] != "TOTAL"]["Store Name"].nunique())
    else:
        zero_rm_count = crit_rm_count = less_rm_count = rm_alert_stores = 0
        total_lw_cost_at_risk = 0.0

    oos_prod_count = len(prod_detail_df)
    oos_prod_stores = (
        int(prod_store_summary_df[prod_store_summary_df["Store Name"] != "TOTAL"]["Store Name"].nunique())
        if not prod_store_summary_df.empty else 0
    )
    oos_sales_at_risk = float(prod_detail_df["Avg Daily Sales (3W)"].sum()) if not prod_detail_df.empty else 0.0
    prod_detail_view = prod_detail_df.head(100)

    return f"""
    <div style="font-family:Arial;background:#f4f6f9;padding:20px;color:#222">
      <h1 style="color:#1f4e78;margin-bottom:4px;">⏱️ {html.escape(scope_title)}</h1>
      <p style="margin-top:0;color:#444;">
        <b>Scope:</b> {html.escape(scope_subtitle)} &nbsp;|&nbsp;
        <b>Business date:</b> {get_business_day(now).strftime('%d %b %Y')} &nbsp;|&nbsp;
        <b>Hourly Snapshot:</b> {now.strftime('%I:%M %p')} IST
      </p>

      <div style="background:#fff;padding:16px;border-radius:8px;margin-bottom:18px">
        <h2>Live Hourly Snapshot ({now.strftime('%I:%M %p')} IST)</h2>
        <p style="margin:6px 0;">
          <b>1. Moving Raw Materials (LW Sales Qty &gt; 0):</b>
          <b>{rm_alert_stores} / {total_scope_stores}</b> COCO stores affected &nbsp;|&nbsp;
          <span style="color:#9b1c1c;"><b>Zero Stock:</b> {zero_rm_count}</span> &nbsp;|&nbsp;
          <span style="color:#9a3412;"><b>Critical Stock (&lt;1d LW Sales):</b> {crit_rm_count}</span> &nbsp;|&nbsp;
          <span style="color:#854d0e;"><b>Less Stock (1–2d LW Sales):</b> {less_rm_count}</span> &nbsp;|&nbsp;
          <b>Affected LW Sales Cost:</b> <b>{format_money(total_lw_cost_at_risk)}</b>
        </p>
        <p style="margin:6px 0;">
          <b>2. Out-of-Stock Finished Products:</b>
          <b>{oos_prod_count}</b> items marked Sold Out across <b>{oos_prod_stores} / {total_scope_stores}</b> COCO stores &nbsp;|&nbsp;
          <b>Avg Daily Sales (3W):</b> <b>{format_money(oos_sales_at_risk)}</b>
        </p>
        <p style="font-size:11px;color:#666;margin-top:8px;">
          <b>Rules (Non-Moving / 0 LW Sales Qty Excluded — Sorted by Sales Cost Largest to Lowest):</b>
          <b>ZERO STOCK:</b> Live Stock &le; 0 &nbsp;|&nbsp;
          <b>CRITICAL STOCK:</b> 0 &lt; Live Stock &lt; Last Week Sales Qty (&lt; 1 day cover) &nbsp;|&nbsp;
          <b>LESS STOCK:</b> Live Stock between 1.0× and 2.0× Last Week Sales Qty (or &le; Min Stock).
        </p>
      </div>

      <!-- PART A: MOVING RAW MATERIAL LIVE STOCK BY STORE -->
      <h2 style="color:#1f4e78;border-bottom:2px solid #1f4e78;padding-bottom:4px;">
        PART A: Moving Raw Material Live Stock Alerts (Sorted by Last Week Sales Cost)
      </h2>

      <h3>1. Store-Wise Moving Raw Material Stock Alert Summary ({rm_alert_stores} Stores)</h3>
      <div style="overflow-x:auto;">
        {render_html_table(
            rm_store_summary_df,
            int_cols=["Zero Stock RMs", "Critical Stock RMs", "Less Stock RMs", "Total Alert RMs"],
            money_cols=["Affected LW Sales Cost"],
            header_bg="#1f4e78"
        )}
      </div>
      <br/>

      <h3>2. Top {len(rm_detail_top200_df)} Moving Raw Material Live Stock Details (of {total_moving_alerts} Moving Alerts — Sorted by LW Sales Cost Largest to Lowest)</h3>
      <p style="font-size:12px;color:#555">
        Zero / non-moving items (LW Sales Qty = 0) are excluded. Sorted by Last Week Sales Cost descending.
      </p>
      <div style="overflow-x:auto;">
        {render_html_table(
            rm_detail_top200_df,
            stock_cols=["Live Stock"],
            money_cols=["LW Sales Cost"],
            header_bg="#1f4e78"
        )}
      </div>
      <br/>

      <h3>3. RM-Wise Stores Facing Stock Issue (Sorted by Total LW Sales Cost — All Affected Store Names Listed)</h3>
      <p style="font-size:12px;color:#555">
        Every moving raw material facing Zero, Critical, or Less stock ranked by LW Sales Cost, showing all affected store names and live stock.
      </p>
      <div style="overflow-x:auto;">
        {render_html_table(
            rm_rollup_df,
            int_cols=["Zero Stock Stores", "Critical Stock Stores", "Less Stock Stores", "Total Issue Stores"],
            money_cols=["Total LW Sales Cost"],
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


def send_threaded_email(smtp_server, sender, recipients, subject, html_body, thread_key, now):
    """
    Sends an HTML email with deterministic In-Reply-To / References headers so Gmail
    groups all hourly alerts for the same business date & scope into one thread.
    """
    date_slug = get_business_day(now).strftime("%Y%m%d")
    hour_slug = now.strftime("%H%M%S")
    scope_slug = slugify(thread_key)

    root_msg_id = f"<hourly-stock-{date_slug}-{scope_slug}@frozenbottle.in>"
    curr_msg_id = f"<hourly-stock-{date_slug}-{scope_slug}-{hour_slug}@frozenbottle.in>"

    msg = MIMEMultipart("alternative")
    msg["From"] = sender
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg["Message-ID"] = curr_msg_id
    msg["In-Reply-To"] = root_msg_id
    msg["References"] = root_msg_id
    msg.attach(MIMEText(html_body, "html", "utf-8"))
    smtp_server.sendmail(sender, recipients, msg.as_string())


def dispatch_all_hourly_emails(coco_branches, moving_rm_all, prod_detail_all, rm_catalog, maps, now):
    user = os.environ["EMAIL_USER"]
    password = os.environ["EMAIL_PASS"]
    date_str = get_business_day(now).strftime("%d %b %Y")

    all_coco_stores = sorted(coco_branches.values())
    am_mail_map = maps["am_mail_map"]
    tm_mail_map = maps["tm_mail_map"]
    am_map = maps["am_map"]
    region_map = maps["region_map"]

    # Group COCO stores by AM Mail (Store-level AM distribution)
    am_groups = {}
    for store in all_coco_stores:
        for email_addr in parse_emails(am_mail_map.get(store, "")):
            am_groups.setdefault(email_addr, []).append(store)

    # Group COCO stores by TM Mail (Region-wise TM distribution)
    tm_groups = {}
    for store in all_coco_stores:
        for email_addr in parse_emails(tm_mail_map.get(store, "")):
            tm_groups.setdefault(email_addr, []).append(store)

    # Queue all emails: (log_tag, thread_key, recipients_list, subject, html_body)
    email_queue = []

    # 1. Overall Report -> mis2@frozenbottle.in, faraz@frozenbottle.in
    overall_data = build_report_tables_for_stores(
        all_coco_stores, moving_rm_all, prod_detail_all, rm_catalog, maps
    )
    overall_html = build_email_html(
        overall_data,
        scope_title="Hourly Moving RM Stock & Out-of-Stock Products (Overall)",
        scope_subtitle=f"All {len(all_coco_stores)} COCO Stores (Pan-India)",
        now=now,
    )
    email_queue.append((
        "OVERALL",
        "overall",
        OVERALL_RECIPIENTS,
        f"⏱️ [Overall] Hourly Moving RM Stock & OOS Products - {date_str}",
        overall_html,
    ))

    # 2. Store-Level Reports -> AM's Mail
    for am_email in sorted(am_groups.keys()):
        stores = sorted(set(am_groups[am_email]))
        am_names = sorted({am_map.get(s, "") for s in stores if am_map.get(s, "") and am_map.get(s, "") != "Unmapped"})
        am_label = " / ".join(am_names) if am_names else am_email
        rep_data = build_report_tables_for_stores(
            stores, moving_rm_all, prod_detail_all, rm_catalog, maps
        )
        if rep_data["total_moving_alerts"] == 0 and rep_data["prod_detail_df"].empty:
            log.info("Skipping AM hourly email to %s (%s) — 0 alerts across %s stores", am_email, am_label, len(stores))
            continue
        am_html = build_email_html(
            rep_data,
            scope_title=f"Hourly Store-Level Moving RM Stock & OOS Products — AM: {am_label}",
            scope_subtitle=f"AM Patch: {am_label} ({len(stores)} Stores: {', '.join(stores)})",
            now=now,
        )
        email_queue.append((
            f"AM ({am_label})",
            f"am-{am_email}",
            [am_email],
            f"⏱️ [Store-Level | AM: {am_label}] Hourly Moving RM Stock & OOS Products - {date_str}",
            am_html,
        ))

    # 3. Region-Wise Reports -> TM's Mail
    for tm_email in sorted(tm_groups.keys()):
        stores = sorted(set(tm_groups[tm_email]))
        regions = sorted({region_map.get(s, "") for s in stores if region_map.get(s, "")})
        reg_label = ", ".join(regions) if regions else "Territory"
        rep_data = build_report_tables_for_stores(
            stores, moving_rm_all, prod_detail_all, rm_catalog, maps
        )
        if rep_data["total_moving_alerts"] == 0 and rep_data["prod_detail_df"].empty:
            log.info("Skipping TM hourly email to %s (Region: %s) — 0 alerts across %s stores", tm_email, reg_label, len(stores))
            continue
        tm_html = build_email_html(
            rep_data,
            scope_title=f"Hourly Region-Wise Moving RM Stock & OOS Products — Region: {reg_label}",
            scope_subtitle=f"Region / Territory: {reg_label} ({len(stores)} COCO Stores)",
            now=now,
        )
        email_queue.append((
            f"TM (Region: {reg_label})",
            f"tm-{tm_email}",
            [tm_email],
            f"⏱️ [Region: {reg_label}] Hourly Moving RM Stock & OOS Products - {date_str}",
            tm_html,
        ))

    log.info(
        "Dispatching %s threaded hourly emails (1 Overall + %s AM + %s Region/TM)...",
        len(email_queue),
        sum(1 for tag, _, _, _, _ in email_queue if tag.startswith("AM ")),
        sum(1 for tag, _, _, _, _ in email_queue if tag.startswith("TM ")),
    )

    server = smtplib.SMTP("smtp.gmail.com", 587, timeout=30)
    server.starttls()
    server.login(user, password)
    try:
        for tag, thread_key, recipients, subject, html_body in email_queue:
            try:
                send_threaded_email(server, user, recipients, subject, html_body, thread_key, now)
                log.info("Sent [%s] hourly email to: %s", tag, ", ".join(recipients))
                time.sleep(0.5)
            except smtplib.SMTPException:
                try:
                    server.quit()
                except Exception:
                    pass
                server = smtplib.SMTP("smtp.gmail.com", 587, timeout=30)
                server.starttls()
                server.login(user, password)
                send_threaded_email(server, user, recipients, subject, html_body, thread_key, now)
                log.info("Sent [%s] hourly email (after reconnect) to: %s", tag, ", ".join(recipients))
                time.sleep(0.5)
    finally:
        try:
            server.quit()
        except Exception:
            pass


def run_hourly_stock_alert():
    now = ist_now()
    client = get_gspread_client()
    maps = read_master_maps(client)

    rm_catalog, product_catalog = fetch_inventory_catalog()
    coco_branches = get_coco_branches(maps)

    # Part A: Live Intraday Moving Raw Material Stock & Last Week Sales Cost
    moving_rm_all = fetch_intraday_raw_material_stock_and_lw_sales(coco_branches, rm_catalog, now)

    # Part B: Live Out-of-Stock Finished Products across all COCO stores
    prod_detail_all = fetch_all_oos_finished_products(coco_branches, product_catalog, maps, now)

    dispatch_all_hourly_emails(
        coco_branches=coco_branches,
        moving_rm_all=moving_rm_all,
        prod_detail_all=prod_detail_all,
        rm_catalog=rm_catalog,
        maps=maps,
        now=now,
    )


if __name__ == "__main__":
    run_hourly_stock_alert()
