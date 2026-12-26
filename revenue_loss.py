"""
Top-of-Mail Brand Availability + Finished Product Stock-Outs +
Zero Stock on Hold Raw Materials Revenue Loss Email
--------------------------------------------------------------------------
Part A (Top of Email - Live Menu Availability from Google Sheet 'Today'):
  1. City-Level Availability by Brand (Availability % = In-Stock / Items)
  2. Store-Level Availability by Brand (Combined Overview, with AM Name)
  3. Store-Level | Availability % | In-Stock / Items by Brand

Part B (Stock-Out Finished Products from Rista POS /v1/items/soldout):
  - Fetches finished products marked Sold Out / Stock-Out per COCO store
    and calculates their last 3 weeks' sales (LW, L2W, L3W) & Avg 3W Loss.

Part C (Zero Stock on Hold Raw Materials -> Mapped Products 3W Sales):
  - Fetches store-level inventory ledgers via GET /v1/inventory/item/activity/page
    (Today live Closing Stock with Yesterday carry-forward + Last Week Sales Qty).
  - Excludes negative stock (< 0, pending GRN/variance) and non-moving items (LW Sales Qty <= 0).
  - Flags only moving raw materials with exact Zero Stock on Hold (Live Stock == 0),
    maps them to finished products via Rista BOM recipes, and calculates 3W sales loss.

Required GitHub Actions secrets:
  API_KEY, SECRET_KEY, GOOGLE_CREDENTIALS,
  EMAIL_USER, EMAIL_PASS
Optional:
  EMAIL_TO_REVENUE_LOSS (falls back to EMAIL_TO)
  EMAIL_CC_REVENUE_LOSS (falls back to EMAIL_CC)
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
log = logging.getLogger("revenue_loss")

AVAILABILITY_SHEET_ID = "1vSoZh0KNTXV65tlQFSxu18eSJaukPXb7-SpKE3IaFyo"
AVAILABILITY_ITEM_TAB = "Today"
ITEM_AVAIL_COL = "Stock Avail %"
AVAIL_ALERT_THRESHOLD = 0.90  # Highlight cells < 90% availability in soft red

SALES_MASTER_SHEET_NAME = "Sales Dashboard"
BRANDS = ["Frozen Bottle", "Madno"]
BRAND_ALIAS_MAP = {
    "fb": "Frozen Bottle",
    "frozen bottle": "Frozen Bottle",
    "madno": "Madno",
    "md": "Madno",
}

USE_SAME_HOUR_CUTOFF = False  # False = full-day LW/L2W/L3W sales of mapped products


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


def read_brand_availability(client, maps, now):
    """
    Reads the 'Today' tab of the availability workbook for COCO stores and builds:
      1. city_avail_df: City-level Availability % & In-Stock / Items by Brand
      2. store_avail_wide_df: Store-level Availability % & In-Stock / Items by Brand (with AM Name)
      3. brand_store_tables: Per-brand DataFrames with columns
         ['Store Name', 'Availability %', 'In-Stock / Items'] sorted ascending
      4. avail_kpis: Summary metrics for Executive Insights
    Availability % is calculated directly as In-Stock / Total Tracked Items.
    """
    store_type, region_map, city_map, am_map, _, _, _, has_city = maps
    coco_name_lookup = {
        norm_text(store): store
        for store, own in store_type.items()
        if str(own).strip().upper() == "COCO"
    }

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
    am_i = col_idx("AM", "AM Name")
    brand_i = col_idx("Brand")
    item_id_i = col_idx("Item ID", "SKU", "SKU Code")
    item_i = col_idx("Item", "Item Name")
    date_i = col_idx("Biz Date", "Date")
    now_i = col_idx("Now")
    avail_i = col_idx(ITEM_AVAIL_COL, "Stock Avail %", "Item Avail %")

    missing = [
        name for name, idx in [
            ("Store", store_i), ("Brand", brand_i), ("Item", item_i)
        ] if idx is None
    ]
    if missing:
        raise ValueError(f"'{AVAILABILITY_ITEM_TAB}' tab missing columns: {missing}")

    today_str = get_business_day(now).strftime("%Y-%m-%d")
    required_indices = [
        idx for idx in [store_i, am_i, brand_i, item_id_i, item_i, date_i, now_i, avail_i]
        if idx is not None
    ]
    max_i = max(required_indices)

    rows = []
    for row in values[1:]:
        if len(row) <= max_i:
            row = row + [""] * (max_i + 1 - len(row))
        raw_store = str(row[store_i]).strip()
        item_name = str(row[item_i]).strip()
        if not raw_store or not item_name:
            continue

        store_key = norm_text(raw_store)
        if coco_name_lookup and store_key not in coco_name_lookup:
            continue
        canonical_store = coco_name_lookup.get(store_key, raw_store)

        brand = normalize_brand(row[brand_i])
        if brand not in BRANDS:
            continue

        now_val = str(row[now_i]).strip().upper() if now_i is not None else ""
        avail = parse_percent(row[avail_i]) if avail_i is not None else None
        if not now_val and avail is None:
            continue

        sheet_am = str(row[am_i]).strip() if am_i is not None else ""
        mapped_am = am_map.get(canonical_store, "")
        am_name = mapped_am if (mapped_am and mapped_am != "Unmapped") else (sheet_am or "Unmapped")

        is_in_stock = 1 if (now_val == "LIVE" or (not now_val and (avail or 0.0) > 0)) else 0
        raw_item_id = str(row[item_id_i]).strip() if item_id_i is not None else ""
        item_unique_key = f"ID::{raw_item_id}" if raw_item_id else f"NAME::{norm_text(item_name)}"
        biz_date = str(row[date_i]).strip() if date_i is not None else ""

        rows.append({
            "Biz Date": biz_date,
            "Store Name": canonical_store,
            "Store Key": store_key,
            "AM": am_name,
            "Brand": brand,
            "Item Unique Key": item_unique_key,
            "In Stock": is_in_stock,
        })

    avail_df = pd.DataFrame(rows)
    if avail_df.empty:
        log.warning("No COCO availability rows found in '%s' tab", AVAILABILITY_ITEM_TAB)
        empty_kpis = {b: {"avail": None, "in_stock": 0, "total": 0} for b in BRANDS}
        empty_kpis["Overall"] = {"avail": None, "in_stock": 0, "total": 0}
        return pd.DataFrame(), pd.DataFrame(), {}, empty_kpis

    if date_i is not None and (avail_df["Biz Date"] == today_str).any():
        avail_df = avail_df[avail_df["Biz Date"] == today_str].copy()

    item_dedup = (
        avail_df.groupby(["Store Name", "Store Key", "Brand", "Item Unique Key"], as_index=False)
        .agg({"In Stock": "max", "AM": "first"})
    )
    geo_col = "City" if has_city else "Region"
    geo_map = city_map if has_city else region_map
    item_dedup[geo_col] = item_dedup["Store Name"].map(geo_map).fillna("Unmapped")

    def summarize_slice(df_slice):
        if df_slice.empty:
            return None, 0, 0
        in_stk = int(df_slice["In Stock"].sum())
        tot_items = int(len(df_slice))
        avail_pct = (in_stk / tot_items) if tot_items > 0 else None
        return avail_pct, in_stk, tot_items

    # 1. City-Level Availability by Brand
    city_rows = []
    for geo_val, part in item_dedup.groupby(geo_col, dropna=False):
        row = {geo_col: geo_val}
        for brand in BRANDS:
            b_part = part[part["Brand"] == brand]
            av, ins, tot = summarize_slice(b_part)
            row[f"{brand} Avail %"] = av
            row[f"{brand} In-Stock / Items"] = f"{ins} / {tot}" if tot > 0 else "-"
        ov_av, ov_ins, ov_tot = summarize_slice(part)
        row["Overall Avail %"] = ov_av
        row["Overall In-Stock / Items"] = f"{ov_ins} / {ov_tot}" if ov_tot > 0 else "-"
        city_rows.append(row)

    city_avail_df = pd.DataFrame(city_rows).sort_values("Overall Avail %", ascending=True, na_position="last")
    city_total = {geo_col: "TOTAL"}
    for brand in BRANDS:
        b_all = item_dedup[item_dedup["Brand"] == brand]
        av, ins, tot = summarize_slice(b_all)
        city_total[f"{brand} Avail %"] = av
        city_total[f"{brand} In-Stock / Items"] = f"{ins} / {tot}" if tot > 0 else "-"
    ov_av, ov_ins, ov_tot = summarize_slice(item_dedup)
    city_total["Overall Avail %"] = ov_av
    city_total["Overall In-Stock / Items"] = f"{ov_ins} / {ov_tot}" if ov_tot > 0 else "-"
    city_avail_df = pd.concat([city_avail_df, pd.DataFrame([city_total])], ignore_index=True)

    # 2. Store-Level Availability by Brand (Combined Wide Table with AM Name)
    store_rows = []
    for (st_name, geo_val, am_val), part in item_dedup.groupby(["Store Name", geo_col, "AM"], dropna=False):
        row = {"Store Name": st_name, geo_col: geo_val, "AM": am_val}
        for brand in BRANDS:
            b_part = part[part["Brand"] == brand]
            av, ins, tot = summarize_slice(b_part)
            row[f"{brand} Avail %"] = av
            row[f"{brand} In-Stock / Items"] = f"{ins} / {tot}" if tot > 0 else "-"
        ov_av, ov_ins, ov_tot = summarize_slice(part)
        row["Overall Avail %"] = ov_av
        row["Overall In-Stock / Items"] = f"{ov_ins} / {ov_tot}" if ov_tot > 0 else "-"
        store_rows.append(row)

    store_avail_wide_df = pd.DataFrame(store_rows).sort_values("Overall Avail %", ascending=True, na_position="last")
    store_total = {"Store Name": "TOTAL", geo_col: "", "AM": ""}
    for brand in BRANDS:
        b_all = item_dedup[item_dedup["Brand"] == brand]
        av, ins, tot = summarize_slice(b_all)
        store_total[f"{brand} Avail %"] = av
        store_total[f"{brand} In-Stock / Items"] = f"{ins} / {tot}" if tot > 0 else "-"
    store_total["Overall Avail %"] = ov_av
    store_total["Overall In-Stock / Items"] = f"{ov_ins} / {ov_tot}" if ov_tot > 0 else "-"
    store_avail_wide_df = pd.concat([store_avail_wide_df, pd.DataFrame([store_total])], ignore_index=True)

    # 3. Per-Brand Store Level | Availability % | In-Stock / Items
    brand_store_tables = {}
    avail_kpis = {}
    for brand in BRANDS:
        b_df = item_dedup[item_dedup["Brand"] == brand]
        b_av, b_ins, b_tot = summarize_slice(b_df)
        avail_kpis[brand] = {"avail": b_av, "in_stock": b_ins, "total": b_tot}

        if b_df.empty:
            brand_store_tables[brand] = pd.DataFrame(columns=["Store Name", "Availability %", "In-Stock / Items"])
            continue

        b_rows = []
        for st_name, s_part in b_df.groupby("Store Name", dropna=False):
            av, ins, tot = summarize_slice(s_part)
            b_rows.append({
                "Store Name": st_name,
                "Availability %": av,
                "In-Stock / Items": f"{ins} / {tot}",
            })
        t_df = pd.DataFrame(b_rows).sort_values(
            by=["Availability %", "Store Name"],
            ascending=[True, True],
            na_position="last"
        )
        t_tot = pd.DataFrame([{
            "Store Name": "TOTAL",
            "Availability %": b_av,
            "In-Stock / Items": f"{b_ins} / {b_tot}",
        }])
        brand_store_tables[brand] = pd.concat([t_df, t_tot], ignore_index=True)

    avail_kpis["Overall"] = {"avail": ov_av, "in_stock": ov_ins, "total": ov_tot}
    log.info(
        "Loaded brand availability for %s COCO stores (%s/%s items live overall = %.1f%%)",
        item_dedup["Store Name"].nunique(), ov_ins, ov_tot, (ov_av or 0.0) * 100.0
    )
    return city_avail_df, store_avail_wide_df, brand_store_tables, avail_kpis


def fetch_inventory_and_bom():
    """
    Fetches Rista /v1/inventory/items and returns:
      - bom_df: Raw Material SKU -> Finished Product mapping table
      - product_catalog: Finished Product metadata lookup by SKU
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
    item_catalog = {}
    product_catalog = {}

    for it in all_items:
        sku = str(it.get("skuCode") or it.get("itemCode") or "").strip()
        if not sku:
            continue
        status = str(it.get("status") or "").strip().lower()
        name = str(it.get("shortName") or it.get("name") or it.get("longName") or sku).strip()
        cat = str(it.get("categoryName") or "Uncategorized").strip() or "Uncategorized"
        unit = str(it.get("measuringUnit") or it.get("uom") or "").strip()
        brand = normalize_brand(it.get("brandName") or "")

        item_catalog[sku] = {
            "name": name,
            "category": cat,
            "unit": unit,
            "status": status,
        }
        if status not in inactive_statuses:
            product_catalog[sku] = {
                "Product Name": name,
                "Category": cat,
                "Brand": brand if brand in BRANDS else "",
            }

    bom_rows = []
    for parent in all_items:
        parent_status = str(parent.get("status") or "").strip().lower()
        if parent_status in inactive_statuses:
            continue

        parent_sku = str(parent.get("skuCode") or parent.get("itemCode") or "").strip()
        parent_name = str(
            parent.get("shortName") or parent.get("name") or parent.get("longName") or parent_sku
        ).strip()
        parent_long = str(parent.get("longName") or parent_name).strip()
        parent_cat = str(parent.get("categoryName") or "Uncategorized").strip() or "Uncategorized"
        parent_brand = normalize_brand(parent.get("brandName") or "")

        variants = parent.get("bomVariants") or []
        if not variants and parent.get("materials"):
            variants = [{"variantId": "default", "bomYield": 1, "materials": parent.get("materials")}]

        for var in variants:
            if not isinstance(var, dict):
                continue
            materials = var.get("materials") or []
            bom_yield = parse_float(var.get("bomYield"), default=1.0) or 1.0
            for mat in materials:
                if not isinstance(mat, dict):
                    continue
                rm_sku = str(mat.get("skuCode") or mat.get("materialSkuCode") or mat.get("itemCode") or "").strip()
                if not rm_sku:
                    continue
                cat_info = item_catalog.get(rm_sku, {})
                if cat_info.get("status") in inactive_statuses:
                    continue

                rm_name = str(
                    mat.get("name") or mat.get("shortName") or mat.get("itemName") or cat_info.get("name") or rm_sku
                ).strip()
                rm_cat = str(
                    mat.get("categoryName") or cat_info.get("category") or "Raw Material"
                ).strip() or "Raw Material"
                rm_unit = str(
                    mat.get("measuringUnit") or mat.get("uom") or cat_info.get("unit") or ""
                ).strip()
                rm_qty = parse_float(mat.get("quantity") or mat.get("qty"), default=0.0)

                bom_rows.append({
                    "RM SKU": rm_sku,
                    "RM Name": rm_name,
                    "RM Category": rm_cat,
                    "RM Unit": rm_unit,
                    "Recipe Qty": rm_qty / bom_yield if bom_yield else rm_qty,
                    "Product SKU": parent_sku,
                    "Product Name": parent_name,
                    "Product Long Name": parent_long,
                    "Product Key": norm_text(parent_name),
                    "Product Long Key": norm_text(parent_long),
                    "Product Alnum": norm_alnum(parent_name),
                    "Product Category": parent_cat,
                    "Product Brand": parent_brand,
                })

    bom_df = pd.DataFrame(bom_rows)
    if bom_df.empty:
        raise ValueError("No BOM raw-material mappings found in Rista /v1/inventory/items")

    bom_df = bom_df.drop_duplicates(subset=["RM SKU", "Product SKU", "Product Key"], keep="first").reset_index(drop=True)
    log.info(
        "Loaded %s BOM links mapping %s raw materials to %s finished products",
        len(bom_df), bom_df["RM SKU"].nunique(), bom_df["Product Name"].nunique()
    )
    return bom_df, product_catalog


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
    Extracts closingBalance and Sales Qty (consumption from Sales).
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

            closing_bal = parse_float(
                entry.get("closingBalance") if entry.get("closingBalance") is not None else entry.get("closingStock"),
                0.0
            )

            sale_qty = 0.0
            activities = entry.get("activities") or []
            if isinstance(activities, list):
                for act in activities:
                    if not isinstance(act, dict):
                        continue
                    act_type = str(act.get("type") or act.get("activityType") or "").strip().lower()
                    if "sale" in act_type or "consum" in act_type:
                        q = abs(parse_float(act.get("quantity") if act.get("quantity") is not None else act.get("qty"), 0.0))
                        sale_qty += q

            if sale_qty == 0.0:
                for field in ("saleQuantity", "salesQuantity", "consumedQuantity", "consumption"):
                    if entry.get(field) is not None:
                        sale_qty = abs(parse_float(entry.get(field), 0.0))
                        break

            rows.append({
                "branchCode": branch_code,
                "branchName": branch_name,
                "RM SKU": sku,
                "Closing Stock": closing_bal,
                "Sales Qty": sale_qty,
            })

        next_key = payload.get("lastKey") if isinstance(payload, dict) else None
        if not next_key or next_key in seen_keys or not batch:
            break
        seen_keys.add(next_key)
        last_key = next_key

    return rows


def fetch_zero_stock_on_hold_raw_materials(coco_branches, bom_df, now):
    """
    Fetches store-level inventory ledgers via GET /v1/inventory/item/activity/page:
      - Today (business_day)       : Live intraday Closing Stock
      - Yesterday (business_day-1d): Carry-forward Closing Stock for items with no movement yet today
      - Last Week (business_day-7d): Last Week Sales Qty (excludes non-moving SKUs)

    CRITICAL RULE:
      - Negative Stock (Live Stock < 0, due to unpunched GRN / recipe variance) is EXCLUDED.
      - Only moving raw materials (LW Sales Qty > 0) with exact Zero Stock on Hold
        (round(Live Stock, 2) == 0) are returned.
    """
    business_day = get_business_day(now)
    today_str = business_day.strftime("%Y-%m-%d")
    yest_str = (business_day - timedelta(days=1)).strftime("%Y-%m-%d")
    lw_str = (business_day - timedelta(days=7)).strftime("%Y-%m-%d")

    log.info(
        "Fetching /v1/inventory/item/activity/page across %s COCO stores for Stock on Hold (%s, carry-forward %s) & LW Sales Qty (%s)...",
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
        return pd.DataFrame(rows) if rows else pd.DataFrame(
            columns=["branchCode", "branchName", "RM SKU", "Closing Stock", "Sales Qty"]
        )

    today_df = fetch_day_all_stores(today_str)
    yest_df = fetch_day_all_stores(yest_str)
    lw_df = fetch_day_all_stores(lw_str)

    rm_skus = set(bom_df["RM SKU"].dropna().unique().tolist())
    today_rm = today_df[today_df["RM SKU"].isin(rm_skus)].copy()
    yest_rm = yest_df[yest_df["RM SKU"].isin(rm_skus)].copy()
    lw_rm = lw_df[lw_df["RM SKU"].isin(rm_skus)].copy()

    if not today_rm.empty:
        today_grp = (
            today_rm.groupby(["branchCode", "branchName", "RM SKU"], as_index=False)
            .agg({"Closing Stock": "last"})
            .rename(columns={"Closing Stock": "Today Closing Stock"})
        )
        today_grp["Has Today Activity"] = True
    else:
        today_grp = pd.DataFrame(
            columns=["branchCode", "branchName", "RM SKU", "Today Closing Stock", "Has Today Activity"]
        )

    if not yest_rm.empty:
        yest_grp = (
            yest_rm.groupby(["branchCode", "branchName", "RM SKU"], as_index=False)
            .agg({"Closing Stock": "last"})
            .rename(columns={"Closing Stock": "Yest Closing Stock"})
        )
    else:
        yest_grp = pd.DataFrame(
            columns=["branchCode", "branchName", "RM SKU", "Yest Closing Stock"]
        )

    if not lw_rm.empty:
        lw_grp = (
            lw_rm.groupby(["branchCode", "branchName", "RM SKU"], as_index=False)
            .agg({"Sales Qty": "sum"})
            .rename(columns={"Sales Qty": "LW Sales Qty"})
        )
    else:
        lw_grp = pd.DataFrame(
            columns=["branchCode", "branchName", "RM SKU", "LW Sales Qty"]
        )

    merged = (
        lw_grp
        .merge(today_grp, on=["branchCode", "branchName", "RM SKU"], how="left")
        .merge(yest_grp, on=["branchCode", "branchName", "RM SKU"], how="left")
    )

    if merged.empty:
        return pd.DataFrame(columns=["branchCode", "branchName", "RM SKU", "Stock on Hold"]), 0

    merged["Has Today Activity"] = merged["Has Today Activity"].fillna(False)
    merged["Yest Closing Stock"] = merged["Yest Closing Stock"].fillna(0.0)
    merged["Live Stock"] = merged["Today Closing Stock"].where(
        merged["Has Today Activity"], merged["Yest Closing Stock"]
    ).fillna(0.0)
    merged["LW Sales Qty"] = merged["LW Sales Qty"].fillna(0.0)

    moving = merged[merged["LW Sales Qty"].round(2) > 0].copy()
    neg_stock_count = int((moving["Live Stock"].round(2) < 0).sum())

    # Only exact Zero Stock on Hold (== 0); negative stock (< 0) is excluded
    zero_soh_df = moving[moving["Live Stock"].round(2) == 0][
        ["branchCode", "branchName", "RM SKU", "Live Stock"]
    ].rename(columns={"Live Stock": "Stock on Hold"}).drop_duplicates(
        subset=["branchCode", "RM SKU"], keep="first"
    ).reset_index(drop=True)

    log.info(
        "Moving store-RM pairs=%s | Zero Stock on Hold (==0)=%s (%s unique SKUs across %s COCO stores) | Negative Stock (<0, excluded)=%s",
        len(moving),
        len(zero_soh_df),
        zero_soh_df["RM SKU"].nunique() if not zero_soh_df.empty else 0,
        zero_soh_df["branchName"].nunique() if not zero_soh_df.empty else 0,
        neg_stock_count,
    )
    return zero_soh_df, neg_stock_count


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


def fetch_sales_page_for_day(branch_codes, day):
    all_invoices = []
    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = [
            pool.submit(fetch_branch_sales_page, code, day)
            for code in branch_codes
        ]
        for future in as_completed(futures):
            all_invoices.extend(future.result())
    return all_invoices


def prepare_item_sales(invoices, period_label, coco_branches, maps, now):
    if not invoices:
        return pd.DataFrame()

    store_type, _, _, _, source_map, brand_map, _, _ = maps
    records = []
    for inv in invoices:
        status = str(inv.get("status") or "").strip()
        if status.lower() != "closed":
            continue
        b_code = str(inv.get("branchCode") or "").strip()
        raw_branch = str(inv.get("branchName") or "").strip()
        branch_name = coco_branches.get(b_code, raw_branch)
        if str(store_type.get(branch_name, "")).strip().upper() != "COCO":
            continue

        channel = str(inv.get("channel") or "").strip().upper()
        brand = brand_map.get(channel, "Unknown")
        if brand not in BRANDS:
            continue
        source = source_map.get(channel, "Other")
        invoice_date = inv.get("invoiceDate")

        for item in inv.get("items") or []:
            net_amount = parse_float(item.get("netAmount"), 0.0)
            net_discount = parse_float(item.get("netDiscountAmount"), 0.0)
            net_sales = net_discount + net_amount
            sku_code = str(item.get("skuCode") or "").strip()
            short_name = str(item.get("shortName") or "").strip()
            long_name = str(item.get("longName") or "").strip()
            item_name = short_name or long_name or sku_code or "Unknown Item"
            records.append({
                "invoiceDate": invoice_date,
                "branchCode": b_code,
                "branchName": branch_name,
                "Brand": brand,
                "Source": source,
                "Product SKU": sku_code,
                "Item Name": item_name,
                "Long Name": long_name,
                "Item Key": norm_text(item_name),
                "Long Key": norm_text(long_name),
                "Item Alnum": norm_alnum(item_name),
                "Rista Category": str(item.get("categoryName") or "").strip() or "Uncategorized",
                "Net Sales": net_sales,
                "Period": period_label,
            })

    if not records:
        return pd.DataFrame()

    df = pd.DataFrame(records)
    if USE_SAME_HOUR_CUTOFF:
        df["invoiceDate"] = pd.to_datetime(df["invoiceDate"], errors="coerce")
        try:
            if df["invoiceDate"].dt.tz is not None:
                df["invoiceDate"] = df["invoiceDate"].dt.tz_localize(None)
        except (AttributeError, TypeError):
            pass
        df["Hour"] = df["invoiceDate"].dt.hour
        df["BusinessHour"] = df["Hour"].apply(lambda h: h if h >= 8 else h + 24)
        current_hour = now.hour
        cutoff_hour = current_hour + 24 if current_hour < 8 else current_hour - 1
        df = df[(df["BusinessHour"] >= 8) & (df["BusinessHour"] <= cutoff_hour)].copy()
    return df


def fetch_last_3_weeks_sales(coco_branches, maps, now):
    business_day = get_business_day(now)
    period_days = {
        "LW": (business_day - timedelta(days=7)).strftime("%Y-%m-%d"),
        "L2W": (business_day - timedelta(days=14)).strftime("%Y-%m-%d"),
        "L3W": (business_day - timedelta(days=21)).strftime("%Y-%m-%d"),
    }
    log.info(
        "Fetching /sales/page for %s COCO stores across %s...",
        len(coco_branches), ", ".join(f"{k}={v}" for k, v in period_days.items())
    )

    branch_codes = list(coco_branches.keys())
    frames = []
    for label, day_str in period_days.items():
        invoices = fetch_sales_page_for_day(branch_codes, day_str)
        df = prepare_item_sales(invoices, label, coco_branches, maps, now)
        if not df.empty:
            frames.append(df)

    if not frames:
        return pd.DataFrame(columns=[
            "branchName", "Brand", "Source", "Product SKU", "Item Name",
            "Item Key", "Long Key", "Item Alnum", "Rista Category",
            "LW Sales", "L2W Sales", "L3W Sales", "3W Total Sales", "Avg 3W Loss"
        ])

    all_sales = pd.concat(frames, ignore_index=True)

    all_sales["Canonical Key"] = all_sales["Product SKU"].where(
        all_sales["Product SKU"] != "", "NAME::" + all_sales["Item Key"]
    )

    piv = pd.pivot_table(
        all_sales,
        index=["branchName", "Brand", "Source", "Canonical Key"],
        columns="Period",
        values="Net Sales",
        aggfunc="sum",
        fill_value=0.0
    ).reset_index()

    for col in ["LW", "L2W", "L3W"]:
        if col not in piv.columns:
            piv[col] = 0.0

    piv = piv.rename(columns={
        "LW": "LW Sales",
        "L2W": "L2W Sales",
        "L3W": "L3W Sales",
    })

    meta = (
        all_sales.groupby(["branchName", "Brand", "Source", "Canonical Key"], as_index=False)
        .agg({
            "Product SKU": "first",
            "Item Name": "first",
            "Item Key": "first",
            "Long Key": "first",
            "Item Alnum": "first",
            "Rista Category": "first",
        })
    )

    sales_agg = meta.merge(piv, on=["branchName", "Brand", "Source", "Canonical Key"], how="inner")
    sales_agg["3W Total Sales"] = sales_agg["LW Sales"] + sales_agg["L2W Sales"] + sales_agg["L3W Sales"]
    sales_agg["Avg 3W Loss"] = (sales_agg["3W Total Sales"] / 3.0).clip(lower=0.0)
    return sales_agg


def fetch_pos_stockout_products(coco_branches, product_catalog, sales_agg, maps, now):
    """
    Fetches actual Stock-Out Finished Products from Rista POS (GET /v1/items/soldout)
    across all COCO stores and pairs them with their last 3 weeks' sales (LW, L2W, L3W).
    """
    _, region_map, city_map, am_map, _, brand_map, _, has_city = maps
    geo_col = "City" if has_city else "Region"
    geo_map = city_map if has_city else region_map
    today_str = get_business_day(now).strftime("%Y-%m-%d")

    log.info("Fetching Stock-Out Finished Products via /v1/items/soldout across %s COCO stores...", len(coco_branches))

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
        log.info("No finished products marked Stock-Out in /v1/items/soldout today.")
        return pd.DataFrame(), pd.DataFrame(), 0, 0.0

    so_df = pd.DataFrame(soldout_rows).drop_duplicates(subset=["Store Name", "Product SKU", "Product Key"], keep="first")

    # Aggregate sales_agg across sources per (branchName, Product SKU / Item Key)
    sales_by_sku = {}
    sales_by_key = {}
    if not sales_agg.empty:
        prod_sales = sales_agg.groupby(["branchName", "Product SKU", "Item Key"], as_index=False).agg({
            "Brand": "first",
            "Rista Category": "first",
            "LW Sales": "sum",
            "L2W Sales": "sum",
            "L3W Sales": "sum",
            "3W Total Sales": "sum",
            "Avg 3W Loss": "sum",
        })
        for _, sr in prod_sales.iterrows():
            if sr["Product SKU"]:
                sales_by_sku[(sr["branchName"], sr["Product SKU"])] = sr
            if sr["Item Key"]:
                sales_by_key[(sr["branchName"], sr["Item Key"])] = sr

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
            or (s_match["Rista Category"] if s_match is not None else "")
            or cat_meta.get("Category")
            or "Uncategorized"
        )

        detail_rows.append({
            "Store Name": store,
            geo_col: geo_map.get(store, "Unmapped"),
            "AM": am_map.get(store, "Unmapped"),
            "Brand": brand,
            "Category": category,
            "Product SKU": sku,
            "Stock-Out Finished Product": r["Product Name"],
            "LW Sales": float(s_match["LW Sales"]) if s_match is not None else 0.0,
            "L2W Sales": float(s_match["L2W Sales"]) if s_match is not None else 0.0,
            "L3W Sales": float(s_match["L3W Sales"]) if s_match is not None else 0.0,
            "3W Total Sales": float(s_match["3W Total Sales"]) if s_match is not None else 0.0,
            "Potential Loss (Avg 3W)": float(s_match["Avg 3W Loss"]) if s_match is not None else 0.0,
        })

    pos_detail_all = pd.DataFrame(detail_rows).sort_values(
        by=["Potential Loss (Avg 3W)", "Store Name", "Stock-Out Finished Product"],
        ascending=[False, True, True]
    ).reset_index(drop=True)

    # Store-Wise Stock-Out Finished Products Summary
    store_rows = []
    for (store, geo_val, am_val), part in pos_detail_all.groupby(["Store Name", geo_col, "AM"], dropna=False):
        fb_cnt = int((part["Brand"] == "Frozen Bottle").sum())
        md_cnt = int((part["Brand"] == "Madno").sum())
        sample_prods = ", ".join(part["Stock-Out Finished Product"].head(4).tolist())
        if len(part) > 4:
            sample_prods += f" (+{len(part) - 4} more)"

        store_rows.append({
            "Store Name": store,
            geo_col: geo_val,
            "AM": am_val,
            "Frozen Bottle Stock-Out": fb_cnt,
            "Madno Stock-Out": md_cnt,
            "Total Stock-Out Products": len(part),
            "LW Sales": float(part["LW Sales"].sum()),
            "L2W Sales": float(part["L2W Sales"].sum()),
            "L3W Sales": float(part["L3W Sales"].sum()),
            "3W Total Sales": float(part["3W Total Sales"].sum()),
            "Potential Loss (Avg 3W)": float(part["Potential Loss (Avg 3W)"].sum()),
            "Stock-Out Finished Products": sample_prods,
        })

    pos_store_summary = pd.DataFrame(store_rows).sort_values(
        by=["Potential Loss (Avg 3W)", "Total Stock-Out Products", "Store Name"],
        ascending=[False, False, True]
    ).reset_index(drop=True)

    tot_pos = pd.DataFrame([{
        "Store Name": "TOTAL",
        geo_col: "",
        "AM": "",
        "Frozen Bottle Stock-Out": int(pos_store_summary["Frozen Bottle Stock-Out"].sum()),
        "Madno Stock-Out": int(pos_store_summary["Madno Stock-Out"].sum()),
        "Total Stock-Out Products": int(pos_store_summary["Total Stock-Out Products"].sum()),
        "LW Sales": float(pos_store_summary["LW Sales"].sum()),
        "L2W Sales": float(pos_store_summary["L2W Sales"].sum()),
        "L3W Sales": float(pos_store_summary["L3W Sales"].sum()),
        "3W Total Sales": float(pos_store_summary["3W Total Sales"].sum()),
        "Potential Loss (Avg 3W)": float(pos_store_summary["Potential Loss (Avg 3W)"].sum()),
        "Stock-Out Finished Products": "",
    }])
    pos_store_summary = pd.concat([pos_store_summary, tot_pos], ignore_index=True)

    total_pos_count = len(pos_detail_all)
    total_pos_loss = float(pos_detail_all["Potential Loss (Avg 3W)"].sum())
    log.info(
        "Stock-Out Finished Products (POS): %s items across %s COCO stores (Avg 3W Loss: ₹%.0f)",
        total_pos_count, pos_detail_all["Store Name"].nunique(), total_pos_loss
    )
    return pos_store_summary, pos_detail_all.head(40), total_pos_count, total_pos_loss


def build_zero_soh_loss_datasets(zero_soh_df, bom_df, sales_agg, maps):
    """
    Links Store Zero-Stock-on-Hold Raw Materials (Stock on Hold == 0) ->
    BOM Mapped Finished Products -> Last 3 Weeks' Sales.
    """
    _, region_map, city_map, am_map, _, _, _, has_city = maps

    if zero_soh_df.empty:
        return pd.DataFrame(), pd.DataFrame(), has_city

    store_bom = zero_soh_df.merge(bom_df, on="RM SKU", how="inner")
    if store_bom.empty:
        return pd.DataFrame(), pd.DataFrame(), has_city

    sales_by_sku = {}
    sales_by_key = {}
    sales_by_alnum = {}
    if not sales_agg.empty:
        for idx, r in sales_agg.iterrows():
            b_name = r["branchName"]
            if r["Product SKU"]:
                sales_by_sku.setdefault((b_name, r["Product SKU"]), []).append(idx)
            if r["Item Key"]:
                sales_by_key.setdefault((b_name, r["Item Key"]), []).append(idx)
            if r["Long Key"] and r["Long Key"] != r["Item Key"]:
                sales_by_key.setdefault((b_name, r["Long Key"]), []).append(idx)
            if r["Item Alnum"]:
                sales_by_alnum.setdefault((b_name, r["Item Alnum"]), []).append(idx)

    linked_rows = []
    for _, b_row in store_bom.iterrows():
        b_name = b_row["branchName"]
        matched_indices = (
            sales_by_sku.get((b_name, b_row["Product SKU"]))
            or sales_by_key.get((b_name, b_row["Product Key"]))
            or sales_by_key.get((b_name, b_row["Product Long Key"]))
            or sales_by_alnum.get((b_name, b_row["Product Alnum"]))
            or []
        )

        if matched_indices:
            for s_idx in matched_indices:
                s_row = sales_agg.loc[s_idx]
                linked_rows.append({
                    "branchName": b_name,
                    "Brand": s_row["Brand"],
                    "Source": s_row["Source"],
                    "RM SKU": b_row["RM SKU"],
                    "RM Name": b_row["RM Name"],
                    "RM Category": b_row["RM Category"],
                    "RM Unit": b_row["RM Unit"],
                    "Stock on Hold": b_row["Stock on Hold"],
                    "Product SKU": b_row["Product SKU"] or s_row["Product SKU"],
                    "Product Name": b_row["Product Name"] or s_row["Item Name"],
                    "Product Key": b_row["Product Key"] or s_row["Item Key"],
                    "Category": (
                        b_row["Product Category"]
                        if b_row["Product Category"] != "Uncategorized"
                        else s_row["Rista Category"]
                    ),
                    "LW Sales": float(s_row["LW Sales"]),
                    "L2W Sales": float(s_row["L2W Sales"]),
                    "L3W Sales": float(s_row["L3W Sales"]),
                    "3W Total Sales": float(s_row["3W Total Sales"]),
                    "Potential Loss": float(s_row["Avg 3W Loss"]),
                })
        else:
            inferred_brand = b_row["Product Brand"] if b_row["Product Brand"] in BRANDS else "Frozen Bottle"
            linked_rows.append({
                "branchName": b_name,
                "Brand": inferred_brand,
                "Source": "No 3W Sales",
                "RM SKU": b_row["RM SKU"],
                "RM Name": b_row["RM Name"],
                "RM Category": b_row["RM Category"],
                "RM Unit": b_row["RM Unit"],
                "Stock on Hold": b_row["Stock on Hold"],
                "Product SKU": b_row["Product SKU"],
                "Product Name": b_row["Product Name"],
                "Product Key": b_row["Product Key"],
                "Category": b_row["Product Category"],
                "LW Sales": 0.0,
                "L2W Sales": 0.0,
                "L3W Sales": 0.0,
                "3W Total Sales": 0.0,
                "Potential Loss": 0.0,
            })

    rm_product_df = pd.DataFrame(linked_rows)
    rm_product_df["AM"] = rm_product_df["branchName"].map(am_map).fillna("Unmapped")
    rm_product_df["City"] = rm_product_df["branchName"].map(city_map).fillna("Unmapped") if has_city else "City mapping required"
    rm_product_df["Region"] = rm_product_df["branchName"].map(region_map).fillna("UNKNOWN")

    dedup_keys = ["branchName", "Brand", "Source", "Product Key"]
    prod_dedup_df = (
        rm_product_df.groupby(dedup_keys, dropna=False, as_index=False)
        .agg({
            "AM": "first",
            "City": "first",
            "Region": "first",
            "Category": "first",
            "Product SKU": "first",
            "Product Name": "first",
            "LW Sales": "first",
            "L2W Sales": "first",
            "L3W Sales": "first",
            "3W Total Sales": "first",
            "Potential Loss": "first",
            "RM SKU": lambda s: ", ".join(sorted(set(x for x in s if x))),
            "RM Name": lambda s: ", ".join(sorted(set(x for x in s if x))),
        })
        .rename(columns={
            "RM SKU": "Zero-SOH RM SKUs",
            "RM Name": "Zero Stock on Hold RMs",
        })
    )
    return rm_product_df, prod_dedup_df, has_city


def aggregate_summary(prod_dedup_df, rm_product_df, group_cols, label_col):
    cols = [
        label_col, "Impacted Stores", "Zero-SOH RMs", "Mapped Products",
        "LW Sales", "L2W Sales", "L3W Sales", "3W Total Sales", "Potential Loss (Avg 3W)"
    ]
    if prod_dedup_df.empty:
        return pd.DataFrame(columns=cols)

    rows = []
    for key, part in prod_dedup_df.groupby(group_cols, dropna=False):
        if not isinstance(key, tuple):
            key = (key,)
        label = " / ".join(str(x) for x in key)

        mask = pd.Series(True, index=rm_product_df.index)
        for col_name, val in zip(group_cols, key):
            mask &= (rm_product_df[col_name] == val)
        rm_slice = rm_product_df[mask]

        rows.append({
            label_col: label,
            "Impacted Stores": part["branchName"].nunique(),
            "Zero-SOH RMs": rm_slice[["branchName", "RM SKU"]].drop_duplicates().shape[0],
            "Mapped Products": part[["branchName", "Product Key"]].drop_duplicates().shape[0],
            "LW Sales": part["LW Sales"].sum(),
            "L2W Sales": part["L2W Sales"].sum(),
            "L3W Sales": part["L3W Sales"].sum(),
            "3W Total Sales": part["3W Total Sales"].sum(),
            "Potential Loss (Avg 3W)": part["Potential Loss"].sum(),
        })

    result = pd.DataFrame(rows).sort_values("Potential Loss (Avg 3W)", ascending=False)
    total_row = pd.DataFrame([{
        label_col: "TOTAL",
        "Impacted Stores": prod_dedup_df["branchName"].nunique(),
        "Zero-SOH RMs": rm_product_df[["branchName", "RM SKU"]].drop_duplicates().shape[0],
        "Mapped Products": prod_dedup_df[["branchName", "Product Key"]].drop_duplicates().shape[0],
        "LW Sales": prod_dedup_df["LW Sales"].sum(),
        "L2W Sales": prod_dedup_df["L2W Sales"].sum(),
        "L3W Sales": prod_dedup_df["L3W Sales"].sum(),
        "3W Total Sales": prod_dedup_df["3W Total Sales"].sum(),
        "Potential Loss (Avg 3W)": prod_dedup_df["Potential Loss"].sum(),
    }])
    return pd.concat([result, total_row], ignore_index=True)


def build_raw_material_summary(rm_product_df):
    if rm_product_df.empty:
        return pd.DataFrame()

    rm_store_prod = (
        rm_product_df.groupby(["RM SKU", "RM Name", "RM Unit", "branchName", "Product Key"], as_index=False)
        .agg({
            "Product Name": "first",
            "LW Sales": "sum",
            "L2W Sales": "sum",
            "L3W Sales": "sum",
            "3W Total Sales": "sum",
            "Potential Loss": "sum",
        })
    )

    rows = []
    for (rm_sku, rm_name, rm_unit), part in rm_store_prod.groupby(["RM SKU", "RM Name", "RM Unit"], dropna=False):
        stores = sorted(set(str(x).strip() for x in part["branchName"] if str(x).strip()))
        unique_prods = (
            part[["Product Key", "Product Name"]]
            .drop_duplicates(subset=["Product Key"], keep="first")
            .sort_values("Product Name")
        )
        prod_names = unique_prods["Product Name"].tolist()
        if len(prod_names) <= 5:
            prod_summary = ", ".join(prod_names)
        else:
            prod_summary = ", ".join(prod_names[:5]) + f" (+{len(prod_names) - 5} more)"

        rows.append({
            "RM SKU": rm_sku,
            "RM Name": rm_name,
            "RM Unit": rm_unit,
            "Zero-SOH Stores": len(stores),
            "Zero-SOH Store Names": ", ".join(stores),
            "Mapped Products": len(prod_names),
            "Mapped Product Names": prod_summary,
            "LW Sales": float(part["LW Sales"].sum()),
            "L2W Sales": float(part["L2W Sales"].sum()),
            "L3W Sales": float(part["L3W Sales"].sum()),
            "3W Total Sales": float(part["3W Total Sales"].sum()),
            "Potential Loss (Avg 3W)": float(part["Potential Loss"].sum()),
        })

    return pd.DataFrame(rows).sort_values(
        ["Potential Loss (Avg 3W)", "Zero-SOH Stores"],
        ascending=[False, False]
    ).reset_index(drop=True)


def build_store_raw_material_detail(rm_product_df, top_n=40):
    if rm_product_df.empty:
        return pd.DataFrame()

    rm_store_prod = (
        rm_product_df.groupby(
            ["branchName", "AM", "City", "RM SKU", "RM Name", "Stock on Hold", "Product Key", "Product Name"],
            as_index=False
        )
        .agg({
            "LW Sales": "sum",
            "L2W Sales": "sum",
            "L3W Sales": "sum",
            "3W Total Sales": "sum",
            "Potential Loss": "sum",
        })
    )

    def format_mapped_list(part):
        part_sorted = part.sort_values("Potential Loss", ascending=False)
        items = []
        for _, r in part_sorted.iterrows():
            loss = float(r["Potential Loss"])
            if loss > 0:
                items.append(f"{r['Product Name']} (₹{loss:,.0f})")
            else:
                items.append(r["Product Name"])
        if len(items) <= 4:
            return ", ".join(items)
        return ", ".join(items[:4]) + f" (+{len(items) - 4} more)"

    rows = []
    grp_cols = ["branchName", "AM", "City", "RM SKU", "RM Name", "Stock on Hold"]
    for keys, part in rm_store_prod.groupby(grp_cols, dropna=False):
        b_name, am, city, rm_sku, rm_name, soh_qty = keys
        rows.append({
            "Store": b_name,
            "AM": am,
            "City": city,
            "RM SKU": rm_sku,
            "Raw Material": rm_name,
            "Stock on Hold": soh_qty,
            "Mapped Products (Avg 3W Loss)": format_mapped_list(part),
            "LW Sales": part["LW Sales"].sum(),
            "L2W Sales": part["L2W Sales"].sum(),
            "L3W Sales": part["L3W Sales"].sum(),
            "3W Total Sales": part["3W Total Sales"].sum(),
            "Potential Loss (Avg 3W)": part["Potential Loss"].sum(),
        })

    detail_df = (
        pd.DataFrame(rows)
        .sort_values(["Potential Loss (Avg 3W)", "Store"], ascending=[False, True])
        .head(top_n)
    )
    return detail_df


def build_mapped_product_table(prod_dedup_df, top_n=30):
    if prod_dedup_df.empty:
        return pd.DataFrame()

    prod_grp = (
        prod_dedup_df.groupby(
            ["branchName", "Brand", "AM", "Category", "Product SKU", "Product Name"],
            as_index=False
        )
        .agg({
            "Zero Stock on Hold RMs": lambda s: ", ".join(
                sorted(set(item.strip() for val in s for item in str(val).split(",") if item.strip()))
            ),
            "LW Sales": "sum",
            "L2W Sales": "sum",
            "L3W Sales": "sum",
            "3W Total Sales": "sum",
            "Potential Loss": "sum",
        })
        .sort_values("Potential Loss", ascending=False)
        .head(top_n)
        .rename(columns={
            "branchName": "Store",
            "Product Name": "Mapped Finished Product",
            "Potential Loss": "Potential Loss (Avg 3W)",
        })
    )
    cols = [
        "Store", "Brand", "AM", "Category", "Product SKU", "Mapped Finished Product",
        "Zero Stock on Hold RMs", "LW Sales", "L2W Sales", "L3W Sales",
        "3W Total Sales", "Potential Loss (Avg 3W)"
    ]
    return prod_grp[cols]


def build_category_source_matrix(prod_dedup_df):
    loss_df = prod_dedup_df[prod_dedup_df["Potential Loss"] > 0].copy()
    if loss_df.empty:
        return pd.DataFrame(columns=["Category", "Potential Loss (Avg 3W)"])

    pivot = pd.pivot_table(
        loss_df,
        index="Category",
        columns="Source",
        values="Potential Loss",
        aggfunc="sum",
        fill_value=0.0
    )
    source_order = pivot.sum(axis=0).sort_values(ascending=False).index.tolist()
    pivot = pivot[source_order]
    pivot.insert(0, "Potential Loss (Avg 3W)", pivot.sum(axis=1))
    pivot = pivot.sort_values("Potential Loss (Avg 3W)", ascending=False)

    total_row = pd.DataFrame([pivot.sum(axis=0)], index=["TOTAL"])
    pivot = pd.concat([pivot, total_row]).reset_index().rename(columns={"index": "Category"})
    return pivot


def build_category_store_matrix(prod_dedup_df):
    loss_df = prod_dedup_df[prod_dedup_df["Potential Loss"] > 0].copy()
    if loss_df.empty:
        return pd.DataFrame(columns=["Category", "Potential Loss (Avg 3W)"])

    pivot = pd.pivot_table(
        loss_df,
        index="Category",
        columns="branchName",
        values="Potential Loss",
        aggfunc="sum",
        fill_value=0.0
    )
    store_order = pivot.sum(axis=0).sort_values(ascending=False).index.tolist()
    pivot = pivot[store_order]
    pivot.insert(0, "Potential Loss (Avg 3W)", pivot.sum(axis=1))
    pivot = pivot.sort_values("Potential Loss (Avg 3W)", ascending=False)

    total_row = pd.DataFrame([pivot.sum(axis=0)], index=["TOTAL"])
    pivot = pd.concat([pivot, total_row]).reset_index().rename(columns={"index": "Category"})
    return pivot


def format_money(v, hide_zero=False):
    if pd.isna(v):
        return ""
    val = float(v)
    if hide_zero and round(val) == 0:
        return "-"
    return f"₹{val:,.0f}"


def format_pct(v):
    return "-" if pd.isna(v) else f"{float(v) * 100:.1f}%"


def format_int(v):
    if pd.isna(v):
        return "0"
    return f"{int(round(float(v))):,}"


def format_stock(v):
    if pd.isna(v):
        return "0"
    val = float(v)
    return f"{val:g}"


def render_html_table(
    df,
    percentage_cols=None,
    ratio_cols=None,
    int_cols=None,
    stock_cols=None,
    money_cols=None,
    all_money_except=None,
    hide_zero=False,
    header_bg="#1f4e78"
):
    if df.empty:
        return "<p>No data available.</p>"

    percentage_cols = set(percentage_cols or [])
    ratio_cols = set(ratio_cols or [])
    int_cols = set(int_cols or [])
    stock_cols = set(stock_cols or [])
    money_cols = set(money_cols or [])
    all_money_except = set(all_money_except or [])
    money_suffixes = ("LW Sales", "L2W Sales", "L3W Sales", "3W Total Sales", "Potential Loss (Avg 3W)")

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

            if all_money_except and col not in all_money_except:
                text_align = "right"
                disp = format_money(raw_val, hide_zero=hide_zero)
            elif col in percentage_cols or col.endswith("Avail %") or col.endswith("Availability %"):
                text_align = "right"
                disp = format_pct(raw_val)
                if pd.notna(raw_val) and float(raw_val) < AVAIL_ALERT_THRESHOLD:
                    bg_hex = "#f9d6d5" if float(raw_val) == 0 else "#fde8e8"
                    cell_style += f"background:{bg_hex};color:#9b1c1c;font-weight:bold;"
            elif col in ratio_cols or col.endswith("In-Stock / Items"):
                text_align = "center"
                disp = "-" if pd.isna(raw_val) or not str(raw_val).strip() else str(raw_val)
            elif col in stock_cols:
                text_align = "right"
                disp = format_stock(raw_val)
                cell_style += "background:#fef3c7;color:#92400e;font-weight:bold;"
            elif col in int_cols:
                text_align = "right"
                disp = format_int(raw_val)
            elif col in money_cols or col.endswith(money_suffixes):
                text_align = "right"
                disp = format_money(raw_val, hide_zero=hide_zero)
                if col == "Potential Loss (Avg 3W)" and not is_total and pd.notna(raw_val) and float(raw_val) > 0:
                    cell_style += "font-weight:bold;"
            else:
                disp = "-" if pd.isna(raw_val) else str(raw_val)
                if col in {
                    "Mapped Products (Avg 3W Loss)",
                    "Mapped Product Names",
                    "Zero Stock on Hold RMs",
                    "Zero-SOH Store Names",
                    "Stock-Out Finished Products",
                }:
                    cell_style = f"padding:7px;border:1px solid #e5e5e5;min-width:220px;max-width:380px;white-space:normal;{row_bg}"

            cells.append(f'<td style="{cell_style}text-align:{text_align};">{html.escape(disp)}</td>')
        body_rows.append(f"<tr>{''.join(cells)}</tr>")

    return (
        '<table style="border-collapse:collapse;font-family:Arial;font-size:12px;background:#fff;">'
        f"<thead><tr>{header_html}</tr></thead>"
        f"<tbody>{''.join(body_rows)}</tbody>"
        "</table>"
    )


def create_insights(
    brand_df,
    city_df,
    am_df,
    rm_summary_df,
    prod_dedup_df,
    avail_kpis,
    total_pos_count,
    total_pos_loss,
    neg_stock_count,
    has_city
):
    ov = avail_kpis.get("Overall", {})
    fb = avail_kpis.get("Frozen Bottle", {})
    md = avail_kpis.get("Madno", {})
    avail_text = (
        f"Live Menu Availability: <b>{format_pct(ov.get('avail'))}</b> "
        f"({ov.get('in_stock', 0)} / {ov.get('total', 0)} items live) — "
        f"<b>Frozen Bottle:</b> {format_pct(fb.get('avail'))} ({fb.get('in_stock', 0)} / {fb.get('total', 0)}), "
        f"<b>Madno:</b> {format_pct(md.get('avail'))} ({md.get('in_stock', 0)} / {md.get('total', 0)})."
    )

    pos_text = (
        f"<b>Stock-Out Finished Products (POS):</b> <b>{total_pos_count}</b> finished products marked Sold Out "
        f"with <b>{format_money(total_pos_loss)}/day</b> potential loss (Avg 3W)."
    )

    usable_brand = brand_df[brand_df["Brand"] != "TOTAL"]
    brand_text = (
        f"<b>{usable_brand.iloc[0]['Brand']}</b> has the highest Zero-Stock-on-Hold RM potential loss "
        f"({format_money(usable_brand.iloc[0]['Potential Loss (Avg 3W)'])}/day; "
        f"3W Sales: {format_money(usable_brand.iloc[0]['3W Total Sales'])})."
        if not usable_brand.empty else "Brand Zero-Stock-on-Hold insight unavailable."
    )

    rm_text = (
        f"Top Zero-Stock-on-Hold raw material (Stock on Hold = 0; {neg_stock_count} negative-stock entries excluded) is "
        f"<b>{rm_summary_df.iloc[0]['RM Name']} ({rm_summary_df.iloc[0]['RM SKU']})</b>, "
        f"at 0 stock in <b>{int(rm_summary_df.iloc[0]['Zero-SOH Stores'])}</b> COCO stores and mapped to "
        f"<b>{int(rm_summary_df.iloc[0]['Mapped Products'])}</b> products "
        f"({format_money(rm_summary_df.iloc[0]['Potential Loss (Avg 3W)'])}/day potential loss)."
        if not rm_summary_df.empty else f"No moving raw materials at exact 0 Stock on Hold ({neg_stock_count} negative-stock entries excluded)."
    )

    if not prod_dedup_df.empty:
        top_prod = (
            prod_dedup_df.groupby(["Product Name", "Brand"], as_index=False)["Potential Loss"]
            .sum()
            .sort_values("Potential Loss", ascending=False)
            .iloc[0]
        )
        prod_text = (
            f"Most impacted BOM-mapped finished product is <b>{top_prod['Product Name']} ({top_prod['Brand']})</b> "
            f"({format_money(top_prod['Potential Loss'])}/day potential loss)."
        )
    else:
        prod_text = "No BOM-mapped product loss from Zero-Stock-on-Hold RMs."

    if has_city:
        usable_city = city_df[city_df["City"] != "TOTAL"]
        city_text = (
            f"<b>{usable_city.iloc[0]['City']}</b> has the highest city-level potential loss "
            f"({format_money(usable_city.iloc[0]['Potential Loss (Avg 3W)'])}/day)."
            if not usable_city.empty else "City insight unavailable."
        )
    else:
        city_text = "City mapping not found in Help Sheet G:N; showing Region fallback."

    usable_am = am_df[am_df["AM"] != "TOTAL"]
    am_text = (
        f"AM <b>{usable_am.iloc[0]['AM']}</b> has the highest patch potential loss "
        f"({format_money(usable_am.iloc[0]['Potential Loss (Avg 3W)'])}/day across "
        f"{int(usable_am.iloc[0]['Impacted Stores'])} impacted stores)."
        if not usable_am.empty else "AM insight unavailable."
    )

    return avail_text, pos_text, brand_text, rm_text, prod_text, city_text, am_text


def send_report(
    city_avail_df,
    store_avail_wide_df,
    brand_store_avail_tables,
    avail_kpis,
    pos_store_summary,
    pos_detail_top,
    total_pos_count,
    total_pos_loss,
    brand_table,
    city_table,
    am_table,
    rm_summary_df,
    store_rm_detail_df,
    mapped_prod_df,
    cat_source_matrix,
    cat_matrix,
    prod_dedup_df,
    neg_stock_count,
    total_coco_stores,
    has_city,
    now
):
    user = os.environ["EMAIL_USER"]
    password = os.environ["EMAIL_PASS"]
    to_email = os.getenv("EMAIL_TO_REVENUE_LOSS") or os.getenv("EMAIL_TO", "")
    cc_email = os.getenv("EMAIL_CC_REVENUE_LOSS") or os.getenv("EMAIL_CC", "")
    if not to_email.strip():
        raise ValueError("Set EMAIL_TO_REVENUE_LOSS or EMAIL_TO for the Revenue Loss email")

    tot = brand_table[brand_table["Brand"] == "TOTAL"].iloc[0]
    impacted_stores = int(tot["Impacted Stores"])
    zero_soh_rm_instances = int(tot["Zero-SOH RMs"])
    total_3w_sales = float(tot["3W Total Sales"])
    total_potential_loss = float(tot["Potential Loss (Avg 3W)"])

    ov_avail = avail_kpis.get("Overall", {})
    avail_ins, pos_ins, brand_ins, rm_ins, prod_ins, city_ins, am_ins = create_insights(
        brand_table, city_table, am_table, rm_summary_df, prod_dedup_df,
        avail_kpis, total_pos_count, total_pos_loss, neg_stock_count, has_city
    )
    geo_heading = "City Level" if has_city else "Region Level"

    brand_cards_html = []
    for brand in BRANDS:
        b_tbl = brand_store_avail_tables.get(brand, pd.DataFrame())
        b_html = render_html_table(
            b_tbl,
            percentage_cols=["Availability %"],
            ratio_cols=["In-Stock / Items"],
            header_bg="#6a1b9a"
        )
        brand_cards_html.append(
            f'<td style="vertical-align:top;padding-right:20px;">'
            f'<h3 style="color:#6a1b9a;margin:0 0 6px 0;">{html.escape(brand)}</h3>'
            f"{b_html}"
            f"</td>"
        )
    per_brand_store_html = (
        '<div style="overflow-x:auto;">'
        f'<table style="border-collapse:collapse;"><tr>{"".join(brand_cards_html)}</tr></table>'
        "</div>"
    )

    int_cols = [
        "Impacted Stores", "Zero-SOH RMs", "Mapped Products", "Zero-SOH Stores",
        "Frozen Bottle Stock-Out", "Madno Stock-Out", "Total Stock-Out Products"
    ]

    body = f"""
    <div style="font-family:Arial;background:#f4f6f9;padding:20px;color:#222">
      <h1 style="color:#1f4e78">📊 Availability, Stock-Out Products &amp; Zero Stock on Hold RM Loss</h1>
      <p>Business date: <b>{get_business_day(now).strftime('%d %b %Y')}</b>
      | Snapshot time: <b>{now.strftime('%I:%M %p')}</b></p>

      <div style="background:#fff;padding:16px;border-radius:8px;margin-bottom:18px">
        <h2>Executive Insights</h2>
        <p>
          <b>Live Menu Availability (In-Stock / Items):</b> {format_pct(ov_avail.get('avail'))}
          ({ov_avail.get('in_stock', 0)} / {ov_avail.get('total', 0)} items) &nbsp;|&nbsp;
          <b>Stock-Out Finished Products (POS):</b> {total_pos_count} ({format_money(total_pos_loss)}/day) &nbsp;|&nbsp;
          <b>COCO Stores with Zero-SOH RMs:</b> {impacted_stores} / {total_coco_stores}<br/>
          <b>Zero-SOH RM Instances (Stock on Hold = 0):</b> {zero_soh_rm_instances}
          <span style="color:#666;font-size:11px;">(Negative stock &lt; 0 excluded: {neg_stock_count} entries)</span> &nbsp;|&nbsp;
          <b>Mapped 3W Sales:</b> {format_money(total_3w_sales)} &nbsp;|&nbsp;
          <b>Potential Daily Loss (Avg 3W):</b> <span style="color:#9b1c1c;">{format_money(total_potential_loss)}</span>
        </p>
        <ul>
          <li>{avail_ins}</li>
          <li>{pos_ins}</li>
          <li>{brand_ins}</li>
          <li>{rm_ins}</li>
          <li>{prod_ins}</li>
          <li>{city_ins}</li>
          <li>{am_ins}</li>
        </ul>
      </div>

      <!-- PART A: LIVE MENU AVAILABILITY -->
      <h2>1. {geo_heading} Availability by Brand</h2>
      <p style="font-size:12px;color:#555">
        COCO stores from '{AVAILABILITY_ITEM_TAB}' tab (Availability % = In-Stock / Tracked Items), sorted lowest availability first.
      </p>
      <div style="overflow-x:auto;">
        {render_html_table(city_avail_df)}
      </div>
      <br/>

      <h2>2. Store-Level Availability by Brand (Combined Overview)</h2>
      <p style="font-size:12px;color:#555">
        Side-by-side Frozen Bottle and Madno availability &amp; in-stock item counts across all COCO stores (with Area Manager).
      </p>
      <div style="overflow-x:auto;">
        {render_html_table(store_avail_wide_df)}
      </div>
      <br/>

      <h2>3. Store-Level Availability &amp; In-Stock / Items by Brand</h2>
      <p style="font-size:12px;color:#555">
        Store Name | Availability % (sorted ascending) | In-Stock / Items per brand.
      </p>
      {per_brand_store_html}
      <br/>

      <!-- PART B: STOCK-OUT FINISHED PRODUCTS (POS) -->
      <hr style="border:none;border-top:2px solid #d9d9d9;margin:24px 0;"/>
      <h1 style="color:#6a1b9a;font-size:20px;">🚫 Stock-Out Finished Products (Rista POS Sold-Out Items)</h1>
      <p style="font-size:11px;color:#666">
        Finished menu products marked Stock-Out / Sold Out on Rista POS across COCO stores, paired with their last 3 weeks' sales (LW, L2W, L3W).
      </p>

      <h2>4. Store-Wise Stock-Out Finished Products Summary</h2>
      <div style="overflow-x:auto;">
        {render_html_table(pos_store_summary, int_cols=int_cols, header_bg="#6a1b9a")}
      </div>
      <br/>

      <h2>5. Top {len(pos_detail_top)} Stock-Out Finished Products (of {total_pos_count})</h2>
      <div style="overflow-x:auto;">
        {render_html_table(pos_detail_top, header_bg="#6a1b9a")}
      </div>
      <br/>

      <!-- PART C: ZERO STOCK ON HOLD RAW MATERIALS -> MAPPED PRODUCTS -->
      <hr style="border:none;border-top:2px solid #d9d9d9;margin:24px 0;"/>
      <h1 style="color:#1f4e78;font-size:20px;">📦 Zero Stock on Hold Raw Materials &amp; Mapped Product Potential Revenue Loss</h1>
      <p style="font-size:11px;color:#666">
        Tracks moving raw materials (LW Sales Qty &gt; 0) with exact <b>Zero Stock on Hold (Stock on Hold = 0)</b> in Rista
        Inventory activity ledgers. Negative stock (&lt; 0, unpunched GRN / recipe variance) is excluded so only true zero-stock
        raw materials are mapped to finished products for LW (−7d), L2W (−14d), and L3W (−21d) revenue loss.
      </p>

      <h2>6. Overall Brand Zero Stock on Hold Loss Summary</h2>
      <div style="overflow-x:auto;">
        {render_html_table(brand_table, int_cols=int_cols)}
      </div>
      <br/>

      <h2>7. {geo_heading} Zero Stock on Hold Loss Summary</h2>
      <div style="overflow-x:auto;">
        {render_html_table(city_table, int_cols=int_cols)}
      </div>
      <br/>

      <h2>8. Area Manager (AM) Zero Stock on Hold Loss Summary</h2>
      <div style="overflow-x:auto;">
        {render_html_table(am_table, int_cols=int_cols)}
      </div>
      <br/>

      <h2>9. Zero Stock on Hold Raw Materials &amp; Mapped Products Summary</h2>
      <p style="font-size:12px;color:#555">
        Raw materials at exact 0 Stock on Hold (negative stock excluded), ranked by potential revenue loss of their mapped finished products.
      </p>
      <div style="overflow-x:auto;">
        {render_html_table(rm_summary_df, int_cols=int_cols)}
      </div>
      <br/>

      <h2>10. Store × Zero Stock on Hold Raw Material → Mapped Products &amp; 3W Sales (Top {len(store_rm_detail_df)})</h2>
      <p style="font-size:12px;color:#555">
        Actionable store-level list of Zero Stock on Hold raw materials, mapped finished products, and 3W sales.
      </p>
      <div style="overflow-x:auto;">
        {render_html_table(store_rm_detail_df, stock_cols=["Stock on Hold"])}
      </div>
      <br/>

      <h2>11. Top {len(mapped_prod_df)} Affected Finished Products (from Zero Stock on Hold RMs)</h2>
      <p style="font-size:12px;color:#555">
        Finished products mapped to Zero Stock on Hold raw materials, showing the exact missing raw material(s) and 3W sales.
      </p>
      <div style="overflow-x:auto;">
        {render_html_table(mapped_prod_df)}
      </div>
      <br/>

      <h2>12. Source × Category Potential Revenue Loss (Avg 3W)</h2>
      <div style="overflow-x:auto;">
        {render_html_table(cat_source_matrix, all_money_except=["Category"], hide_zero=True)}
      </div>
      <br/>

      <h2>13. Category × Store Potential Revenue Loss (Avg 3W)</h2>
      <div style="overflow-x:auto;">
        {render_html_table(cat_matrix, all_money_except=["Category"], hide_zero=True)}
      </div>
    </div>
    """

    msg = MIMEMultipart("alternative")
    msg["From"] = user
    msg["To"] = to_email
    if cc_email:
        msg["Cc"] = cc_email
    msg["Subject"] = f"📉 Availability, Stock-Out Products & Zero SOH RM Loss - {get_business_day(now).strftime('%d %b %Y')}"
    msg.attach(MIMEText(body, "html", "utf-8"))

    recipients = [x.strip() for x in (to_email + "," + cc_email).split(",") if x.strip()]
    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
        server.starttls()
        server.login(user, password)
        server.sendmail(user, recipients, msg.as_string())
    log.info("Availability, Stock-Out Products & Zero SOH RM Loss email sent to %s", ", ".join(recipients))


def run_revenue_loss_report():
    now = ist_now()
    client = get_gspread_client()
    maps = read_master_maps(client)
    store_type = maps[0]
    sheet_branch_codes = maps[6]

    # Part A: Read City & Store Level Availability by Brand from Google Sheet
    city_avail_df, store_avail_wide_df, brand_store_avail_tables, avail_kpis = read_brand_availability(
        client, maps, now
    )

    # Fetch Rista BOM, Product Catalog, Active COCO Branches & 3-Week Sales
    bom_df, product_catalog = fetch_inventory_and_bom()
    coco_branches = get_coco_branches(store_type, sheet_branch_codes)
    sales_agg = fetch_last_3_weeks_sales(coco_branches, maps, now)

    # Part B: Stock-Out Finished Products (from Rista POS /v1/items/soldout)
    pos_store_summary, pos_detail_top, total_pos_count, total_pos_loss = fetch_pos_stockout_products(
        coco_branches, product_catalog, sales_agg, maps, now
    )

    # Part C: Zero Stock on Hold Raw Materials (Stock on Hold == 0; Negative Stock < 0 excluded)
    zero_soh_df, neg_stock_count = fetch_zero_stock_on_hold_raw_materials(coco_branches, bom_df, now)
    rm_product_df, prod_dedup_df, has_city = build_zero_soh_loss_datasets(
        zero_soh_df, bom_df, sales_agg, maps
    )

    if prod_dedup_df.empty:
        log.warning("No moving raw materials with exact Zero Stock on Hold mapped to products found today.")
        brand_table = pd.DataFrame([{
            "Brand": "TOTAL", "Impacted Stores": 0, "Zero-SOH RMs": 0, "Mapped Products": 0,
            "LW Sales": 0.0, "L2W Sales": 0.0, "L3W Sales": 0.0,
            "3W Total Sales": 0.0, "Potential Loss (Avg 3W)": 0.0
        }])
        city_col = "City" if has_city else "Region"
        city_table = pd.DataFrame(columns=brand_table.columns.str.replace("Brand", city_col))
        am_table = pd.DataFrame(columns=brand_table.columns.str.replace("Brand", "AM"))
        rm_summary_df = pd.DataFrame()
        store_rm_detail_df = pd.DataFrame()
        mapped_prod_df = pd.DataFrame()
        cat_source_matrix = pd.DataFrame()
        cat_matrix = pd.DataFrame()
    else:
        brand_table = aggregate_summary(prod_dedup_df, rm_product_df, ["Brand"], "Brand")
        city_col = "City" if has_city else "Region"
        city_table = aggregate_summary(prod_dedup_df, rm_product_df, [city_col], city_col)
        am_table = aggregate_summary(prod_dedup_df, rm_product_df, ["AM"], "AM")
        rm_summary_df = build_raw_material_summary(rm_product_df)
        store_rm_detail_df = build_store_raw_material_detail(rm_product_df, top_n=40)
        mapped_prod_df = build_mapped_product_table(prod_dedup_df, top_n=30)
        cat_source_matrix = build_category_source_matrix(prod_dedup_df)
        cat_matrix = build_category_store_matrix(prod_dedup_df)

    send_report(
        city_avail_df=city_avail_df,
        store_avail_wide_df=store_avail_wide_df,
        brand_store_avail_tables=brand_store_avail_tables,
        avail_kpis=avail_kpis,
        pos_store_summary=pos_store_summary,
        pos_detail_top=pos_detail_top,
        total_pos_count=total_pos_count,
        total_pos_loss=total_pos_loss,
        brand_table=brand_table,
        city_table=city_table,
        am_table=am_table,
        rm_summary_df=rm_summary_df,
        store_rm_detail_df=store_rm_detail_df,
        mapped_prod_df=mapped_prod_df,
        cat_source_matrix=cat_source_matrix,
        cat_matrix=cat_matrix,
        prod_dedup_df=prod_dedup_df,
        neg_stock_count=neg_stock_count,
        total_coco_stores=len(coco_branches),
        has_city=has_city,
        now=now
    )


if __name__ == "__main__":
    run_revenue_loss_report()
