"""
Top-of-Mail Brand Availability + Raw-Material Stock-Out Revenue Loss Email
--------------------------------------------------------------------------
Part A (Top of Email - Availability):
  Reads live item status ('Now' == LIVE vs total tracked items) from the 'Today'
  tab of the availability workbook for COCO stores and calculates
  Availability % = In-Stock / Total Items:
    1. City-Level Availability by Brand
    2. Store-Level Availability by Brand (Combined Overview, with AM Name)
    3. Store-Level | Availability % | In-Stock / Items by Brand

Part B (Stock-Out Raw Materials & Mapped Product Potential Revenue Loss):
  1. Fetches BOM / recipe mappings from Rista GET /v1/inventory/items
     (Raw Material SKU -> Finished Product SKUs).
  2. Fetches actual store-level inventory ledgers via Rista
     GET /v1/inventory/item/activity/page (Today live Closing Stock with
     Yesterday carry-forward + Last Week Sales Qty) and flags only moving
     raw materials (LW Sales Qty > 0) with Live Stock <= 0 at each COCO store.
  3. Fetches last 3 weeks' sales (LW -7d, L2W -14d, L3W -21d) of those mapped
     finished products via Rista GET /v1/sales/page (Closed, COCO;
     Net Sales = item_netDiscountAmount + item_netAmount).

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

    # 3. Per-Brand Store Level | Availability % | In-Stock / Items (Reference Layout)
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


def fetch_bom_mapping():
    """
    Fetches Rista inventory items and flattens bomVariants -> materials into a
    Raw Material SKU -> Finished Product mapping table.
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
    for it in all_items:
        sku = str(it.get("skuCode") or it.get("itemCode") or "").strip()
        if sku:
            item_catalog[sku] = {
                "name": str(it.get("name") or it.get("shortName") or it.get("longName") or sku).strip(),
                "category": str(it.get("categoryName") or "Uncategorized").strip() or "Uncategorized",
                "unit": str(it.get("measuringUnit") or it.get("uom") or "").strip(),
                "status": str(it.get("status") or "").strip().lower(),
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
        parent_brand = str(parent.get("brandName") or "").strip()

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
    return bom_df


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


def fetch_stockout_raw_materials(coco_branches, bom_df, now):
    """
    Fetches actual store-level inventory ledgers via GET /v1/inventory/item/activity/page:
      - Today (business_day)       : Live intraday Closing Stock
      - Yesterday (business_day-1d): Carry-forward Closing Stock for items with no movement yet today
      - Last Week (business_day-7d): Last Week Sales Qty (excludes unassigned / non-moving SKUs)
    Returns ONLY moving raw materials (LW Sales Qty > 0) with Live Stock <= 0 at each store.
    """
    business_day = get_business_day(now)
    today_str = business_day.strftime("%Y-%m-%d")
    yest_str = (business_day - timedelta(days=1)).strftime("%Y-%m-%d")
    lw_str = (business_day - timedelta(days=7)).strftime("%Y-%m-%d")

    log.info(
        "Fetching /v1/inventory/item/activity/page across %s COCO stores for Live Stock (%s, carry-forward %s) & LW Sales Qty (%s)...",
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
        return pd.DataFrame(columns=["branchCode", "branchName", "RM SKU", "Current Stock"])

    merged["Has Today Activity"] = merged["Has Today Activity"].fillna(False)
    merged["Yest Closing Stock"] = merged["Yest Closing Stock"].fillna(0.0)
    merged["Live Stock"] = merged["Today Closing Stock"].where(
        merged["Has Today Activity"], merged["Yest Closing Stock"]
    ).fillna(0.0)
    merged["LW Sales Qty"] = merged["LW Sales Qty"].fillna(0.0)

    # Keep only moving store-RM pairs (LW Sales Qty > 0) where Live Stock <= 0
    moving = merged[merged["LW Sales Qty"].round(2) > 0].copy()
    stockout_df = moving[moving["Live Stock"].round(2) <= 0][
        ["branchCode", "branchName", "RM SKU", "Live Stock"]
    ].rename(columns={"Live Stock": "Current Stock"}).drop_duplicates(
        subset=["branchCode", "RM SKU"], keep="first"
    ).reset_index(drop=True)

    log.info(
        "Moving store-RM pairs=%s | Stock-out RM instances (Live Stock <= 0)=%s (%s unique SKUs across %s COCO stores)",
        len(moving),
        len(stockout_df),
        stockout_df["RM SKU"].nunique() if not stockout_df.empty else 0,
        stockout_df["branchName"].nunique() if not stockout_df.empty else 0,
    )
    return stockout_df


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


def build_stockout_loss_datasets(stockout_df, bom_df, sales_agg, maps):
    """
    Links Store Stock-Out Raw Materials -> BOM Mapped Finished Products -> 3W Sales.
    """
    _, region_map, city_map, am_map, _, _, _, has_city = maps

    if stockout_df.empty:
        return pd.DataFrame(), pd.DataFrame(), has_city

    store_bom = stockout_df.merge(bom_df, on="RM SKU", how="inner")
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
                    "Current Stock": b_row["Current Stock"],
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
                "Current Stock": b_row["Current Stock"],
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
            "RM SKU": "Stock-Out RM SKUs",
            "RM Name": "Stock-Out Raw Materials",
        })
    )
    return rm_product_df, prod_dedup_df, has_city


def aggregate_summary(prod_dedup_df, rm_product_df, group_cols, label_col):
    cols = [
        label_col, "Impacted Stores", "Stock-Out RMs", "Mapped Products",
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
            "Stock-Out RMs": rm_slice[["branchName", "RM SKU"]].drop_duplicates().shape[0],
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
        "Stock-Out RMs": rm_product_df[["branchName", "RM SKU"]].drop_duplicates().shape[0],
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
            "Stock-Out Stores": len(stores),
            "Stock-Out Store Names": ", ".join(stores),
            "Mapped Products": len(prod_names),
            "Mapped Product Names": prod_summary,
            "LW Sales": float(part["LW Sales"].sum()),
            "L2W Sales": float(part["L2W Sales"].sum()),
            "L3W Sales": float(part["L3W Sales"].sum()),
            "3W Total Sales": float(part["3W Total Sales"].sum()),
            "Potential Loss (Avg 3W)": float(part["Potential Loss"].sum()),
        })

    return pd.DataFrame(rows).sort_values(
        ["Potential Loss (Avg 3W)", "Stock-Out Stores"],
        ascending=[False, False]
    ).reset_index(drop=True)


def build_store_raw_material_detail(rm_product_df, top_n=40):
    if rm_product_df.empty:
        return pd.DataFrame()

    rm_store_prod = (
        rm_product_df.groupby(
            ["branchName", "AM", "City", "RM SKU", "RM Name", "Current Stock", "Product Key", "Product Name"],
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
    grp_cols = ["branchName", "AM", "City", "RM SKU", "RM Name", "Current Stock"]
    for keys, part in rm_store_prod.groupby(grp_cols, dropna=False):
        b_name, am, city, rm_sku, rm_name, cur_stock = keys
        rows.append({
            "Store": b_name,
            "AM": am,
            "City": city,
            "RM SKU": rm_sku,
            "Raw Material": rm_name,
            "Stock": cur_stock,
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
            "Stock-Out Raw Materials": lambda s: ", ".join(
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
            "Product Name": "Mapped Product",
            "Potential Loss": "Potential Loss (Avg 3W)",
        })
    )
    cols = [
        "Store", "Brand", "AM", "Category", "Product SKU", "Mapped Product",
        "Stock-Out Raw Materials", "LW Sales", "L2W Sales", "L3W Sales",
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
                cell_style += "background:#fde8e8;color:#9b1c1c;font-weight:bold;"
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
                if col in {"Mapped Products (Avg 3W Loss)", "Mapped Product Names", "Stock-Out Raw Materials", "Stock-Out Store Names"}:
                    cell_style = f"padding:7px;border:1px solid #e5e5e5;min-width:220px;max-width:380px;white-space:normal;{row_bg}"

            cells.append(f'<td style="{cell_style}text-align:{text_align};">{html.escape(disp)}</td>')
        body_rows.append(f"<tr>{''.join(cells)}</tr>")

    return (
        '<table style="border-collapse:collapse;font-family:Arial;font-size:12px;background:#fff;">'
        f"<thead><tr>{header_html}</tr></thead>"
        f"<tbody>{''.join(body_rows)}</tbody>"
        "</table>"
    )


def create_insights(brand_df, city_df, am_df, rm_summary_df, prod_dedup_df, avail_kpis, has_city):
    ov = avail_kpis.get("Overall", {})
    fb = avail_kpis.get("Frozen Bottle", {})
    md = avail_kpis.get("Madno", {})
    avail_text = (
        f"Live Menu Availability: <b>{format_pct(ov.get('avail'))}</b> "
        f"({ov.get('in_stock', 0)} / {ov.get('total', 0)} items live) — "
        f"<b>Frozen Bottle:</b> {format_pct(fb.get('avail'))} ({fb.get('in_stock', 0)} / {fb.get('total', 0)}), "
        f"<b>Madno:</b> {format_pct(md.get('avail'))} ({md.get('in_stock', 0)} / {md.get('total', 0)})."
    )

    usable_brand = brand_df[brand_df["Brand"] != "TOTAL"]
    brand_text = (
        f"<b>{usable_brand.iloc[0]['Brand']}</b> has the highest stock-out potential revenue loss "
        f"({format_money(usable_brand.iloc[0]['Potential Loss (Avg 3W)'])}/day; "
        f"3W Sales: {format_money(usable_brand.iloc[0]['3W Total Sales'])})."
        if not usable_brand.empty else "Brand revenue loss insight unavailable."
    )

    rm_text = (
        f"Top stock-out raw material is <b>{rm_summary_df.iloc[0]['RM Name']} ({rm_summary_df.iloc[0]['RM SKU']})</b>, "
        f"stocked out in <b>{int(rm_summary_df.iloc[0]['Stock-Out Stores'])}</b> COCO stores and mapped to "
        f"<b>{int(rm_summary_df.iloc[0]['Mapped Products'])}</b> products "
        f"({format_money(rm_summary_df.iloc[0]['Potential Loss (Avg 3W)'])}/day potential loss)."
        if not rm_summary_df.empty else "No moving stocked-out raw materials mapped to products."
    )

    if not prod_dedup_df.empty:
        top_prod = (
            prod_dedup_df.groupby(["Product Name", "Brand"], as_index=False)["Potential Loss"]
            .sum()
            .sort_values("Potential Loss", ascending=False)
            .iloc[0]
        )
        prod_text = (
            f"Most impacted finished product is <b>{top_prod['Product Name']} ({top_prod['Brand']})</b> "
            f"({format_money(top_prod['Potential Loss'])}/day potential loss)."
        )
    else:
        prod_text = "No mapped product revenue loss recorded."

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

    return avail_text, brand_text, rm_text, prod_text, city_text, am_text


def send_report(
    city_avail_df,
    store_avail_wide_df,
    brand_store_avail_tables,
    avail_kpis,
    brand_table,
    city_table,
    am_table,
    rm_summary_df,
    store_rm_detail_df,
    mapped_prod_df,
    cat_source_matrix,
    cat_matrix,
    prod_dedup_df,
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
    stockout_rm_instances = int(tot["Stock-Out RMs"])
    total_3w_sales = float(tot["3W Total Sales"])
    total_potential_loss = float(tot["Potential Loss (Avg 3W)"])

    ov_avail = avail_kpis.get("Overall", {})
    avail_ins, brand_ins, rm_ins, prod_ins, city_ins, am_ins = create_insights(
        brand_table, city_table, am_table, rm_summary_df, prod_dedup_df, avail_kpis, has_city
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

    int_cols = ["Impacted Stores", "Stock-Out RMs", "Mapped Products", "Stock-Out Stores"]

    body = f"""
    <div style="font-family:Arial;background:#f4f6f9;padding:20px;color:#222">
      <h1 style="color:#1f4e78">📊 Availability &amp; Raw-Material Stock-Out Revenue Loss</h1>
      <p>Business date: <b>{get_business_day(now).strftime('%d %b %Y')}</b>
      | Snapshot time: <b>{now.strftime('%I:%M %p')}</b></p>

      <div style="background:#fff;padding:16px;border-radius:8px;margin-bottom:18px">
        <h2>Executive Insights</h2>
        <p>
          <b>Live Menu Availability (In-Stock / Items):</b> {format_pct(ov_avail.get('avail'))}
          ({ov_avail.get('in_stock', 0)} / {ov_avail.get('total', 0)} items) &nbsp;|&nbsp;
          <b>COCO Stores with RM Stock-Out:</b> {impacted_stores} / {total_coco_stores} &nbsp;|&nbsp;
          <b>Stock-Out RM Instances:</b> {stockout_rm_instances}<br/>
          <b>Last 3 Weeks' Sales of Mapped Products (LW + L2W + L3W):</b> {format_money(total_3w_sales)} &nbsp;|&nbsp;
          <b>Potential Daily Revenue Loss (Avg 3W):</b> <span style="color:#9b1c1c;">{format_money(total_potential_loss)}</span>
        </p>
        <ul>
          <li>{avail_ins}</li>
          <li>{brand_ins}</li>
          <li>{rm_ins}</li>
          <li>{prod_ins}</li>
          <li>{city_ins}</li>
          <li>{am_ins}</li>
        </ul>
      </div>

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

      <hr style="border:none;border-top:2px solid #d9d9d9;margin:24px 0;"/>
      <h1 style="color:#1f4e78;font-size:20px;">📦 Stock-Out Raw Materials &amp; Mapped Product Potential Revenue Loss</h1>
      <p style="font-size:11px;color:#666">
        Identifies moving raw materials (LW Sales Qty &gt; 0) with Live Closing Stock &le; 0 in Rista Inventory
        activity ledgers across COCO stores, maps each stocked-out raw material to finished menu products via Rista BOM
        recipes, and pulls Closed Net Sales (item_netDiscountAmount + item_netAmount) for LW (−7d), L2W (−14d), and L3W (−21d).
      </p>

      <h2>4. Overall Brand Stock-Out Loss Summary</h2>
      <div style="overflow-x:auto;">
        {render_html_table(brand_table, int_cols=int_cols)}
      </div>
      <br/>

      <h2>5. {geo_heading} Stock-Out Loss Summary</h2>
      <div style="overflow-x:auto;">
        {render_html_table(city_table, int_cols=int_cols)}
      </div>
      <br/>

      <h2>6. Area Manager (AM) Stock-Out Loss Summary</h2>
      <div style="overflow-x:auto;">
        {render_html_table(am_table, int_cols=int_cols)}
      </div>
      <br/>

      <h2>7. Stock-Out Raw Materials &amp; Mapped Products Summary</h2>
      <p style="font-size:12px;color:#555">
        Stocked-out raw materials ranked by potential revenue loss of their mapped finished products.
      </p>
      <div style="overflow-x:auto;">
        {render_html_table(rm_summary_df, int_cols=int_cols)}
      </div>
      <br/>

      <h2>8. Store × Stock-Out Raw Material → Mapped Products &amp; 3W Sales (Top {len(store_rm_detail_df)})</h2>
      <p style="font-size:12px;color:#555">
        Actionable store-level list of stocked-out raw materials, current stock, mapped finished products, and 3W sales.
      </p>
      <div style="overflow-x:auto;">
        {render_html_table(store_rm_detail_df, stock_cols=["Stock"])}
      </div>
      <br/>

      <h2>9. Top {len(mapped_prod_df)} Affected Finished Products (Deduplicated Store × Product)</h2>
      <p style="font-size:12px;color:#555">
        Finished products impacted by raw-material stock-outs, showing the exact missing raw material(s) and 3W sales.
      </p>
      <div style="overflow-x:auto;">
        {render_html_table(mapped_prod_df)}
      </div>
      <br/>

      <h2>10. Source × Category Potential Revenue Loss (Avg 3W)</h2>
      <div style="overflow-x:auto;">
        {render_html_table(cat_source_matrix, all_money_except=["Category"], hide_zero=True)}
      </div>
      <br/>

      <h2>11. Category × Store Potential Revenue Loss (Avg 3W)</h2>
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
    msg["Subject"] = f"📉 Availability & Stock-Out Revenue Loss - {get_business_day(now).strftime('%d %b %Y')}"
    msg.attach(MIMEText(body, "html", "utf-8"))

    recipients = [x.strip() for x in (to_email + "," + cc_email).split(",") if x.strip()]
    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
        server.starttls()
        server.login(user, password)
        server.sendmail(user, recipients, msg.as_string())
    log.info("Availability & Stock-Out Revenue Loss email sent to %s", ", ".join(recipients))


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

    # Part B: Fetch Rista BOM, Live Raw-Material Stock-Outs (from Activity Ledger) & 3-Week Mapped Product Sales
    bom_df = fetch_bom_mapping()
    coco_branches = get_coco_branches(store_type, sheet_branch_codes)
    stockout_df = fetch_stockout_raw_materials(coco_branches, bom_df, now)
    sales_agg = fetch_last_3_weeks_sales(coco_branches, maps, now)

    rm_product_df, prod_dedup_df, has_city = build_stockout_loss_datasets(
        stockout_df, bom_df, sales_agg, maps
    )

    if prod_dedup_df.empty:
        log.warning("No stocked-out moving raw materials mapped to products found today.")
        brand_table = pd.DataFrame([{
            "Brand": "TOTAL", "Impacted Stores": 0, "Stock-Out RMs": 0, "Mapped Products": 0,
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
        brand_table=brand_table,
        city_table=city_table,
        am_table=am_table,
        rm_summary_df=rm_summary_df,
        store_rm_detail_df=store_rm_detail_df,
        mapped_prod_df=mapped_prod_df,
        cat_source_matrix=cat_source_matrix,
        cat_matrix=cat_matrix,
        prod_dedup_df=prod_dedup_df,
        total_coco_stores=len(coco_branches),
        has_city=has_city,
        now=now
    )


if __name__ == "__main__":
    run_revenue_loss_report()
