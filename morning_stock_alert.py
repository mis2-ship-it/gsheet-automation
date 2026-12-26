"""
Daily 9:00 AM IST Store Raw-Material Low Stock & Product Stock-Out Email
------------------------------------------------------------------------
1. Reads active COCO store master (Store Name, Ownership, Region, AM, City,
   branchCode) from Sales Dashboard > Help Sheet (G:N).
2. Fetches BOM / recipe mappings from Rista GET /v1/inventory/items
   (Raw Material SKU -> Finished Product SKUs + Recipe Qty).
3. Checks live stock levels across all active COCO stores via Rista
   POST /v1/inventory/item/stock (with unique x-message-id & JWT jti):
     - OUT OF STOCK : Current Stock <= 0
     - LESS STOCK   : 0 < Current Stock <= Rista Min/Reorder Level OR
                      Days of Stock Cover <= LOW_STOCK_DAYS (default 2.0 days)
4. Identifies Stock-Out Products at each store:
     - Active finished products whose mapped BOM raw material has Current Stock <= 0
     - Cross-checked against live Rista POS sold-out items (GET /v1/items/soldout)
5. Sends an executive HTML email report ONLY to ops.all@frozenbottle.in.

Required GitHub Actions secrets:
  API_KEY, SECRET_KEY, GOOGLE_CREDENTIALS,
  EMAIL_USER, EMAIL_PASS
"""

import os
import re
import html
import json
import time
import uuid
import smtplib
import logging
import threading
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
STOCK_BATCH_SIZE = 100
LOW_STOCK_DAYS = 2.0  # Flag raw materials with <= 2.0 days of projected consumption as LESS STOCK


def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)


def norm_text(value):
    return " ".join(str(value or "").strip().casefold().split())


def norm_alnum(value):
    return re.sub(r"[^a-z0-9]+", "", str(value or "").casefold())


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


def fetch_bom_mapping():
    """
    Fetches Rista inventory items and flattens bomVariants -> materials into a
    Raw Material SKU -> Finished Product mapping table with recipe quantities
    and any configured minimum/reorder stock thresholds.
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
        if not sku:
            continue
        min_stock = 0.0
        for field in ("minStock", "minimumStock", "reorderLevel", "reorderPoint", "parLevel", "minQuantity"):
            if it.get(field) is not None:
                val = parse_float(it.get(field), 0.0)
                if val > 0:
                    min_stock = val
                    break
        item_catalog[sku] = {
            "name": str(it.get("name") or it.get("shortName") or it.get("longName") or sku).strip(),
            "category": str(it.get("categoryName") or "Uncategorized").strip() or "Uncategorized",
            "unit": str(it.get("measuringUnit") or it.get("uom") or "").strip(),
            "status": str(it.get("status") or "").strip().lower(),
            "minStock": min_stock,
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
                recipe_qty = (rm_qty / bom_yield) if bom_yield else rm_qty

                bom_rows.append({
                    "RM SKU": rm_sku,
                    "RM Name": rm_name,
                    "RM Category": rm_cat,
                    "RM Unit": rm_unit,
                    "RM Min Stock": cat_info.get("minStock", 0.0),
                    "Recipe Qty": recipe_qty,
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


def extract_stock_entries(payload, requested_skus):
    """
    Normalizes all Rista /v1/inventory/item/stock response shapes into a list of
    (sku, current_qty, min_stock) tuples.
    """
    requested_set = set(requested_skus)
    qty_fields = (
        "quantity", "stock", "stockQuantity", "stockQty", "stockInHand",
        "inStock", "onHand", "currentStock", "closingStock", "closingBalance",
        "availableStock", "availableQuantity", "balance", "qty"
    )
    sku_fields = ("skuCode", "sku", "itemCode", "materialSkuCode", "code")
    min_fields = ("minStock", "minimumStock", "reorderLevel", "reorderPoint", "parLevel", "minQuantity")

    def parse_item_dict(entry, fallback_sku=""):
        sku = fallback_sku
        for sf in sku_fields:
            if entry.get(sf) is not None and str(entry.get(sf)).strip():
                sku = str(entry.get(sf)).strip()
                break
        if not sku:
            return None

        raw_qty = None
        for qf in qty_fields:
            if qf in entry and entry[qf] is not None and not isinstance(entry[qf], (dict, list)):
                raw_qty = entry[qf]
                break

        # Fallback: sum batch-level quantities if top-level quantity is nested in batches
        if raw_qty is None:
            for batch_key in ("batches", "batchDetails", "stockBatches"):
                if isinstance(entry.get(batch_key), list):
                    raw_qty = sum(
                        parse_float(b.get("quantity") or b.get("stock") or b.get("qty"), 0.0)
                        for b in entry[batch_key] if isinstance(b, dict)
                    )
                    break

        if raw_qty is None:
            return None

        branch_min = 0.0
        for mf in min_fields:
            if entry.get(mf) is not None:
                val = parse_float(entry.get(mf), 0.0)
                if val > 0:
                    branch_min = val
                    break

        return sku, parse_float(raw_qty, 0.0), branch_min

    results = []

    # Unwrap common top-level envelopes
    container = payload
    if isinstance(payload, dict):
        for env_key in ("data", "items", "stocks", "stock", "inventory", "records"):
            if env_key in payload and payload[env_key] is not None:
                container = payload[env_key]
                break
        if isinstance(container, dict):
            for nested_key in ("items", "stocks", "stock", "records"):
                if nested_key in container and isinstance(container[nested_key], (list, dict)):
                    container = container[nested_key]
                    break

    if isinstance(container, list):
        for entry in container:
            if isinstance(entry, dict):
                parsed = parse_item_dict(entry)
                if parsed is not None:
                    results.append(parsed)
    elif isinstance(container, dict):
        # Handle map keyed directly by skuCode: {"101": 25.0} or {"101": {"quantity": 25.0}}
        for k, v in container.items():
            k_str = str(k).strip()
            if k_str in requested_set or isinstance(v, (int, float, dict)):
                if isinstance(v, dict):
                    parsed = parse_item_dict(v, fallback_sku=k_str)
                    if parsed is not None:
                        results.append(parsed)
                elif v is not None and not isinstance(v, list):
                    results.append((k_str, parse_float(v, 0.0), 0.0))

    return results


def fetch_stock_chunk_safe(branch_code, branch_name, chunk, bad_skus, state_lock, state_flags):
    """
    Fetches live stock for requested raw material SKUs at a branch.
    Only returns actual parsed stock entries (never fabricates 0.0 for unassigned SKUs).
    """
    with state_lock:
        filtered = [s for s in chunk if s not in bad_skus]
    if not filtered:
        return []

    try:
        payload = api_request_with_retry(
            "POST",
            "https://api.ristaapps.com/v1/inventory/item/stock",
            json_body={"branchCode": branch_code, "skuCodes": filtered},
            timeout=45
        )
    except requests.HTTPError as err:
        status = err.response.status_code if err.response is not None else 0
        if status != 400:
            raise

        err_body = (err.response.text or "")[:300] if err.response is not None else ""
        with state_lock:
            if not state_flags["logged_400"]:
                log.warning(
                    "HTTP 400 from /v1/inventory/item/stock (branch=%s, batch=%s): %s -- bisecting batch...",
                    branch_code, len(filtered), err_body
                )
                state_flags["logged_400"] = True

        if len(filtered) == 1:
            bad_sku = filtered[0]
            with state_lock:
                if bad_sku not in bad_skus:
                    bad_skus.add(bad_sku)
                    log.warning("Skipping rejected SKU %s (%s)", bad_sku, err_body)
            return []

        mid = len(filtered) // 2
        left = fetch_stock_chunk_safe(branch_code, branch_name, filtered[:mid], bad_skus, state_lock, state_flags)
        right = fetch_stock_chunk_safe(branch_code, branch_name, filtered[mid:], bad_skus, state_lock, state_flags)
        return left + right

    with state_lock:
        if not state_flags["logged_sample"]:
            log.info(
                "Sample /v1/inventory/item/stock response (branch=%s): %s",
                branch_code, json.dumps(payload, ensure_ascii=False)[:600]
            )
            state_flags["logged_sample"] = True

    parsed_entries = extract_stock_entries(payload, filtered)
    out_rows = []
    for sku, qty, branch_min in parsed_entries:
        out_rows.append({
            "branchCode": branch_code,
            "branchName": branch_name,
            "RM SKU": sku,
            "Current Stock": qty,
            "Branch Min Stock": branch_min,
            "In Store Catalog": True,
        })
    return out_rows


def fetch_all_branch_stock(coco_branches, bom_df):
    rm_skus = sorted(bom_df["RM SKU"].dropna().unique().tolist())
    log.info("Checking live stock for %s BOM raw materials across %s COCO stores...", len(rm_skus), len(coco_branches))

    bad_skus = set()
    state_lock = threading.Lock()
    state_flags = {"logged_400": False, "logged_sample": False}

    def worker(code, name):
        rows = []
        for i in range(0, len(rm_skus), STOCK_BATCH_SIZE):
            chunk = rm_skus[i:i + STOCK_BATCH_SIZE]
            if chunk:
                rows.extend(fetch_stock_chunk_safe(code, name, chunk, bad_skus, state_lock, state_flags))
        return rows

    all_rows = []
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = [pool.submit(worker, code, name) for code, name in coco_branches.items()]
        for future in as_completed(futures):
            all_rows.extend(future.result())

    if bad_skus:
        log.info("Skipped %s rejected SKUs during stock lookup: %s", len(bad_skus), sorted(bad_skus))

    if not all_rows:
        raise RuntimeError(
            "Rista /v1/inventory/item/stock returned 0 parseable stock rows across all COCO stores. "
            "Check the logged 'Sample /v1/inventory/item/stock response' line above."
        )

    stock_df = pd.DataFrame(all_rows).drop_duplicates(subset=["branchCode", "RM SKU"], keep="first")
    positive_cnt = int((stock_df["Current Stock"] > 0).sum())
    zero_cnt = int((stock_df["Current Stock"] <= 0).sum())
    log.info(
        "Parsed %s store-RM stock records across %s stores (In-Stock >0: %s | Zero/Neg <=0: %s)",
        len(stock_df), stock_df["branchName"].nunique(), positive_cnt, zero_cnt
    )
    return stock_df


def fetch_pos_soldout_items(coco_branches, day_str):
    """
    Fetches live POS sold-out items per branch via GET /v1/items/soldout
    to cross-check whether stock-out products are already marked Sold Out in Rista POS.
    """
    def worker(code, name):
        rows = []
        last_key = None
        seen_keys = set()
        while True:
            params = {"branch": code, "day": day_str}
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
                if sku or item_name:
                    rows.append({
                        "branchName": name,
                        "Product SKU": sku,
                        "Product Key": norm_text(item_name),
                        "Product Name": item_name,
                        "Category": str(it.get("categoryName") or "Uncategorized").strip() or "Uncategorized",
                    })

            next_key = payload.get("lastKey") if isinstance(payload, dict) else None
            if not next_key or next_key in seen_keys or not batch:
                break
            seen_keys.add(next_key)
            last_key = next_key
        return rows

    all_pos_so = []
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = [pool.submit(worker, code, name) for code, name in coco_branches.items()]
        for future in as_completed(futures):
            all_pos_so.extend(future.result())

    if not all_pos_so:
        return pd.DataFrame(columns=["branchName", "Product SKU", "Product Key", "Product Name", "Category"])
    return pd.DataFrame(all_pos_so).drop_duplicates(subset=["branchName", "Product SKU", "Product Key"])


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


def fetch_last_3_weeks_product_sales(coco_branches, maps, now):
    """
    Fetches Closed item sales for LW (-7d), L2W (-14d), and L3W (-21d) across COCO stores
    to compute each product's average daily sales and projected raw-material usage.
    """
    store_type, _, _, _, _, brand_map, _, _ = maps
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
    records = []

    for label, day_str in period_days.items():
        all_invoices = []
        with ThreadPoolExecutor(max_workers=12) as pool:
            futures = [pool.submit(fetch_branch_sales_page, code, day_str) for code in branch_codes]
            for future in as_completed(futures):
                all_invoices.extend(future.result())

        for inv in all_invoices:
            if str(inv.get("status") or "").strip().lower() != "closed":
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

            for item in inv.get("items") or []:
                net_amount = parse_float(item.get("netAmount"), 0.0)
                net_discount = parse_float(item.get("netDiscountAmount"), 0.0)
                net_sales = net_discount + net_amount
                qty = parse_float(item.get("quantity"), 1.0)
                sku_code = str(item.get("skuCode") or "").strip()
                short_name = str(item.get("shortName") or "").strip()
                long_name = str(item.get("longName") or "").strip()
                item_name = short_name or long_name or sku_code or "Unknown Item"
                records.append({
                    "branchName": branch_name,
                    "Brand": brand,
                    "Product SKU": sku_code,
                    "Product Name": item_name,
                    "Product Key": norm_text(item_name),
                    "Product Long Key": norm_text(long_name),
                    "Product Alnum": norm_alnum(item_name),
                    "Rista Category": str(item.get("categoryName") or "").strip() or "Uncategorized",
                    "Units": qty,
                    "Net Sales": net_sales,
                })

    if not records:
        return pd.DataFrame(columns=[
            "branchName", "Brand", "Product SKU", "Product Name", "Product Key",
            "Product Long Key", "Product Alnum", "Rista Category",
            "Avg Daily Units", "Avg Daily Sales", "3W Total Sales"
        ])

    df = pd.DataFrame(records)
    df["Canonical Key"] = df["Product SKU"].where(df["Product SKU"] != "", "NAME::" + df["Product Key"])

    agg = (
        df.groupby(["branchName", "Brand", "Canonical Key"], as_index=False)
        .agg({
            "Product SKU": "first",
            "Product Name": "first",
            "Product Key": "first",
            "Product Long Key": "first",
            "Product Alnum": "first",
            "Rista Category": "first",
            "Units": "sum",
            "Net Sales": "sum",
        })
    )
    agg["Avg Daily Units"] = (agg["Units"] / 3.0).clip(lower=0.0)
    agg["3W Total Sales"] = agg["Net Sales"]
    agg["Avg Daily Sales"] = (agg["Net Sales"] / 3.0).clip(lower=0.0)
    return agg


def analyze_morning_stock_alerts(stock_df, bom_df, prod_sales_df, pos_soldout_df, maps, coco_branches):
    """
    Classifies raw materials per COCO store into OUT OF STOCK vs LESS STOCK,
    and identifies finished products that are stock-out due to missing
    raw materials (and/or marked Sold Out on POS).
    """
    _, region_map, city_map, am_map, _, _, _, has_city = maps
    geo_col = "City" if has_city else "Region"
    geo_map = city_map if has_city else region_map

    # 1. Estimate daily RM consumption per store from 3-week product sales * Recipe Qty
    rm_usage_map = {}
    active_store_products = set()
    if not prod_sales_df.empty:
        sales_by_sku = {}
        sales_by_key = {}
        sales_by_alnum = {}
        for _, r in prod_sales_df.iterrows():
            b = r["branchName"]
            if r["Product SKU"]:
                sales_by_sku[(b, r["Product SKU"])] = sales_by_sku.get((b, r["Product SKU"]), 0.0) + r["Avg Daily Units"]
                active_store_products.add((b, r["Product SKU"]))
            if r["Product Key"]:
                sales_by_key[(b, r["Product Key"])] = sales_by_key.get((b, r["Product Key"]), 0.0) + r["Avg Daily Units"]
                active_store_products.add((b, r["Product Key"]))
            if r["Product Long Key"] and r["Product Long Key"] != r["Product Key"]:
                sales_by_key[(b, r["Product Long Key"])] = sales_by_key.get((b, r["Product Long Key"]), 0.0) + r["Avg Daily Units"]
            if r["Product Alnum"]:
                sales_by_alnum[(b, r["Product Alnum"])] = sales_by_alnum.get((b, r["Product Alnum"]), 0.0) + r["Avg Daily Units"]

        for store in coco_branches.values():
            for _, b_row in bom_df.iterrows():
                r_qty = float(b_row["Recipe Qty"] or 0.0)
                if r_qty <= 0:
                    continue
                units = (
                    sales_by_sku.get((store, b_row["Product SKU"]))
                    or sales_by_key.get((store, b_row["Product Key"]))
                    or sales_by_key.get((store, b_row["Product Long Key"]))
                    or sales_by_alnum.get((store, b_row["Product Alnum"]))
                    or 0.0
                )
                if units > 0:
                    key = (store, b_row["RM SKU"])
                    rm_usage_map[key] = rm_usage_map.get(key, 0.0) + (units * r_qty)

    # Also include actively consumed RMs omitted from stock_df (0 stock in store)
    existing_pairs = set(zip(stock_df["branchName"], stock_df["RM SKU"]))
    code_by_name = {name: code for code, name in coco_branches.items()}
    missing_active_rows = []
    for (store, rm_sku), daily_use in rm_usage_map.items():
        if daily_use > 0 and (store, rm_sku) not in existing_pairs:
            missing_active_rows.append({
                "branchCode": code_by_name.get(store, ""),
                "branchName": store,
                "RM SKU": rm_sku,
                "Current Stock": 0.0,
                "Branch Min Stock": 0.0,
                "In Store Catalog": False,
            })
    if missing_active_rows:
        stock_df = pd.concat([stock_df, pd.DataFrame(missing_active_rows)], ignore_index=True)

    # 2. Enrich stock_df with RM metadata and classify OUT OF STOCK vs LESS STOCK
    rm_meta = (
        bom_df.groupby("RM SKU", as_index=False)
        .agg({
            "RM Name": "first",
            "RM Category": "first",
            "RM Unit": "first",
            "RM Min Stock": "max",
            "Product Name": lambda s: ", ".join(sorted(set(x for x in s if x))[:4])
            + (f" (+{len(set(x for x in s if x)) - 4} more)" if len(set(x for x in s if x)) > 4 else ""),
        })
        .rename(columns={"Product Name": "Sample Mapped Products"})
    )

    rm_eval = stock_df.merge(rm_meta, on="RM SKU", how="inner")
    alert_rows = []
    for _, r in rm_eval.iterrows():
        store = r["branchName"]
        rm_sku = r["RM SKU"]
        cur_stock = float(r["Current Stock"])
        min_stock = max(float(r["Branch Min Stock"]), float(r["RM Min Stock"]))
        daily_use = rm_usage_map.get((store, rm_sku), 0.0)
        days_cover = (cur_stock / daily_use) if (cur_stock > 0 and daily_use > 0) else (0.0 if cur_stock <= 0 else None)

        status = None
        if cur_stock <= 0:
            status = "OUT OF STOCK"
        elif min_stock > 0 and cur_stock <= min_stock:
            status = "LESS STOCK"
        elif days_cover is not None and days_cover <= LOW_STOCK_DAYS:
            status = "LESS STOCK"

        if status:
            alert_rows.append({
                "Store Name": store,
                geo_col: geo_map.get(store, "Unmapped"),
                "AM": am_map.get(store, "Unmapped"),
                "RM SKU": rm_sku,
                "Raw Material": r["RM Name"],
                "Unit": r["RM Unit"],
                "Current Stock": cur_stock,
                "Alert Status": status,
                "Est. Daily Usage": round(daily_use, 2) if daily_use > 0 else None,
                "Days Cover": round(days_cover, 1) if days_cover is not None else None,
                "Impacted Products": r["Sample Mapped Products"],
            })

    rm_alerts_df = pd.DataFrame(alert_rows)
    if not rm_alerts_df.empty:
        rm_alerts_df["SortPriority"] = rm_alerts_df["Alert Status"].map({"OUT OF STOCK": 0, "LESS STOCK": 1}).fillna(2)
        rm_alerts_df = (
            rm_alerts_df.sort_values(
                by=["SortPriority", "Days Cover", "Store Name", "Raw Material"],
                ascending=[True, True, True, True],
                na_position="last"
            )
            .drop(columns=["SortPriority"])
            .reset_index(drop=True)
        )

    # 3. Build Stock-Out Products per store (active store products mapped to OUT OF STOCK RMs + POS sold-out)
    pos_so_skus = set()
    pos_so_keys = set()
    if not pos_soldout_df.empty:
        for _, p in pos_soldout_df.iterrows():
            if p["Product SKU"]:
                pos_so_skus.add((p["branchName"], p["Product SKU"]))
            if p["Product Key"]:
                pos_so_keys.add((p["branchName"], p["Product Key"]))

    oos_rm_df = rm_alerts_df[rm_alerts_df["Alert Status"] == "OUT OF STOCK"] if not rm_alerts_df.empty else pd.DataFrame()

    sales_lookup_sku = {}
    sales_lookup_key = {}
    if not prod_sales_df.empty:
        for _, s in prod_sales_df.iterrows():
            b = s["branchName"]
            if s["Product SKU"]:
                sales_lookup_sku.setdefault((b, s["Product SKU"]), []).append(s)
            if s["Product Key"]:
                sales_lookup_key.setdefault((b, s["Product Key"]), []).append(s)

    prod_rows = []
    seen_store_prods = set()

    if not oos_rm_df.empty:
        store_oos_bom = oos_rm_df[["Store Name", geo_col, "AM", "RM SKU", "Raw Material"]].merge(
            bom_df, on="RM SKU", how="inner"
        )
        grouped_prods = store_oos_bom.groupby(
            ["Store Name", geo_col, "AM", "Product Name", "Product Key"],
            dropna=False,
            as_index=False
        ).agg({
            "Product SKU": "first",
            "Product Category": "first",
            "Product Brand": "first",
            "Raw Material": lambda s: ", ".join(sorted(set(x for x in s if x))),
        })

        for _, pr in grouped_prods.iterrows():
            store = pr["Store Name"]
            p_sku = pr["Product SKU"]
            p_key = pr["Product Key"]

            is_pos_so = ((store, p_sku) in pos_so_skus) or ((store, p_key) in pos_so_keys)
            is_sold_at_store = ((store, p_sku) in active_store_products) or ((store, p_key) in active_store_products)

            # Skip products that this store neither sells nor lists as Sold Out on POS
            if active_store_products and not is_sold_at_store and not is_pos_so:
                continue

            seen_store_prods.add((store, p_key))
            matches = sales_lookup_sku.get((store, p_sku)) or sales_lookup_key.get((store, p_key)) or []
            if matches:
                brand = matches[0]["Brand"]
                avg_daily_sales = sum(float(m["Avg Daily Sales"]) for m in matches)
                cat = pr["Product Category"] if pr["Product Category"] != "Uncategorized" else matches[0]["Rista Category"]
            else:
                brand = pr["Product Brand"] if pr["Product Brand"] in BRANDS else "Frozen Bottle"
                avg_daily_sales = 0.0
                cat = pr["Product Category"]

            pos_label = "Marked Sold Out on POS" if is_pos_so else "Live on POS (Action Needed)"

            prod_rows.append({
                "Store Name": store,
                geo_col: pr[geo_col],
                "AM": pr["AM"],
                "Brand": brand,
                "Category": cat,
                "Product SKU": p_sku,
                "Product Name": pr["Product Name"],
                "Stock-Out Reason": f"RM Out: {pr['Raw Material']}",
                "POS Status": pos_label,
                "Avg Daily Sales (3W)": avg_daily_sales,
            })

    # Include any product marked Sold Out directly in Rista POS even if RM stock > 0
    if not pos_soldout_df.empty:
        for _, p in pos_soldout_df.iterrows():
            store = p["branchName"]
            p_sku = p["Product SKU"]
            p_key = p["Product Key"]
            if (store, p_key) in seen_store_prods:
                continue
            seen_store_prods.add((store, p_key))
            matches = sales_lookup_sku.get((store, p_sku)) or sales_lookup_key.get((store, p_key)) or []
            brand = matches[0]["Brand"] if matches else "Frozen Bottle"
            avg_daily_sales = sum(float(m["Avg Daily Sales"]) for m in matches) if matches else 0.0
            prod_rows.append({
                "Store Name": store,
                geo_col: geo_map.get(store, "Unmapped"),
                "AM": am_map.get(store, "Unmapped"),
                "Brand": brand,
                "Category": p["Category"],
                "Product SKU": p_sku,
                "Product Name": p["Product Name"],
                "Stock-Out Reason": "Marked Sold Out on POS",
                "POS Status": "Marked Sold Out on POS",
                "Avg Daily Sales (3W)": avg_daily_sales,
            })

    stockout_products_df = pd.DataFrame(prod_rows)
    if not stockout_products_df.empty:
        stockout_products_df = stockout_products_df.sort_values(
            by=["Avg Daily Sales (3W)", "Store Name", "Product Name"],
            ascending=[False, True, True]
        ).reset_index(drop=True)

    # 4. Store-Wise Executive Summary Table
    all_coco_stores = sorted(coco_branches.values())
    store_summary_rows = []
    for store in all_coco_stores:
        s_rm = rm_alerts_df[rm_alerts_df["Store Name"] == store] if not rm_alerts_df.empty else pd.DataFrame()
        oos_cnt = int((s_rm["Alert Status"] == "OUT OF STOCK").sum()) if not s_rm.empty else 0
        low_cnt = int((s_rm["Alert Status"] == "LESS STOCK").sum()) if not s_rm.empty else 0

        s_prod = stockout_products_df[stockout_products_df["Store Name"] == store] if not stockout_products_df.empty else pd.DataFrame()
        so_prod_cnt = len(s_prod)
        at_risk_sales = float(s_prod["Avg Daily Sales (3W)"].sum()) if not s_prod.empty else 0.0

        if oos_cnt > 0 or low_cnt > 0 or so_prod_cnt > 0:
            store_summary_rows.append({
                "Store Name": store,
                geo_col: geo_map.get(store, "Unmapped"),
                "AM": am_map.get(store, "Unmapped"),
                "Out-of-Stock RMs": oos_cnt,
                "Less-Stock RMs": low_cnt,
                "Stock-Out Products": so_prod_cnt,
                "At-Risk Sales (Avg 3W)": at_risk_sales,
            })

    store_summary_df = pd.DataFrame(store_summary_rows)
    if not store_summary_df.empty:
        store_summary_df = store_summary_df.sort_values(
            by=["Out-of-Stock RMs", "Less-Stock RMs", "At-Risk Sales (Avg 3W)"],
            ascending=[False, False, False]
        ).reset_index(drop=True)
        tot_row = pd.DataFrame([{
            "Store Name": "TOTAL",
            geo_col: "",
            "AM": "",
            "Out-of-Stock RMs": int(store_summary_df["Out-of-Stock RMs"].sum()),
            "Less-Stock RMs": int(store_summary_df["Less-Stock RMs"].sum()),
            "Stock-Out Products": int(store_summary_df["Stock-Out Products"].sum()),
            "At-Risk Sales (Avg 3W)": float(store_summary_df["At-Risk Sales (Avg 3W)"].sum()),
        }])
        store_summary_df = pd.concat([store_summary_df, tot_row], ignore_index=True)

    # 5. Consolidated Raw Material Rollup (Purchase / Warehouse View)
    if not rm_alerts_df.empty:
        rm_rollup_df = (
            rm_alerts_df.groupby(["RM SKU", "Raw Material", "Unit"], as_index=False)
            .agg(
                **{
                    "Out-of-Stock Stores": ("Alert Status", lambda s: int((s == "OUT OF STOCK").sum())),
                    "Less-Stock Stores": ("Alert Status", lambda s: int((s == "LESS STOCK").sum())),
                    "Total Alert Stores": ("Store Name", "nunique"),
                    "Impacted Products": ("Impacted Products", "first"),
                }
            )
            .sort_values(
                by=["Out-of-Stock Stores", "Less-Stock Stores", "Raw Material"],
                ascending=[False, False, True]
            )
            .reset_index(drop=True)
        )
    else:
        rm_rollup_df = pd.DataFrame()

    return store_summary_df, rm_alerts_df, stockout_products_df, rm_rollup_df, has_city


def format_money(v):
    if pd.isna(v):
        return "-"
    return f"₹{float(v):,.0f}"


def format_num(v):
    if pd.isna(v):
        return "-"
    return f"{float(v):g}"


def render_html_table(df, int_cols=None, stock_cols=None, money_cols=None):
    if df.empty:
        return "<p>No alerts recorded.</p>"

    int_cols = set(int_cols or [])
    stock_cols = set(stock_cols or [])
    money_cols = set(money_cols or [])

    th_style = (
        "background:#1f4e78;color:#fff;padding:8px;border:1px solid #d9d9d9;"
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

            if col == "Alert Status":
                status_txt = str(raw_val or "").strip().upper()
                text_align = "center"
                if status_txt == "OUT OF STOCK":
                    cell_style += "background:#fde8e8;color:#9b1c1c;font-weight:bold;"
                elif status_txt == "LESS STOCK":
                    cell_style += "background:#fef3c7;color:#92400e;font-weight:bold;"
                disp = status_txt or "-"
            elif col == "POS Status":
                pos_txt = str(raw_val or "").strip()
                text_align = "center"
                if "Action Needed" in pos_txt:
                    cell_style += "background:#fef3c7;color:#92400e;font-weight:bold;"
                else:
                    cell_style += "background:#def7ec;color:#03543f;font-weight:bold;"
                disp = pos_txt or "-"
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
            elif col in {"Est. Daily Usage", "Days Cover"}:
                text_align = "right"
                disp = format_num(raw_val)
            else:
                disp = "-" if pd.isna(raw_val) or not str(raw_val).strip() else str(raw_val)
                if col in {"Impacted Products", "Stock-Out Reason"}:
                    cell_style = f"padding:7px;border:1px solid #e5e5e5;min-width:220px;max-width:360px;white-space:normal;{row_bg}"

            cells.append(f'<td style="{cell_style}text-align:{text_align};">{html.escape(disp)}</td>')
        body_rows.append(f"<tr>{''.join(cells)}</tr>")

    return (
        '<table style="border-collapse:collapse;font-family:Arial;font-size:12px;background:#fff;">'
        f"<thead><tr>{header_html}</tr></thead>"
        f"<tbody>{''.join(body_rows)}</tbody>"
        "</table>"
    )


def send_morning_email(
    store_summary_df,
    rm_alerts_df,
    stockout_products_df,
    rm_rollup_df,
    total_coco_stores,
    now
):
    user = os.environ["EMAIL_USER"]
    password = os.environ["EMAIL_PASS"]

    oos_rm_count = int((rm_alerts_df["Alert Status"] == "OUT OF STOCK").sum()) if not rm_alerts_df.empty else 0
    low_rm_count = int((rm_alerts_df["Alert Status"] == "LESS STOCK").sum()) if not rm_alerts_df.empty else 0
    alert_stores_count = (
        int(store_summary_df[store_summary_df["Store Name"] != "TOTAL"]["Store Name"].nunique())
        if not store_summary_df.empty else 0
    )
    so_prod_count = len(stockout_products_df)
    at_risk_sales = float(stockout_products_df["Avg Daily Sales (3W)"].sum()) if not stockout_products_df.empty else 0.0

    rm_detail_view = rm_alerts_df.head(80)
    prod_detail_view = stockout_products_df.head(80)

    body = f"""
    <div style="font-family:Arial;background:#f4f6f9;padding:20px;color:#222">
      <h1 style="color:#1f4e78">🌅 9:00 AM Store Raw Material Low Stock &amp; Stock-Out Products Alert</h1>
      <p>Business date: <b>{get_business_day(now).strftime('%d %b %Y')}</b>
      | Report generated at: <b>{now.strftime('%I:%M %p')} IST</b></p>

      <div style="background:#fff;padding:16px;border-radius:8px;margin-bottom:18px">
        <h2>Morning Stock Snapshot</h2>
        <p>
          <b>COCO Stores with Stock Alerts:</b> {alert_stores_count} / {total_coco_stores} &nbsp;|&nbsp;
          <b>Out-of-Stock Raw Materials:</b> <span style="color:#9b1c1c;">{oos_rm_count}</span> &nbsp;|&nbsp;
          <b>Less-Stock Raw Materials (&le; {LOW_STOCK_DAYS:g}d cover / min level):</b> <span style="color:#92400e;">{low_rm_count}</span><br/>
          <b>Stock-Out Finished Products:</b> {so_prod_count} &nbsp;|&nbsp;
          <b>Daily Sales at Risk (Avg 3W):</b> <b>{format_money(at_risk_sales)}</b>
        </p>
        <p style="font-size:11px;color:#666">
          <b>OUT OF STOCK:</b> Current Stock &le; 0 in Rista Inventory. &nbsp;|&nbsp;
          <b>LESS STOCK:</b> Current Stock &gt; 0 but at/below configured min stock or &le; {LOW_STOCK_DAYS:g} days cover based on 3-week recipe consumption.
        </p>
      </div>

      <h2>1. Store-Wise Stock Alert Summary ({alert_stores_count} Stores)</h2>
      <div style="overflow-x:auto;">
        {render_html_table(
            store_summary_df,
            int_cols=["Out-of-Stock RMs", "Less-Stock RMs", "Stock-Out Products"],
            money_cols=["At-Risk Sales (Avg 3W)"]
        )}
      </div>
      <br/>

      <h2>2. Store-Wise Out-of-Stock &amp; Less-Stock Raw Materials (Showing {len(rm_detail_view)} of {len(rm_alerts_df)})</h2>
      <div style="overflow-x:auto;">
        {render_html_table(rm_detail_view, stock_cols=["Current Stock"])}
      </div>
      <br/>

      <h2>3. Store-Wise Stock-Out Products (Showing {len(prod_detail_view)} of {len(stockout_products_df)})</h2>
      <div style="overflow-x:auto;">
        {render_html_table(prod_detail_view, money_cols=["Avg Daily Sales (3W)"])}
      </div>
      <br/>

      <h2>4. Consolidated Raw Material Alert Rollup (Purchase &amp; Warehouse View)</h2>
      <div style="overflow-x:auto;">
        {render_html_table(
            rm_rollup_df,
            int_cols=["Out-of-Stock Stores", "Less-Stock Stores", "Total Alert Stores"]
        )}
      </div>
    </div>
    """

    msg = MIMEMultipart("alternative")
    msg["From"] = user
    msg["To"] = RECIPIENT_EMAIL
    msg["Subject"] = f"🌅 Morning Store Stock Alert (Low Stock & Stock-Out Products) - {get_business_day(now).strftime('%d %b %Y')}"
    msg.attach(MIMEText(body, "html", "utf-8"))

    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
        server.starttls()
        server.login(user, password)
        server.sendmail(user, [RECIPIENT_EMAIL], msg.as_string())
    log.info("Morning Stock Alert email sent exclusively to %s", RECIPIENT_EMAIL)


def run_morning_stock_alert():
    now = ist_now()
    day_str = get_business_day(now).strftime("%Y-%m-%d")
    client = get_gspread_client()
    maps = read_master_maps(client)
    store_type = maps[0]
    sheet_branch_codes = maps[6]

    bom_df = fetch_bom_mapping()
    coco_branches = get_coco_branches(store_type, sheet_branch_codes)
    stock_df = fetch_all_branch_stock(coco_branches, bom_df)
    pos_soldout_df = fetch_pos_soldout_items(coco_branches, day_str)
    prod_sales_df = fetch_last_3_weeks_product_sales(coco_branches, maps, now)

    store_summary_df, rm_alerts_df, stockout_products_df, rm_rollup_df, _ = analyze_morning_stock_alerts(
        stock_df, bom_df, prod_sales_df, pos_soldout_df, maps, coco_branches
    )

    log.info(
        "Morning Alert Summary -> Alert Stores: %s | OOS RMs: %s | Less-Stock RMs: %s | Stock-Out Products: %s",
        len(store_summary_df) - 1 if not store_summary_df.empty else 0,
        int((rm_alerts_df["Alert Status"] == "OUT OF STOCK").sum()) if not rm_alerts_df.empty else 0,
        int((rm_alerts_df["Alert Status"] == "LESS STOCK").sum()) if not rm_alerts_df.empty else 0,
        len(stockout_products_df),
    )

    send_morning_email(
        store_summary_df=store_summary_df,
        rm_alerts_df=rm_alerts_df,
        stockout_products_df=stockout_products_df,
        rm_rollup_df=rm_rollup_df,
        total_coco_stores=len(coco_branches),
        now=now,
    )


if __name__ == "__main__":
    run_morning_stock_alert()
