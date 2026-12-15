import json
import os
import re
import time
from datetime import datetime, timezone, timedelta

import gspread
import jwt
import requests
from google.oauth2.service_account import Credentials

IST = timezone(timedelta(hours=5, minutes=30))
FOLDER_ID = "1LeqddrMwWAvahbYlu_heXAiO7urTgMKd"
HELP_SHEET_ID = "1CVUS-BSBfDIoQI4Yk2GB4_Zp1CIJRF-9YRfpvCih-FM"
HELP_TAB_NAME = "Help Sheet"
BASE_URL = "https://api.ristaapps.com/v1"

RISTA_API_KEY = os.environ["API_KEY"]
RISTA_SECRET_KEY = os.environ["SECRET_KEY"]


def build_gspread_client() -> gspread.Client:
    scopes = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ]
    raw_creds = os.getenv("GOOGLE_CREDENTIALS", "").strip()
    if raw_creds.startswith("{"):
        info = json.loads(raw_creds)
        creds = Credentials.from_service_account_info(info, scopes=scopes)
    else:
        cred_path = raw_creds or "service_account.json"
        creds = Credentials.from_service_account_file(cred_path, scopes=scopes)
    return gspread.authorize(creds)


def normalize_phone_10(raw: str) -> str:
    digits = re.sub(r"\D+", "", str(raw or ""))
    if len(digits) > 10 and digits.startswith("91"):
        digits = digits[-10:]
    elif len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) == 10 else ""


def normalize_mmdd(raw: str) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    m1 = re.match(r"^(\d{4})-(\d{2})-(\d{2})", s)
    if m1:
        return f"{m1[2]}-{m1[3]}"
    m2 = re.match(r"^(\d{1,2})[-/](\d{1,2})[-/](\d{4})$", s)
    if m2:
        return f"{m2[2].zfill(2)}-{m2[1].zfill(2)}"
    m3 = re.match(r"^(\d{1,2})[-/](\d{1,2})$", s)
    if m3:
        return f"{m3[1].zfill(2)}-{m3[2].zfill(2)}"
    return ""


def get_rista_headers() -> dict:
    token = jwt.encode(
        {"iss": RISTA_API_KEY, "iat": int(time.time())},
        RISTA_SECRET_KEY,
        algorithm="HS256",
    )
    return {
        "x-api-key": RISTA_API_KEY,
        "x-api-token": token,
        "Content-Type": "application/json",
    }


def load_active_stores(gc: gspread.Client) -> dict[str, dict]:
    """
    Reads Help Sheet (columns G:M -> Store Name, Ownership, Region, AM Mail, TM Mail, AM Name, branchCode)
    and returns {branchCode: metadata} for valid stores only.
    """
    sh = gc.open_by_key(HELP_SHEET_ID)
    ws = sh.worksheet(HELP_TAB_NAME)
    rows = ws.get_all_values()
    if not rows:
        return {}

    headers = [h.strip() for h in rows[0]]
    col_idx = {name: i for i, name in enumerate(headers) if name}

    required = ["Store Name", "branchCode"]
    for req in required:
        if req not in col_idx:
            raise ValueError(f"Column '{req}' not found in '{HELP_TAB_NAME}'. Found: {headers}")

    stores: dict[str, dict] = {}
    for row in rows[1:]:
        def cell(col_name: str) -> str:
            idx = col_idx.get(col_name, -1)
            return row[idx].strip() if 0 <= idx < len(row) else ""

        store_name = cell("Store Name")
        branch_code = cell("branchCode")
        ownership = cell("Ownership").lower()

        # Skip empty rows or corrupted Excel date-serial branch codes like '46094'
        if not store_name or not branch_code or branch_code.isdigit():
            continue

        # Optional: uncomment next 2 lines if you want COCO stores only
        # if ownership and ownership != "coco":
        #     continue

        stores[branch_code] = {
            "branchCode": branch_code,
            "storeName": store_name,
            "ownership": cell("Ownership"),
            "region": cell("Region"),
            "amName": cell("AM Name"),
        }

    return stores


def fetch_paginated(endpoint: str, base_params: dict) -> list[dict]:
    all_rows = []
    page = 1
    page_size = 50
    while True:
        params = {**base_params, "page": page, "pageSize": page_size}
        resp = requests.get(
            f"{BASE_URL}/{endpoint}",
            headers=get_rista_headers(),
            params=params,
            timeout=30,
        )
        if resp.status_code != 200:
            print(f"⚠️ {endpoint} ({base_params.get('branch')}) HTTP {resp.status_code}: {resp.text[:200]}")
            break
        data = resp.json().get("data") or []
        all_rows.extend(data)
        if len(data) < page_size:
            break
        page += 1
    return all_rows


def get_or_create_monthly_spreadsheet(gc: gspread.Client, now_ist: datetime) -> gspread.Spreadsheet:
    title = f"Loyalty_{now_ist.strftime('%b-%y')}"  # e.g. Loyalty_Dec-26, Loyalty_Jan-27
    try:
        sh = gc.open(title, folder_id=FOLDER_ID)
    except gspread.SpreadsheetNotFound:
        sh = gc.create(title, folder_id=FOLDER_ID)
        carry_forward_previous_master(gc, now_ist, sh)

    ensure_tabs(sh)
    return sh


def ensure_tabs(sh: gspread.Spreadsheet) -> None:
    schema = {
        "Scanner_Data": [
            "Submitted_At", "Branch_Code", "Customer_Name", "Phone_10",
            "Raw_Contact", "Email_ID", "Birthday_Raw", "Birthday_MMDD", "Match_Status"
        ],
        "Rista_Orders": [
            "Fetched_At", "Invoice_Number", "Invoice_Date", "Invoice_Day",
            "Branch_Code", "Store_Name", "Region", "AM_Name", "Channel",
            "Fulfillment_Status", "Rista_Customer_ID", "Customer_Name",
            "Phone_10", "Phone_Prefix", "Customer_Created_Date", "Bill_Amount"
        ],
        "Loyalty_Master": [
            "Phone_10", "Customer_Name", "Email_ID", "Birthday_MMDD",
            "QR_Submitted_At", "Enrolled_Date", "Enrolled_Invoice", "Status",
            "Visit_Count", "Processed_Invoices", "Last_Invoice_Date",
            "Last_Bday_Offer_Year", "Active_Offer_Flag"
        ],
    }

    existing = {ws.title: ws for ws in sh.worksheets()}
    for tab, headers in schema.items():
        if tab not in existing:
            ws = sh.add_worksheet(title=tab, rows=5000, cols=len(headers))
            ws.append_row(headers, value_input_option="USER_ENTERED")
        else:
            ws = existing[tab]
            if not ws.row_values(1):
                ws.append_row(headers, value_input_option="USER_ENTERED")

    if "Sheet1" in existing and len(sh.worksheets()) > 1 and len(existing["Sheet1"].get_all_values()) == 0:
        sh.del_worksheet(existing["Sheet1"])


def carry_forward_previous_master(gc: gspread.Client, now_ist: datetime, new_sh: gspread.Spreadsheet) -> None:
    first_of_month = now_ist.replace(day=1)
    prev_month = first_of_month - timedelta(days=1)
    prev_title = f"Loyalty_{prev_month.strftime('%b-%y')}"
    try:
        prev_sh = gc.open(prev_title, folder_id=FOLDER_ID)
        prev_ws = prev_sh.worksheet("Loyalty_Master")
        rows = prev_ws.get_all_values()
        if len(rows) >= 2:
            ensure_tabs(new_sh)
            new_ws = new_sh.worksheet("Loyalty_Master")
            new_ws.append_rows(rows[1:], value_input_option="USER_ENTERED")
    except Exception:
        pass


def reconcile_loyalty(sh: gspread.Spreadsheet) -> None:
    scanner_ws = sh.worksheet("Scanner_Data")
    orders_ws = sh.worksheet("Rista_Orders")
    master_ws = sh.worksheet("Loyalty_Master")

    scanner_rows = scanner_ws.get_all_values()[1:]
    if not scanner_rows:
        return

    order_rows = orders_ws.get_all_values()[1:]
    master_rows = master_ws.get_all_values()[1:]

    master_map: dict[str, dict] = {}
    for r in master_rows:
        if len(r) < 13:
            r += [""] * (13 - len(r))
        p = normalize_phone_10(r[0])
        if not p:
            continue
        master_map[p] = {
            "phone_10": p,
            "name": r[1],
            "email": r[2],
            "bday_mmdd": normalize_mmdd(r[3]),
            "qr_submitted_at": r[4],
            "enrolled_date": r[5],
            "enrolled_invoice": r[6],
            "status": r[7] or "PENDING_BILL_MATCH",
            "visit_count": int(float(r[8])) if str(r[8]).strip() else 0,
            "processed_invoices": {x.strip() for x in str(r[9]).split(",") if x.strip()},
            "last_invoice_date": r[10],
            "last_bday_offer_year": int(float(r[11])) if str(r[11]).strip() else None,
            "active_offer_flag": r[12],
        }

    for r in scanner_rows:
        if len(r) < 9:
            r += [""] * (9 - len(r))
        p = normalize_phone_10(r[3])
        if not p:
            continue
        if p not in master_map:
            master_map[p] = {
                "phone_10": p,
                "name": r[2],
                "email": r[5],
                "bday_mmdd": normalize_mmdd(r[7] or r[6]),
                "qr_submitted_at": r[0],
                "enrolled_date": "",
                "enrolled_invoice": "",
                "status": "PENDING_BILL_MATCH",
                "visit_count": 0,
                "processed_invoices": set(),
                "last_invoice_date": "",
                "last_bday_offer_year": None,
                "active_offer_flag": "WAITING_FOR_FIRST_BILL",
            }
        else:
            if r[2]:
                master_map[p]["name"] = r[2]
            if r[5]:
                master_map[p]["email"] = r[5]
            if r[7]:
                master_map[p]["bday_mmdd"] = normalize_mmdd(r[7])

    # Sort orders by Invoice_Date ascending so first bill enrolls and next bill triggers offer
    sorted_orders = sorted(order_rows, key=lambda x: x[2] if len(x) > 2 else "")
    for o in sorted_orders:
        if len(o) < 16:
            continue
        inv_no = o[1].strip()
        inv_day = o[3].strip()[:10]
        fulfillment = o[9].strip().upper()
        p = normalize_phone_10(o[12])

        if not inv_no or not p or p not in master_map:
            continue
        if fulfillment in {"CANCELLED", "CANCELED", "VOID", "REJECTED"}:
            continue

        rec = master_map[p]
        if inv_no in rec["processed_invoices"]:
            continue

        rec["processed_invoices"].add(inv_no)
        rec["visit_count"] += 1
        rec["last_invoice_date"] = inv_day

        if rec["status"] != "ACTIVE_MEMBER":
            rec["status"] = "ACTIVE_MEMBER"
            rec["enrolled_date"] = inv_day
            rec["enrolled_invoice"] = inv_no
            rec["active_offer_flag"] = "ELIGIBLE_NEXT_VISIT"
        else:
            rec["active_offer_flag"] = "NEXT_VISIT_OFFER_ACTIVE"

        if rec["bday_mmdd"] and len(inv_day) == 10 and inv_day[5:10] == rec["bday_mmdd"]:
            yr = int(inv_day[:4])
            if rec["last_bday_offer_year"] != yr:
                rec["last_bday_offer_year"] = yr
                rec["active_offer_flag"] = (
                    "NEXT_VISIT + BIRTHDAY_OFFER"
                    if rec["visit_count"] >= 2
                    else "BIRTHDAY_OFFER_ACTIVE"
                )

    # Batch-update Match_Status in Scanner_Data (Column I)
    status_col = []
    for r in scanner_rows:
        p = normalize_phone_10(r[3] if len(r) > 3 else "")
        rec = master_map.get(p)
        if rec and rec["status"] == "ACTIVE_MEMBER":
            status_col.append([f"MATCHED ({rec['enrolled_invoice']})"])
        else:
            status_col.append(["PENDING_MATCH"])

    scanner_ws.update(f"I2:I{len(status_col) + 1}", status_col, value_input_option="USER_ENTERED")

    # Rewrite Loyalty_Master in one batch call
    out_rows = [
        [
            rec["phone_10"],
            rec["name"],
            rec["email"],
            rec["bday_mmdd"],
            rec["qr_submitted_at"],
            rec["enrolled_date"],
            rec["enrolled_invoice"],
            rec["status"],
            rec["visit_count"],
            ",".join(sorted(rec["processed_invoices"])),
            rec["last_invoice_date"],
            rec["last_bday_offer_year"] or "",
            rec["active_offer_flag"],
        ]
        for rec in master_map.values()
    ]

    master_ws.batch_clear(["A2:M5000"])
    if out_rows:
        master_ws.update(f"A2:M{len(out_rows) + 1}", out_rows, value_input_option="USER_ENTERED")


def sync_now() -> None:
    now_ist = datetime.now(IST)
    day_str = now_ist.strftime("%Y-%m-%d")
    fetched_at = now_ist.strftime("%Y-%m-%d %H:%M:%S")

    gc = build_gspread_client()
    stores = load_active_stores(gc)
    print(f"Loaded {len(stores)} active stores from '{HELP_TAB_NAME}'.")

    sh = get_or_create_monthly_spreadsheet(gc, now_ist)
    orders_ws = sh.worksheet("Rista_Orders")
    existing_invoices = set(orders_ws.col_values(2)[1:])

    rows_to_append = []
    for branch_code, meta in stores.items():
        customers = fetch_paginated(
            "customer/page",
            {"branch": branch_code, "businessDay": day_str, "day": day_str},
        )
        cust_by_phone = {}
        for c in customers:
            p10 = normalize_phone_10(c.get("phoneNumber"))
            if p10:
                cust_by_phone[p10] = c

        sales = fetch_paginated(
            "sales/page",
            {"branch": branch_code, "day": day_str, "sort": "desc"},
        )
        for s in sales:
            inv_no = str(s.get("invoiceNumber") or "").strip()
            if not inv_no or inv_no in existing_invoices:
                continue

            cust = s.get("customer") or {}
            p10 = normalize_phone_10(cust.get("phoneNumber"))
            # Skip walk-in dummy numbers like 1212121212
            if not p10 or p10 == "1212121212" or len(set(p10)) == 1:
                continue

            c_meta = cust_by_phone.get(p10, {})
            cust_name = (
                cust.get("name")
                if cust.get("name") not in (None, "", "IN STORE")
                else c_meta.get("firstName", "")
            )

            rows_to_append.append([
                fetched_at,
                inv_no,
                s.get("invoiceDate", ""),
                s.get("invoiceDay", day_str),
                branch_code,
                meta["storeName"],
                meta["region"],
                meta["amName"],
                s.get("channel", ""),
                s.get("fulfillmentStatus", ""),
                cust.get("id") or c_meta.get("id", ""),
                cust_name,
                p10,
                c_meta.get("phonePrefix", "+91"),
                c_meta.get("createdDate", ""),
                float(s.get("billAmount") or s.get("totalAmount") or s.get("grandTotal") or 0),
            ])
            existing_invoices.add(inv_no)

    if rows_to_append:
        orders_ws.append_rows(rows_to_append, value_input_option="USER_ENTERED")
        print(f"[{fetched_at}] Added {len(rows_to_append)} new customer orders to {sh.title}")
    else:
        print(f"[{fetched_at}] No new customer orders found.")

    reconcile_loyalty(sh)


if __name__ == "__main__":
    sync_now()
