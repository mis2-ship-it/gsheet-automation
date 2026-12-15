import os
import re
import time
from datetime import datetime, timezone, timedelta
import jwt
import requests
import gspread
from google.oauth2.service_account import Credentials

IST = timezone(timedelta(hours=5, minutes=30))
FOLDER_ID = "1LeqddrMwWAvahbYlu_heXAiO7urTgMKd"
BASE_URL = "https://api.ristaapps.com/v1"

RISTA_API_KEY = os.environ["API_KEY"]
RISTA_SECRET_KEY = os.environ["SECRET_KEY"]
BRANCH_CODES = [b.strip() for b in os.getenv("BRANCH_CODES", "610550_FB,FZBBLR023").split(",") if b.strip()]
SERVICE_ACCOUNT_FILE = os.getenv("GOOGLE_CREDENTIALS", "service_account.json")


def normalize_phone_10(raw: str) -> str:
    digits = re.sub(r"\D+", "", str(raw or ""))
    if len(digits) > 10 and digits.startswith("91"):
        digits = digits[-10:]
    elif len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) == 10 else ""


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


def fetch_paginated(endpoint: str, base_params: dict) -> list[dict]:
    all_rows = []
    page = 1
    page_size = 50
    while True:
        params = {**base_params, "page": page, "pageSize": page_size}
        resp = requests.get(f"{BASE_URL}/{endpoint}", headers=get_rista_headers(), params=params, timeout=30)
        resp.raise_for_status()
        data = resp.json().get("data") or []
        all_rows.extend(data)
        if len(data) < page_size:
            break
        page += 1
    return all_rows


def get_monthly_spreadsheet(gc: gspread.Client, now_ist: datetime) -> gspread.Spreadsheet:
    title = f"Loyalty_{now_ist.strftime('%b-%y')}"  # e.g. Loyalty_Dec-26, Loyalty_Jan-27
    try:
        return gc.open(title, folder_id=FOLDER_ID)
    except gspread.SpreadsheetNotFound:
        sh = gc.create(title, folder_id=FOLDER_ID)
        return sh


def sync_now():
    now_ist = datetime.now(IST)
    day_str = now_ist.strftime("%Y-%m-%d")
    fetched_at = now_ist.strftime("%Y-%m-%d %H:%M:%S")

    scopes = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ]
    creds = Credentials.from_service_account_file(SERVICE_ACCOUNT_FILE, scopes=scopes)
    gc = gspread.authorize(creds)

    sh = get_monthly_spreadsheet(gc, now_ist)
    existing_tabs = {ws.title: ws for ws in sh.worksheets()}

    if "Rista_Orders" not in existing_tabs:
        orders_ws = sh.add_worksheet(title="Rista_Orders", rows=2000, cols=14)
        orders_ws.append_row([
            "Fetched_At", "Invoice_Number", "Invoice_Date", "Invoice_Day",
            "Branch_Code", "Branch_Name", "Channel", "Fulfillment_Status",
            "Rista_Customer_ID", "Customer_Name", "Phone_10", "Phone_Prefix",
            "Customer_Created_Date", "Bill_Amount"
        ])
    else:
        orders_ws = existing_tabs["Rista_Orders"]

    existing_invoices = set(orders_ws.col_values(2)[1:])
    rows_to_append = []

    for branch in BRANCH_CODES:
        customers = fetch_paginated(
            "customer/page",
            {"branch": branch, "businessDay": day_str, "day": day_str},
        )
        cust_by_phone = {}
        for c in customers:
            p10 = normalize_phone_10(c.get("phoneNumber"))
            if p10:
                cust_by_phone[p10] = c

        sales = fetch_paginated(
            "sales/page",
            {"branch": branch, "day": day_str, "sort": "desc"},
        )
        for s in sales:
            inv_no = str(s.get("invoiceNumber") or "").strip()
            if not inv_no or inv_no in existing_invoices:
                continue

            cust = s.get("customer") or {}
            p10 = normalize_phone_10(cust.get("phoneNumber"))
            # Ignore walk-in dummy numbers like 1212121212
            if not p10 or p10 == "1212121212" or len(set(p10)) == 1:
                continue

            c_meta = cust_by_phone.get(p10, {})
            cust_name = cust.get("name") if cust.get("name") not in (None, "", "IN STORE") else c_meta.get("firstName", "")

            rows_to_append.append([
                fetched_at,
                inv_no,
                s.get("invoiceDate", ""),
                s.get("invoiceDay", day_str),
                s.get("branchCode", branch),
                s.get("branchName", ""),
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


if __name__ == "__main__":
    sync_now()
