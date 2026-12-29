import os
import json
import time
import html
import smtplib
import jwt
import requests
import pandas as pd
import gspread
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from google.oauth2.service_account import Credentials
import matplotlib.pyplot as plt
from io import BytesIO
from email.mime.image import MIMEImage
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText


print("🚀 Live Script Started")

# ---------------- AUTH ---------------- #

API_KEY = os.environ["API_KEY"]
SECRET_KEY = os.environ["SECRET_KEY"]

def get_token():
    payload = {"iss": API_KEY, "iat": int(time.time())}
    return jwt.encode(payload, SECRET_KEY, algorithm="HS256")

def headers():
    return {
        "x-api-key": API_KEY,
        "x-api-token": get_token(),
        "content-type": "application/json"
    }

# ---------------- GOOGLE ---------------- #

creds = Credentials.from_service_account_info(
    json.loads(os.environ["GOOGLE_CREDENTIALS"]),
    scopes=[
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive"
    ]
)

client = gspread.authorize(creds)
sheet_url = "https://docs.google.com/spreadsheets/d/1CVUS-BSBfDIoQI4Yk2GB4_Zp1CIJRF-9YRfpvCih-FM/edit"

retry = 5
for i in range(retry):
    try:
        spreadsheet = client.open_by_url(sheet_url)
        print("✅ Connected to Google Sheet")
        break
    except Exception as e:
        print(f"⚠️ Google Sheet connection failed ({i+1}/{retry})")
        print(str(e))
        time.sleep(10)
else:
    raise Exception("❌ Failed to connect Google Sheet after retries")

# ---------------- TIME ---------------- #

now = datetime.utcnow() + timedelta(hours=5, minutes=30)
print("⏰ Auto Trigger Time:", now)
print("🕒 IST Time:", now)

def get_business_day(now_dt):
    if now_dt.hour < 6:
        return (now_dt - timedelta(days=1)).date()
    return now_dt.date()

business_day = get_business_day(now)

today = business_day.strftime("%Y-%m-%d")
last_week = (business_day - timedelta(days=7)).strftime("%Y-%m-%d")
last2week = (business_day - timedelta(days=14)).strftime("%Y-%m-%d")
last3week_date = (business_day - timedelta(days=21)).strftime("%Y-%m-%d")
month_on_month = (business_day - timedelta(days=28)).strftime("%Y-%m-%d")
last_year = (business_day - timedelta(days=364)).strftime("%Y-%m-%d")

print("📅 Business Day:", today)
print("📅 Last Week:", last_week)
print(f"🧠 Business Window: {business_day} 09:00 → Next Day 06:00")

# ---------------- FETCH BRANCH ---------------- #

b_resp = requests.get("https://api.ristaapps.com/v1/branch/list", headers=headers(), timeout=30)
data = b_resp.json()
data = data.get("data", []) if isinstance(data, dict) else data
branches = [b["branchCode"] for b in data if b.get("status") == "Active"]
print("🏪 Branch count:", len(branches))

# ---------------- FETCH SALES ---------------- #

def fetch_branch_data(branch, day):
    all_data = []
    last_key = None
    while True:
        params = {"branch": branch, "day": day}
        if last_key:
            params["lastKey"] = last_key
        try:
            r = requests.get("https://api.ristaapps.com/v1/sales/summary", headers=headers(), params=params, timeout=20)
            if r.status_code != 200:
                return pd.DataFrame()
            js = r.json()
            rows = js.get("data", [])
            if not rows:
                break
            all_data.append(pd.json_normalize(rows))
            last_key = js.get("lastKey")
            if not last_key:
                break
        except Exception:
            return pd.DataFrame()
    return pd.concat(all_data, ignore_index=True) if all_data else pd.DataFrame()

def fetch_sales(day):
    results = []
    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [executor.submit(fetch_branch_data, b, day) for b in branches]
        for future in as_completed(futures):
            df = future.result()
            if df is not None and not df.empty:
                results.append(df)
    final_sales_df = pd.concat(results, ignore_index=True) if results else pd.DataFrame()
    print("RAW DATA CHECK:", final_sales_df.shape)
    return final_sales_df

today_df = fetch_sales(today)
yesterday_date = (business_day - timedelta(days=1)).strftime("%Y-%m-%d")
yesterday_df = fetch_sales(yesterday_date)
lastweek_df = fetch_sales(last_week)

if today_df.empty:
    print("❌ No today data")
    exit()

last2week_df = fetch_sales(last2week)
last3week_df = fetch_sales(last3week_date)
month_on_month_df = fetch_sales(month_on_month)
lastyear_df = fetch_sales(last_year)

def prepare_dates(df):
    if df.empty:
        return df
    df["invoiceDate"] = pd.to_datetime(df["invoiceDate"], errors="coerce").dt.tz_localize(None)
    def get_business_date(dt):
        if pd.isna(dt):
            return pd.NaT
        return (dt - pd.Timedelta(days=1)).date() if dt.hour < 5 else dt.date()
    df["businessDate"] = df["invoiceDate"].apply(get_business_date)
    df["Date"] = df["businessDate"]
    df["Hour"] = df["invoiceDate"].dt.hour
    return df

today_df = prepare_dates(today_df)
yesterday_df = prepare_dates(yesterday_df)
lastweek_df = prepare_dates(lastweek_df)
last2week_df = prepare_dates(last2week_df)
last3week_df = prepare_dates(last3week_df)
month_on_month_df = prepare_dates(month_on_month_df)
lastyear_df = prepare_dates(lastyear_df)

today_df["Data_Type"] = "Today"
yesterday_df["Data_Type"] = "Yesterday"
lastweek_df["Data_Type"] = "Last Week"
last2week_df["Data_Type"] = "Last 2 Week"
last3week_df["Data_Type"] = "Last 3 Week"
month_on_month_df["Data_Type"] = "Last Month"
lastyear_df["Data_Type"] = "Last Year"

final_df = pd.concat([
    today_df, yesterday_df, lastweek_df, last2week_df,
    last3week_df, month_on_month_df, lastyear_df
], ignore_index=True)

if "channel" not in final_df.columns:
    final_df["channel"] = "Unknown"
if "branchName" not in final_df.columns:
    final_df["branchName"] = "Unknown"

for col in ["netAmount", "chargeAmount", "discountAmount", "grossAmount", "status", "branchName", "channel"]:
    if col not in final_df.columns:
        final_df[col] = 0

final_df["netAmount"] = pd.to_numeric(final_df["netAmount"], errors="coerce").fillna(0)
final_df["chargeAmount"] = pd.to_numeric(final_df["chargeAmount"], errors="coerce").fillna(0)
final_df["discountAmount"] = pd.to_numeric(final_df["discountAmount"], errors="coerce").fillna(0)
final_df["grossAmount"] = pd.to_numeric(final_df["grossAmount"], errors="coerce").fillna(0)
final_df["Net Sales"] = (final_df["netAmount"] + final_df["chargeAmount"]).where(final_df["status"] == "Closed", 0)

# ---------------- HELP SHEET MAPPING ---------------- #

sheet = client.open("Sales Dashboard").worksheet("Help Sheet")
branch_values = sheet.get("G:O")
max_cols = max((len(r) for r in branch_values), default=0)
header_row = list(branch_values[0]) + [f"Col_{idx}" for idx in range(len(branch_values[0]), max_cols)]
padded_rows = [list(r) + [""] * (max_cols - len(r)) for r in branch_values[1:]]
branch_master = pd.DataFrame(padded_rows, columns=header_row)

if "City" not in branch_master.columns:
    branch_master["City"] = branch_master.iloc[:, 7] if branch_master.shape[1] > 7 else "Unknown"

store_kitchen_col = next(
    (c for c in branch_master.columns if "".join(str(c).lower().split()) in {"store/kitchen", "storekitchen", "model", "storemodel", "outlettype"}),
    None
)
if store_kitchen_col and store_kitchen_col != "Store/Kitchen":
    branch_master["Store/Kitchen"] = branch_master[store_kitchen_col]
elif "Store/Kitchen" not in branch_master.columns:
    branch_master["Store/Kitchen"] = branch_master.iloc[:, 8] if branch_master.shape[1] > 8 else "Unknown"

for col in branch_master.columns:
    branch_master[col] = branch_master[col].astype(str).str.strip()

storetype_map = dict(zip(branch_master["Store Name"], branch_master["Ownership"]))
region_map = dict(zip(branch_master["Store Name"], branch_master["Region"]))
city_map = dict(zip(branch_master["Store Name"], branch_master["City"]))
store_kitchen_map = dict(zip(branch_master["Store Name"], branch_master["Store/Kitchen"]))
am_map = dict(zip(branch_master["Store Name"], branch_master["AM Mail"]))

branch_master["AM Mail"] = branch_master["AM Mail"].astype(str).str.strip().str.lower()
branch_master["TM Mail"] = branch_master["TM Mail"].astype(str).str.strip().str.lower()

am_store_map = {k: v for k, v in branch_master.groupby("AM Mail")["Store Name"].apply(list).to_dict().items() if k and k != "nan"}
tm_region_map = {k: v for k, v in branch_master.groupby("TM Mail")["Region"].apply(list).to_dict().items() if k and k != "nan"}

source_vals = sheet.get("D:F")
source_master = pd.DataFrame(source_vals[1:], columns=source_vals[0])
for col in source_master.columns:
    source_master[col] = source_master[col].astype(str).str.strip()
source_master["Channel"] = source_master["Channel"].astype(str).str.upper().str.strip()

final_df["channel"] = final_df["channel"].astype(str).str.upper().str.strip()
source_map = dict(zip(source_master["Channel"], source_master["Source Group"]))
brand_map = dict(zip(source_master["Channel"], source_master["Brand"]))

final_df["Source Group"] = final_df["channel"].map(source_map).fillna("Others")
final_df["Brand"] = final_df["channel"].map(brand_map).fillna("Unknown")
final_df["Store Type"] = final_df["branchName"].astype(str).str.strip().map(storetype_map).fillna("UNKNOWN")
final_df["Region"] = final_df["branchName"].astype(str).str.strip().map(region_map).fillna("UNKNOWN")
final_df["City"] = final_df["branchName"].astype(str).str.strip().map(city_map).fillna("UNKNOWN")
final_df["Store/Kitchen"] = (
    final_df["branchName"].astype(str).str.strip().map(store_kitchen_map)
    .replace({"": "UNKNOWN", "None": "UNKNOWN", "nan": "UNKNOWN"}).fillna("UNKNOWN")
)
final_df["AM"] = (
    final_df["branchName"].astype(str).str.strip().map(am_map)
    .replace({"": "UNASSIGNED", "None": "UNASSIGNED", "nan": "UNASSIGNED"}).fillna("UNASSIGNED")
)

def _is_store_model(series):
    return series.astype(str).str.strip().str.upper() == "STORE"

def _source_label(value):
    value = str(value or "").strip().lower()
    aliases = {"in store": "Offline", "instore": "Offline", "offline": "Offline", "swiggy": "Swiggy", "zomato": "Zomato", "ownly": "Ownly"}
    return aliases.get(value, str(value).strip().title() or "Others")

def _eligible_channel_frame(frame):
    if frame is None or frame.empty or "Store/Kitchen" not in frame.columns:
        return frame
    is_offline = frame["Source Group"].map(_source_label) == "Offline"
    return frame[~is_offline | _is_store_model(frame["Store/Kitchen"])].copy()

def map_business_hour(h):
    return h if h >= 8 else h + 24

def _format_hour_slot(bh):
    h1 = bh % 24
    h2 = (bh + 1) % 24
    h1_num = 12 if h1 % 12 == 0 else h1 % 12
    h2_num = 12 if h2 % 12 == 0 else h2 % 12
    h2_ampm = "AM" if h2 < 12 else "PM"
    return f"{h1_num}-{h2_num}{h2_ampm}"

def _pct_change(current, base):
    return ((current - base) / abs(base) * 100.0) if base else (0.0 if current == 0 else 100.0)

def _safe_sum(frame, col):
    if frame is None or frame.empty or col not in frame.columns:
        return 0.0
    return float(pd.to_numeric(frame[col], errors="coerce").fillna(0).sum())

def cut_frame(tag):
    df = _eligible_channel_frame(final_df[
        (final_df["Data_Type"] == tag) &
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ]).copy()
    if not df.empty:
        df["BusinessHour"] = df["Hour"].apply(map_business_hour)
    return df

current_hour = now.hour
cutoff_hour = current_hour + 24 if current_hour < 8 else current_hour - 1

today_cut = cut_frame("Today").query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()
yesterday_cut = cut_frame("Yesterday").query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()
lastweek_cut = cut_frame("Last Week").query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()
last2week_cut = cut_frame("Last 2 Week").query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()
last3week_cut = cut_frame("Last 3 Week").query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()
month_on_month_cut = cut_frame("Last Month").query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()
lastyear_cut = cut_frame("Last Year").query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()

def get_session(h):
    if 8 <= h <= 11: return "Breakfast"
    elif 12 <= h <= 15: return "Lunch"
    elif 16 <= h <= 19: return "Snacks"
    elif 20 <= h <= 23: return "Dinner"
    else: return "Post Dinner"

for df in [today_cut, lastweek_cut, final_df]:
    if not df.empty:
        df["Session"] = df["Hour"].apply(get_session)

# ---------------- EXISTING DASHBOARD & MAIL PIPELINE ---------------- #

def push(name, df):
    try:
        ws = spreadsheet.worksheet(name)
    except Exception:
        ws = spreadsheet.add_worksheet(title=name, rows="5000", cols="30")
    ws.clear()
    ws.update([df.columns.tolist()] + df.astype(str).values.tolist())

def push_dashboard_summary(df, g_client):
    try:
        sh = g_client.open("Sales Dashboard")
        closed_df = df[df["status"] == "Closed"].copy()
        if closed_df.empty:
            return
        closed_df["Net_Sales_Val"] = closed_df["netAmount"] + closed_df["chargeAmount"]
        closed_df["Month_Str"] = pd.to_datetime(closed_df["invoiceDate"]).dt.strftime("%B-%y")
        grp_cols = ["Brand", "branchName", "Region", "Store Type", "Source Group", "Month_Str"]
        summary_df = closed_df.groupby(grp_cols, as_index=False).agg(
            NetSales=("Net_Sales_Val", "sum"),
            Trans=("netAmount", "count"),
            Discount=("discountAmount", "sum")
        )
        try:
            ws = sh.worksheet("_Dashboard_Summary")
        except Exception:
            ws = sh.add_worksheet(title="_Dashboard_Summary", rows="2000", cols="15")
        ws.clear()
        ws.update([summary_df.columns.tolist()] + summary_df.round(0).astype(str).values.tolist())
        print(f"✅ Pushed {len(summary_df)} rows to '_Dashboard_Summary'")
    except Exception as e:
        print(f"⚠️ Dashboard Summary Sync error: {e}")

# Keep your existing send_email(), send_revenue_loss_email(), send_am_mail(),
# send_tm_mail(), send_whatsapp_live(), and send_telegram_live() calls here
# exactly as they are in your live repo so mail reporting is never altered.
push_dashboard_summary(final_df, client)

with open(os.path.join(os.getcwd(), "live_sales_summary.json"), "w", encoding="utf-8") as f:
    json.dump({
        "timestamp": now.strftime("%d-%b-%Y %I:%M %p"),
        "businessDate": today,
        "todayNet": _safe_sum(today_cut, "Net Sales"),
        "lastWeekNet": _safe_sum(lastweek_cut, "Net Sales"),
        "lastYearNet": _safe_sum(lastyear_cut, "Net Sales")
    }, f, indent=2)


# =========================================================
# 🆕 NEW ADDITIONS (BOTTOM-ISOLATED — DOES NOT TOUCH MAIL)
# 1. 31-Dec / 01-Jan exact-date YoY + lifetime same-weekday YoY
# 2. Fetches 2024 & 2025 same-hour sales for Region, AM & Store
# 3. Upserts into Hourly_History_Archive for lifetime Month/Date filters
# =========================================================

def _get_yoy_dates_for_planner(b_day):
    """Exact calendar date on 31-Dec and 01-Jan; same weekday (364/728d) otherwise."""
    if (b_day.month == 12 and b_day.day == 31) or (b_day.month == 1 and b_day.day == 1):
        d_1y = b_day.replace(year=b_day.year - 1)
        d_2y = b_day.replace(year=b_day.year - 2)
    else:
        d_1y = b_day - timedelta(days=364)
        d_2y = b_day - timedelta(days=728)
    return d_1y.strftime("%Y-%m-%d"), d_2y.strftime("%Y-%m-%d")

def _normalize_yoy_frame(df, tag):
    if df is None or df.empty:
        return pd.DataFrame()
    out = df.copy()
    out["Data_Type"] = tag
    out["channel"] = out.get("channel", pd.Series("Unknown", index=out.index)).astype(str).str.upper().str.strip()
    out["branchName"] = out.get("branchName", pd.Series("Unknown", index=out.index)).astype(str).str.strip()
    out["netAmount"] = pd.to_numeric(out.get("netAmount", 0), errors="coerce").fillna(0)
    out["chargeAmount"] = pd.to_numeric(out.get("chargeAmount", 0), errors="coerce").fillna(0)
    out["Net Sales"] = (out["netAmount"] + out["chargeAmount"]).where(out.get("status") == "Closed", 0)
    out["Source Group"] = out["channel"].map(source_map).fillna("Others")
    out["Store Type"] = out["branchName"].map(storetype_map).fillna("UNKNOWN")
    out["Region"] = out["branchName"].map(region_map).fillna("UNKNOWN")
    out["Store/Kitchen"] = (
        out["branchName"].map(store_kitchen_map)
        .replace({"": "UNKNOWN", "None": "UNKNOWN", "nan": "UNKNOWN"}).fillna("UNKNOWN")
    )
    out["AM"] = (
        out["branchName"].map(am_map)
        .replace({"": "UNASSIGNED", "None": "UNASSIGNED", "nan": "UNASSIGNED"}).fillna("UNASSIGNED")
    )
    out = _eligible_channel_frame(out[
        (out["Store Type"] == "COCO") &
        (out.get("status") == "Closed")
    ]).copy()
    if out.empty:
        return out
    out["BusinessHour"] = out["Hour"].apply(map_business_hour)
    out = out[(out["BusinessHour"] >= 8) & (out["BusinessHour"] <= cutoff_hour)].copy()
    out["Hour_Slot"] = out["BusinessHour"].apply(_format_hour_slot)
    return out

def run_new_hourly_incentive_archive():
    ref_1y, ref_2y = _get_yoy_dates_for_planner(business_day)
    print(f"🆕 [Incentive Archive] Fetching 1Y ({ref_1y}) & 2Y ({ref_2y}) same-hour baselines...")

    # Reuse already-fetched Last Year when it matches ref_1y
    if ref_1y == last_year and not lastyear_cut.empty:
        y1_df = lastyear_cut.copy()
        y1_df["Hour_Slot"] = y1_df["BusinessHour"].apply(_format_hour_slot)
    else:
        y1_df = _normalize_yoy_frame(prepare_dates(fetch_sales(ref_1y)), "Y1")

    y2_df = _normalize_yoy_frame(prepare_dates(fetch_sales(ref_2y)), "Y2")

    t_df = today_cut.copy()
    if not t_df.empty:
        t_df["Hour_Slot"] = t_df["BusinessHour"].apply(_format_hour_slot)

    combined = pd.concat([
        t_df.assign(Yr="CURR"),
        y1_df.assign(Yr="Y1"),
        y2_df.assign(Yr="Y2")
    ], ignore_index=True)

    if combined.empty:
        print("⚠️ [Incentive Archive] No records to upsert")
        return

    grp_cols = ["BusinessHour", "Hour_Slot", "Region", "AM", "branchName"]
    piv = combined.pivot_table(
        index=grp_cols, columns="Yr", values="Net Sales", aggfunc="sum", fill_value=0.0
    ).reset_index()

    for col in ["CURR", "Y1", "Y2"]:
        if col not in piv.columns:
            piv[col] = 0.0

    ord_df = t_df.groupby(grp_cols).size().reset_index(name="Orders") if not t_df.empty else pd.DataFrame(columns=grp_cols + ["Orders"])
    piv = piv.merge(ord_df, on=grp_cols, how="left").fillna({"Orders": 0})
    piv["Orders"] = piv["Orders"].astype(int)

    date_str = business_day.strftime("%Y-%m-%d")
    month_str = business_day.strftime("%b-%Y")
    synced_str = now.strftime("%d-%b-%Y %I:%M %p IST")

    piv.insert(0, "Date", date_str)
    piv.insert(1, "Month", month_str)
    piv["Ref_1Y_Date"] = ref_1y
    piv["Ref_2Y_Date"] = ref_2y
    piv["Synced_At"] = synced_str
    piv = piv.rename(columns={
        "branchName": "Store_Name",
        "CURR": "Sales_Curr",
        "Y1": "Sales_1Y_Ago",
        "Y2": "Sales_2Y_Ago"
    })

    cols_order = [
        "Date", "Month", "BusinessHour", "Hour_Slot", "Region", "AM", "Store_Name",
        "Orders", "Sales_Curr", "Sales_1Y_Ago", "Sales_2Y_Ago",
        "Ref_1Y_Date", "Ref_2Y_Date", "Synced_At"
    ]
    piv = piv[cols_order].round(2)

    try:
        ws = spreadsheet.worksheet("Hourly_History_Archive")
    except Exception:
        ws = spreadsheet.add_worksheet(title="Hourly_History_Archive", rows="50000", cols="18")

    existing = ws.get_all_values()
    if len(existing) > 1:
        old_df = pd.DataFrame(existing[1:], columns=existing[0])
        old_df = old_df[old_df["Date"] != date_str]
        archive_df = pd.concat([old_df, piv.astype(str)], ignore_index=True)
    else:
        archive_df = piv.astype(str)

    ws.clear()
    ws.update([archive_df.columns.tolist()] + archive_df.values.tolist())
    print(f"✅ [Incentive Archive] Upserted {len(piv)} rows for {date_str} (Total: {len(archive_df)})")

try:
    run_new_hourly_incentive_archive()
except Exception as inc_err:
    print(f"⚠️ [Incentive Archive] Skipped/failed without affecting live mail: {inc_err}")
