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
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

print("🚀 Sales_live_Dashboard.py Started")

# ---------------- AUTH ---------------- #

API_KEY = os.environ["API_KEY"]
SECRET_KEY = os.environ["SECRET_KEY"]
MAIL_TO_ONLY = "mis2@frozenbottle.in"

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

for i in range(5):
    try:
        spreadsheet = client.open_by_url(sheet_url)
        print("✅ Connected to Google Sheet")
        break
    except Exception as e:
        print(f"⚠️ Sheet connect retry ({i+1}/5): {e}")
        time.sleep(10)
else:
    raise RuntimeError("❌ Failed to connect to Google Sheet")

# ---------------- TIME & YoY DATES ---------------- #

now = datetime.utcnow() + timedelta(hours=5, minutes=30)

def get_business_day(now_dt):
    return (now_dt - timedelta(days=1)).date() if now_dt.hour < 6 else now_dt.date()

def get_yoy_dates(b_day):
    """Exact calendar date on 31-Dec and 01-Jan; same weekday (364/728d) otherwise."""
    if (b_day.month == 12 and b_day.day == 31) or (b_day.month == 1 and b_day.day == 1):
        return (
            b_day.replace(year=b_day.year - 1).strftime("%Y-%m-%d"),
            b_day.replace(year=b_day.year - 2).strftime("%Y-%m-%d")
        )
    return (
        (b_day - timedelta(days=364)).strftime("%Y-%m-%d"),
        (b_day - timedelta(days=728)).strftime("%Y-%m-%d")
    )

business_day = get_business_day(now)
today_str = business_day.strftime("%Y-%m-%d")
lw_str = (business_day - timedelta(days=7)).strftime("%Y-%m-%d")
month_str = business_day.strftime("%b-%Y")
ref_1y_str, ref_2y_str = get_yoy_dates(business_day)
synced_str = now.strftime("%d-%b-%Y %I:%M %p IST")

current_hour = now.hour
cutoff_hour = current_hour + 24 if current_hour < 8 else current_hour - 1

print(f"📅 Business Day: {today_str} | LW: {lw_str} | 1Y: {ref_1y_str} | 2Y: {ref_2y_str} | Cutoff BH: {cutoff_hour}")

# ---------------- RISTA FETCH ---------------- #

b_resp = requests.get("https://api.ristaapps.com/v1/branch/list", headers=headers(), timeout=30)
b_data = b_resp.json()
b_data = b_data.get("data", []) if isinstance(b_data, dict) else b_data
branches = [b["branchCode"] for b in b_data if b.get("status") == "Active"]

def fetch_branch_day(branch, day):
    all_rows, last_key = [], None
    while True:
        params = {"branch": branch, "day": day}
        if last_key:
            params["lastKey"] = last_key
        try:
            r = requests.get(
                "https://api.ristaapps.com/v1/sales/summary",
                headers=headers(),
                params=params,
                timeout=20
            )
            if r.status_code != 200:
                return pd.DataFrame()
            js = r.json()
            rows = js.get("data", [])
            if not rows:
                break
            all_rows.append(pd.json_normalize(rows))
            last_key = js.get("lastKey")
            if not last_key:
                break
        except Exception:
            return pd.DataFrame()
    return pd.concat(all_rows, ignore_index=True) if all_rows else pd.DataFrame()

def fetch_day_parallel(day):
    frames = []
    with ThreadPoolExecutor(max_workers=10) as ex:
        futs = [ex.submit(fetch_branch_day, b, day) for b in branches]
        for f in as_completed(futs):
            df = f.result()
            if df is not None and not df.empty:
                frames.append(df)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

today_raw = fetch_day_parallel(today_str)
if today_raw.empty:
    print("❌ No today Rista data")
    exit()

lw_raw = fetch_day_parallel(lw_str)
y1_raw = fetch_day_parallel(ref_1y_str)
y2_raw = fetch_day_parallel(ref_2y_str)

# ---------------- HELP SHEET MAPPING ---------------- #

help_ws = spreadsheet.worksheet("Help Sheet")
branch_values = help_ws.get("G:O")
max_cols = max((len(r) for r in branch_values), default=0)
hdr = list(branch_values[0]) + [f"Col_{i}" for i in range(len(branch_values[0]), max_cols)]
rows = [list(r) + [""] * (max_cols - len(r)) for r in branch_values[1:]]
branch_master = pd.DataFrame(rows, columns=hdr)
for c in branch_master.columns:
    branch_master[c] = branch_master[c].astype(str).str.strip()

storetype_map = dict(zip(branch_master["Store Name"], branch_master["Ownership"]))
region_map = dict(zip(branch_master["Store Name"], branch_master["Region"]))
city_map = dict(zip(branch_master["Store Name"], branch_master["City"] if "City" in branch_master.columns else branch_master.iloc[:, 7]))

am_name_col = branch_master["AM Name"] if "AM Name" in branch_master.columns else branch_master.iloc[:, 5]
am_name_map = dict(zip(branch_master["Store Name"], am_name_col))
am_mail_map = dict(zip(branch_master["Store Name"], branch_master["AM Mail"]))

def resolve_am_name(store_name):
    s = str(store_name).strip()
    name = str(am_name_map.get(s, "")).strip()
    if name and name.lower() not in {"nan", "none", ""}:
        return name
    mail = str(am_mail_map.get(s, "")).strip()
    if mail and mail.lower() not in {"nan", "none", ""}:
        return mail.split("@")[0]
    return "UNASSIGNED"

sk_col = next(
    (c for c in branch_master.columns if "".join(str(c).lower().split()) in {"store/kitchen", "storekitchen", "model", "outletmodel"}),
    None
)
store_kitchen_map = dict(zip(branch_master["Store Name"], branch_master[sk_col] if sk_col else "STORE"))

src_vals = help_ws.get("D:F")
src_df = pd.DataFrame(src_vals[1:], columns=src_vals[0])
for c in src_df.columns:
    src_df[c] = src_df[c].astype(str).str.strip()
src_df["Channel"] = src_df["Channel"].astype(str).str.upper().str.strip()
source_map = dict(zip(src_df["Channel"], src_df["Source Group"]))
brand_map = dict(zip(src_df["Channel"], src_df["Brand"]))

def map_bh(h):
    return h if h >= 8 else h + 24

def slot_label(bh):
    h1, h2 = bh % 24, (bh + 1) % 24
    n1 = 12 if h1 % 12 == 0 else h1 % 12
    n2 = 12 if h2 % 12 == 0 else h2 % 12
    return f"{n1}-{n2}{'AM' if h2 < 12 else 'PM'}"

def clean_base_frame(df, tag, apply_cutoff=True):
    if df is None or df.empty:
        return pd.DataFrame()
    out = df.copy()
    out["invoiceDate"] = pd.to_datetime(out["invoiceDate"], errors="coerce").dt.tz_localize(None)
    out["Hour"] = out["invoiceDate"].dt.hour
    out["BusinessHour"] = out["Hour"].apply(map_bh)
    out["status"] = out.get("status", "Closed")
    out["channel"] = out.get("channel", "Unknown").astype(str).str.upper().str.strip()
    out["branchName"] = out.get("branchName", "Unknown").astype(str).str.strip()
    out["netAmount"] = pd.to_numeric(out.get("netAmount", 0), errors="coerce").fillna(0)
    out["chargeAmount"] = pd.to_numeric(out.get("chargeAmount", 0), errors="coerce").fillna(0)
    out["discountAmount"] = pd.to_numeric(out.get("discountAmount", 0), errors="coerce").fillna(0)
    out["grossAmount"] = pd.to_numeric(out.get("grossAmount", 0), errors="coerce").fillna(0)
    out["Net Sales"] = (out["netAmount"] + out["chargeAmount"]).where(out["status"] == "Closed", 0)
    out["Source Group"] = out["channel"].map(source_map).fillna("Others")
    out["Brand"] = out["channel"].map(brand_map).fillna("Unknown")
    out["Store Type"] = out["branchName"].map(storetype_map).fillna("UNKNOWN").str.upper()
    out["Region"] = out["branchName"].map(region_map).fillna("UNKNOWN")
    out["City"] = out["branchName"].map(city_map).fillna("UNKNOWN")
    out["Store/Kitchen"] = out["branchName"].map(store_kitchen_map).fillna("STORE")
    out["AM"] = out["branchName"].apply(resolve_am_name)

    is_off = out["Source Group"].str.lower().isin({"offline", "in store", "instore"})
    is_store = out["Store/Kitchen"].str.upper() == "STORE"
    out = out[(out["status"] == "Closed") & (~is_off | is_store)].copy()
    if apply_cutoff:
        out = out[(out["BusinessHour"] >= 8) & (out["BusinessHour"] <= cutoff_hour)].copy()
    else:
        out = out[(out["BusinessHour"] >= 8) & (out["BusinessHour"] <= 28)].copy()
    out["Hour_Slot"] = out["BusinessHour"].apply(slot_label)
    out["Yr"] = tag
    return out

# 1. Incentive Planner Data (COCO only, till cutoff hour, including Last Week)
t_coco = clean_base_frame(today_raw, "CURR", apply_cutoff=True)
t_coco = t_coco[t_coco["Store Type"] == "COCO"].copy()
lw_coco = clean_base_frame(lw_raw, "LW", apply_cutoff=True)
lw_coco = lw_coco[lw_coco["Store Type"] == "COCO"].copy()
y1_coco = clean_base_frame(y1_raw, "Y1", apply_cutoff=True)
y1_coco = y1_coco[y1_coco["Store Type"] == "COCO"].copy()
y2_coco = clean_base_frame(y2_raw, "Y2", apply_cutoff=True)
y2_coco = y2_coco[y2_coco["Store Type"] == "COCO"].copy()

combined = pd.concat([t_coco, lw_coco, y1_coco, y2_coco], ignore_index=True)
grp_cols = ["BusinessHour", "Hour_Slot", "Region", "AM", "branchName"]

piv = combined.pivot_table(index=grp_cols, columns="Yr", values="Net Sales", aggfunc="sum", fill_value=0.0).reset_index()
for col in ["CURR", "LW", "Y1", "Y2"]:
    if col not in piv.columns:
        piv[col] = 0.0

ord_df = t_coco.groupby(grp_cols).size().reset_index(name="Orders") if not t_coco.empty else pd.DataFrame(columns=grp_cols + ["Orders"])
piv = piv.merge(ord_df, on=grp_cols, how="left").fillna({"Orders": 0})
piv["Orders"] = piv["Orders"].astype(int)

piv.insert(0, "Date", today_str)
piv.insert(1, "Month", month_str)
piv["Ref_LW_Date"] = lw_str
piv["Ref_1Y_Date"] = ref_1y_str
piv["Ref_2Y_Date"] = ref_2y_str
piv["Cutoff_BH"] = cutoff_hour
piv["Synced_At"] = synced_str
piv = piv.rename(columns={
    "branchName": "Store_Name",
    "CURR": "Sales_Curr",
    "LW": "Sales_LW",
    "Y1": "Sales_1Y_Ago",
    "Y2": "Sales_2Y_Ago"
})

cols = [
    "Date", "Month", "BusinessHour", "Hour_Slot", "Region", "AM", "Store_Name",
    "Orders", "Sales_Curr", "Sales_LW", "Sales_1Y_Ago", "Sales_2Y_Ago",
    "Ref_LW_Date", "Ref_1Y_Date", "Ref_2Y_Date", "Cutoff_BH", "Synced_At"
]
piv = piv[cols].round(2)

# 2. Granular Multi-Dimension Comparison Feed (includes Last Week for every date!)
def build_dim_hourly_rows(raw_df, date_label):
    df = clean_base_frame(raw_df, "DIM", apply_cutoff=False)
    if df.empty:
        return pd.DataFrame()
    df["Date"] = date_label
    g_cols = [
        "Date", "BusinessHour", "Hour_Slot", "Brand", "Store Type",
        "Region", "City", "Source Group", "AM", "branchName"
    ]
    agg = df.groupby(g_cols, as_index=False).agg(
        Orders=("Net Sales", "count"),
        Sales=("Net Sales", "sum"),
        Gross=("grossAmount", "sum"),
        Discount=("discountAmount", "sum")
    )
    agg = agg.rename(columns={
        "Store Type": "Store_Type",
        "Source Group": "Source",
        "branchName": "Store_Name"
    })
    agg.insert(1, "Month", pd.to_datetime(agg["Date"], errors="coerce").dt.strftime("%Y-%m"))
    return agg.round(2)

dim_today = build_dim_hourly_rows(today_raw, today_str)
dim_lw = build_dim_hourly_rows(lw_raw, lw_str)
dim_y1 = build_dim_hourly_rows(y1_raw, ref_1y_str)
dim_y2 = build_dim_hourly_rows(y2_raw, ref_2y_str)

# Also fetch LW of Prev Date (ref_1y_str - 7d) so Hourly Sales Comparison has LW for both dates if needed
prev_lw_str = (datetime.strptime(ref_1y_str, "%Y-%m-%d").date() - timedelta(days=7)).strftime("%Y-%m-%d")
extra_dates = [
    (business_day - timedelta(days=1)).strftime("%Y-%m-%d"),
    prev_lw_str
]
env_backfill = os.environ.get("BACKFILL_DATES", "")
if env_backfill.strip():
    extra_dates.extend([d.strip() for d in env_backfill.split(",") if d.strip()])

dim_frames = [dim_today, dim_lw, dim_y1, dim_y2]
for d_str in sorted(set(extra_dates)):
    if d_str not in {today_str, lw_str, ref_1y_str, ref_2y_str}:
        d_raw = fetch_day_parallel(d_str)
        d_dim = build_dim_hourly_rows(d_raw, d_str)
        if not d_dim.empty:
            dim_frames.append(d_dim)

dim_combined = pd.concat(dim_frames, ignore_index=True)
print("DIM dates to upsert:", sorted(dim_combined["Date"].unique()) if not dim_combined.empty else "EMPTY")

# ---------------- FAST SHEET UPSERT ---------------- #

def upsert_by_dates(tab_name, new_df, max_days=None, max_rows=100000):
    try:
        ws = spreadsheet.worksheet(tab_name)
    except Exception:
        ws = spreadsheet.add_worksheet(title=tab_name, rows=str(max_rows), cols="20")

    if new_df.empty:
        return pd.DataFrame()

    dates_to_replace = set(new_df["Date"].astype(str).unique())
    existing = ws.get_all_values()
    if len(existing) > 1:
        old_df = pd.DataFrame(existing[1:], columns=existing[0])
        if "Date" in old_df.columns and list(old_df.columns) == list(new_df.columns):
            old_df = old_df[~old_df["Date"].astype(str).isin(dates_to_replace)]
            merged_df = pd.concat([old_df, new_df.astype(str)], ignore_index=True)
        else:
            merged_df = new_df.astype(str)
    else:
        merged_df = new_df.astype(str)

    if max_days is not None and not merged_df.empty:
        keep_dates = sorted(merged_df["Date"].unique())[-max_days:]
        merged_df = merged_df[merged_df["Date"].isin(keep_dates)].copy()

    ws.clear()
    ws.update([merged_df.columns.tolist()] + merged_df.values.tolist())
    print(f"✅ Synced '{tab_name}' ({len(merged_df)} rows)")
    return merged_df

full_arch = upsert_by_dates("Hourly_History_Archive", piv, max_days=None, max_rows=50000)
fast_df = upsert_by_dates("Hourly_Dashboard_Fast", piv, max_days=14, max_rows=10000)
dim_arch = upsert_by_dates("Hourly_Dim_Comparison", dim_combined, max_days=420, max_rows=120000)

# ---------------- ANNOUNCEMENT MAIL (ONLY TO mis2@frozenbottle.in) ---------------- #

def pct_diff(curr, base):
    return ((curr - base) / abs(base) * 100.0) if base else (100.0 if curr > 0 else 0.0)

def send_announcement_mail_to_owner():
    email_user = os.environ.get("EMAIL_USER")
    email_pass = os.environ.get("EMAIL_PASS")
    if not email_user or not email_pass:
        print("⚠️ EMAIL_USER/EMAIL_PASS missing; skipping announcement mail")
        return

    latest_rows = piv[piv["BusinessHour"] == piv["BusinessHour"].max()].copy()
    if latest_rows.empty:
        return

    slot_txt = latest_rows["Hour_Slot"].iloc[0]
    top_store = latest_rows.sort_values("Sales_Curr", ascending=False).iloc[0]
    reg_grp = latest_rows.groupby("Region", as_index=False)[["Sales_Curr", "Sales_LW", "Sales_1Y_Ago", "Sales_2Y_Ago"]].sum().sort_values("Sales_Curr", ascending=False)
    am_grp = latest_rows.groupby("AM", as_index=False)[["Sales_Curr", "Sales_LW", "Sales_1Y_Ago", "Sales_2Y_Ago"]].sum().sort_values("Sales_Curr", ascending=False)

    top_reg = reg_grp.iloc[0]
    top_am = am_grp.iloc[0]

    body = f"""
    <div style="font-family:Arial;padding:16px;background:#0f172a;color:#f8fafc;border-radius:10px">
      <h2 style="margin:0 0 8px;color:#34d399">🏆 Hourly Live Winner Announcement ({html.escape(slot_txt)})</h2>
      <p style="margin:0 0 12px;color:#cbd5e1"><b>Date:</b> {today_str} | <b>Synced:</b> {synced_str} | <b>LW:</b> {lw_str} | <b>Ref:</b> {ref_1y_str} &amp; {ref_2y_str}</p>
      <p style="font-size:15px"><b>🏪 #1 Store:</b> {html.escape(str(top_store['Store_Name']))} — <b>₹{top_store['Sales_Curr']:,.0f}</b> (vs LW: {pct_diff(top_store['Sales_Curr'], top_store['Sales_LW']):+.1f}%, vs 1Y: {pct_diff(top_store['Sales_Curr'], top_store['Sales_1Y_Ago']):+.1f}%, vs 2Y: {pct_diff(top_store['Sales_Curr'], top_store['Sales_2Y_Ago']):+.1f}%)</p>
      <p style="font-size:15px"><b>🌍 #1 Region:</b> {html.escape(str(top_reg['Region']))} — <b>₹{top_reg['Sales_Curr']:,.0f}</b> (vs LW: {pct_diff(top_reg['Sales_Curr'], top_reg['Sales_LW']):+.1f}%)</p>
      <p style="font-size:15px"><b>👤 #1 AM:</b> {html.escape(str(top_am['AM']))} — <b>₹{top_am['Sales_Curr']:,.0f}</b> (vs LW: {pct_diff(top_am['Sales_Curr'], top_am['Sales_LW']):+.1f}%)</p>
    </div>
    """

    msg = MIMEMultipart("alternative")
    msg["From"] = email_user
    msg["To"] = MAIL_TO_ONLY
    msg["Subject"] = f"🏆 Live Hourly Winner ({slot_txt}) - {today_str}"
    msg.attach(MIMEText(body, "html", "utf-8"))

    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as srv:
        srv.starttls()
        srv.login(email_user, email_pass)
        srv.sendmail(email_user, [MAIL_TO_ONLY], msg.as_string())
    print(f"📩 Announcement mail sent ONLY to {MAIL_TO_ONLY}")

send_announcement_mail_to_owner()

# ---------------- FAST JSON EXPORT ---------------- #

latest_bh = int(piv["BusinessHour"].max()) if not piv.empty else 0
latest_slot_rows = piv[piv["BusinessHour"] == latest_bh] if not piv.empty else pd.DataFrame()
top_s = latest_slot_rows.sort_values("Sales_Curr", ascending=False).iloc[0].to_dict() if not latest_slot_rows.empty else {}

payload = {
    "syncedAt": synced_str,
    "businessDate": today_str,
    "lwDate": lw_str,
    "month": month_str,
    "ref1Y": ref_1y_str,
    "ref2Y": ref_2y_str,
    "cutoffBH": cutoff_hour,
    "latestHourSlot": top_s.get("Hour_Slot", ""),
    "topStore": top_s,
    "rowsCount": len(fast_df)
}
with open(os.path.join(os.getcwd(), "live_sales_summary.json"), "w", encoding="utf-8") as f:
    json.dump(payload, f, indent=2)

print("✅ Sales_live_Dashboard.py finished successfully")
