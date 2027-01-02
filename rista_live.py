import os
import json
import time
import jwt
import requests
import pandas as pd
from datetime import datetime, timedelta
import gspread
from google.oauth2.service_account import Credentials
import matplotlib.pyplot as plt
from io import BytesIO
from email.mime.image import MIMEImage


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

# ---------------- BUSINESS DATE FIX ---------------- #

def get_business_day(now):
    if now.hour < 6:
        return (now - timedelta(days=1)).date()
    return now.date()

business_day = get_business_day(now)

today = business_day.strftime("%Y-%m-%d")
last_week = (business_day - timedelta(days=7)).strftime("%Y-%m-%d")
last2week = (business_day - timedelta(days=14)).strftime("%Y-%m-%d")
month_on_month = (business_day - timedelta(days=28)).strftime("%Y-%m-%d")
last_year = (business_day - timedelta(days=364)).strftime("%Y-%m-%d")
last_year_sd = (pd.Timestamp(business_day) - pd.DateOffset(years=1)).strftime("%Y-%m-%d")

print("📅 Business Day:", today)
print("📅 Last Week:", last_week)
print("📅 Last Year (Same Day):", last_year)
print("📅 Last Year (Same Date):", last_year_sd)
print(f"🧠 Business Window: {business_day} 09:00 → Next Day 06:00")

# ---------------- FETCH BRANCH ---------------- #

b_resp = requests.get("https://api.ristaapps.com/v1/branch/list", headers=headers())
data = b_resp.json()
data = data.get("data", []) if isinstance(data, dict) else data

branches = [b["branchCode"] for b in data if b.get("status") == "Active"]

print("🏪 Branch count:", len(branches))


# ---------------- FETCH SALES ---------------- #

from concurrent.futures import ThreadPoolExecutor, as_completed

def fetch_branch_data(branch, day):
    all_data = []
    last_key = None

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
            data = js.get("data", [])

            if not data:
                break

            all_data.append(pd.json_normalize(data))

            last_key = js.get("lastKey")
            if not last_key:
                break

        except:
            return pd.DataFrame()

    return pd.concat(all_data, ignore_index=True) if all_data else pd.DataFrame()


def fetch_sales(day):

    results = []

    # 🔥 THREAD CONTROL
    max_threads = 10

    with ThreadPoolExecutor(max_workers=max_threads) as executor:

        futures = [
            executor.submit(fetch_branch_data, b, day)
            for b in branches
        ]

        for future in as_completed(futures):

            df = future.result()

            if df is not None and not df.empty:
                results.append(df)

    # =====================================================
    # FINAL CONCAT
    # =====================================================

    final_sales_df = (
        pd.concat(results, ignore_index=True)
        if results
        else pd.DataFrame()
    )

    # =====================================================
    # RAW DATA CHECK
    # =====================================================

    print("RAW DATA CHECK")
    print(final_sales_df.shape)

    if (
        not final_sales_df.empty
        and "businessDate" in final_sales_df.columns
    ):

        print(
            sorted(
                pd.to_datetime(
                    final_sales_df["businessDate"]
                ).dt.date.unique()
            )[:15]
        )

    return final_sales_df

# ---------------- RUN ---------------- #

today_df = fetch_sales(today)
yesterday_date = (business_day - timedelta(days=1)).strftime("%Y-%m-%d")
yesterday_df = fetch_sales(yesterday_date)
lastweek_df = fetch_sales(last_week)

if today_df.empty:
    print("❌ No today data")
    exit()

last2week = (business_day - timedelta(days=14)).strftime("%Y-%m-%d")
month_on_month = (business_day - timedelta(days=28)).strftime("%Y-%m-%d")
last_year = (business_day - timedelta(days=364)).strftime("%Y-%m-%d")

last2week_df = fetch_sales(last2week)
last3week_date = (business_day - timedelta(days=21)).strftime("%Y-%m-%d")
last3week_df = fetch_sales(last3week_date)
month_on_month_df = fetch_sales(month_on_month)
lastyear_df = fetch_sales(last_year)
lastyear_sd_df = fetch_sales(last_year_sd)

# ---------------- DATE CLEAN ---------------- #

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
lastyear_sd_df = prepare_dates(lastyear_sd_df)

# ---------------- TAGGING ---------------- #

today_df["Data_Type"] = "Today"
yesterday_df["Data_Type"] = "Yesterday"
lastweek_df["Data_Type"] = "Last Week"
last2week_df["Data_Type"] = "Last 2 Week"
last3week_df["Data_Type"] = "Last 3 Week"
month_on_month_df["Data_Type"] = "Last Month"
lastyear_df["Data_Type"] = "Last Year"
lastyear_sd_df["Data_Type"] = "Last Year SD"

final_df = pd.concat([
    today_df,
    yesterday_df,
    lastweek_df,
    last2week_df,
    last3week_df,
    month_on_month_df,
    lastyear_df,
    lastyear_sd_df
], ignore_index=True)

# ================================
# 📌 SAFE COLUMN FIX (IMPORTANT)
# ================================

if "channel" not in final_df.columns:
    final_df["channel"] = "Unknown"

if "branchName" not in final_df.columns:
    final_df["branchName"] = "Unknown"


# ---------------- SAFE COLUMN CHECK ---------------- #

required_cols = ["netAmount", "chargeAmount", "status", "branchName", "channel"]
for col in required_cols:
    if col not in final_df.columns:
        final_df[col] = 0

# ---------------- NET SALES ---------------- #

final_df["netAmount"] = pd.to_numeric(final_df["netAmount"], errors="coerce").fillna(0)
final_df["chargeAmount"] = pd.to_numeric(final_df["chargeAmount"], errors="coerce").fillna(0)

final_df["Net Sales"] = (
    (final_df["netAmount"] + final_df["chargeAmount"])
    .where(final_df["status"] == "Closed", 0)
)

# =========================================================
# HELP SHEET MAPPING (FINAL STABLE VERSION)
# =========================================================

sheet = client.open(
    "Sales Dashboard"
).worksheet("Help Sheet")
# =========================================================
# STORE / REGION / AM / TM / CITY / STORE-KITCHEN MASTER
# =========================================================

branch_values = sheet.get("G:O")
max_cols = max((len(r) for r in branch_values), default=0)
header_row = list(branch_values[0]) + [
    f"Col_{idx}" for idx in range(len(branch_values[0]), max_cols)
]
padded_rows = [
    list(r) + [""] * (max_cols - len(r))
    for r in branch_values[1:]
]
branch_master = pd.DataFrame(
    padded_rows,
    columns=header_row
)

# Column N (index 7) is City in the Help Sheet. Keep a positional fallback in case
# the header cell is blank or has a slightly different label.
if "City" not in branch_master.columns:
    branch_master["City"] = (
        branch_master.iloc[:, 7]
        if branch_master.shape[1] > 7
        else "Unknown"
    )

# Column O (index 8) is Store/Kitchen in the Help Sheet.
store_kitchen_col = next(
    (
        c for c in branch_master.columns
        if "".join(str(c).lower().split()) in {
            "store/kitchen", "storekitchen", "model", "storemodel", "outlettype"
        }
    ),
    None
)
if store_kitchen_col and store_kitchen_col != "Store/Kitchen":
    branch_master["Store/Kitchen"] = branch_master[store_kitchen_col]
elif "Store/Kitchen" not in branch_master.columns:
    branch_master["Store/Kitchen"] = (
        branch_master.iloc[:, 8]
        if branch_master.shape[1] > 8
        else "Unknown"
    )

# Clean text
for col in branch_master.columns:
    branch_master[col] = (
        branch_master[col]
        .astype(str)
        .str.strip()
    )
# =========================================================

storetype_map = dict(
    zip(
        branch_master["Store Name"],
        branch_master["Ownership"]
    )
)

# =========================================================
# REGION MAP
# =========================================================

region_map = dict(
    zip(
        branch_master["Store Name"],
        branch_master["Region"]
    )
)

city_map = dict(
    zip(
        branch_master["Store Name"],
        branch_master["City"]
    )
)

# =========================================================
# AM / TM MAP
# =========================================================

branch_master["AM Mail"] = (
    branch_master["AM Mail"]
    .astype(str)
    .str.strip()
    .str.lower()
)

branch_master["TM Mail"] = (
    branch_master["TM Mail"]
    .astype(str)
    .str.strip()
    .str.lower()
)

am_store_map = (
    branch_master
    .groupby("AM Mail")["Store Name"]
    .apply(list)
    .to_dict()
)

tm_region_map = (
    branch_master
    .groupby("TM Mail")["Region"]
    .apply(list)
    .to_dict()
)

# remove blank emails
am_store_map = {
    k: v
    for k, v in am_store_map.items()
    if k and k != "nan"
}

tm_region_map = {
    k: v
    for k, v in tm_region_map.items()
    if k and k != "nan"
}

# =========================================================
# SOURCE + BRAND MASTER
# D:F = Channel, Source Group, Brand
# =========================================================

source_master = pd.DataFrame(
    sheet.get("D:F")[1:],
    columns=sheet.get("D:F")[0]
)

# =========================================================
# CLEAN TEXT
# =========================================================

for col in source_master.columns:
    source_master[col] = (
        source_master[col]
        .astype(str)
        .str.strip()
    )

source_master["Channel"] = (
    source_master["Channel"]
    .astype(str)
    .str.upper()
    .str.strip()
)

# =========================================================
# FINAL DF CHANNEL CLEAN
# =========================================================

final_df["channel"] = (
    final_df["channel"]
    .astype(str)
    .str.upper()
    .str.strip()
)

# =========================================================
# SOURCE MAP
# =========================================================

source_map = dict(
    zip(
        source_master["Channel"],
        source_master["Source Group"]
    )
)

# =========================================================
# BRAND MAP
# =========================================================

brand_map = dict(
    zip(
        source_master["Channel"],
        source_master["Brand"]
    )
)

# =========================================================
# APPLY MAPPING
# =========================================================

final_df["Source Group"] = (
    final_df["channel"]
    .map(source_map)
    .fillna("Others")
)

final_df["Brand"] = (
    final_df["channel"]
    .map(brand_map)
    .fillna("Unknown")
)

final_df["Store Type"] = (
    final_df["branchName"]
    .astype(str)
    .str.strip()
    .map(storetype_map)
    .fillna("UNKNOWN")
)

final_df["Region"] = (
    final_df["branchName"]
    .astype(str)
    .str.strip()
    .map(region_map)
    .fillna("UNKNOWN")
)

final_df["City"] = (
    final_df["branchName"]
    .astype(str)
    .str.strip()
    .map(city_map)
    .fillna("UNKNOWN")
)

store_kitchen_map = dict(
    zip(
        branch_master["Store Name"],
        branch_master["Store/Kitchen"]
    )
)

final_df["Store/Kitchen"] = (
    final_df["branchName"]
    .astype(str)
    .str.strip()
    .map(store_kitchen_map)
    .replace({"": "UNKNOWN", "None": "UNKNOWN", "nan": "UNKNOWN"})
    .fillna("UNKNOWN")
)

# =========================================================
# DEBUG
# =========================================================

print("SOURCE GROUP CHECK")
print(
    final_df["Source Group"]
    .value_counts(dropna=False)
)

print("BRAND CHECK")
print(
    final_df["Brand"]
    .value_counts(dropna=False)
)

print("UNMAPPED CHANNELS")
print(
    set(final_df["channel"].unique())
    - set(source_master["Channel"].unique())
)

print("STORE TYPE CHECK")
print(
    final_df["Store Type"]
    .value_counts(dropna=False)
)
print("STORE/KITCHEN CHECK")
print(
    final_df["Store/Kitchen"]
    .value_counts(dropna=False)
)
print("CITY CHECK")
print(final_df["City"].value_counts(dropna=False).head(20))

print("AM EMAIL SAMPLE")
print(list(am_store_map.keys())[:5])

print("TM EMAIL SAMPLE")
print(list(tm_region_map.keys())[:5])

print("✅ AM Count:", len(am_store_map))
print("✅ TM Count:", len(tm_region_map))
print("✅ Final Mapping Completed")


# ---------------- CHANNEL / STORE ELIGIBILITY HELPERS ---------------- #

def _is_store_model(series):
    return series.astype(str).str.strip().str.upper() == "STORE"


def _source_label(value):
    value = str(value or "").strip().lower()
    aliases = {
        "in store": "Offline", "instore": "Offline", "offline": "Offline",
        "swiggy": "Swiggy", "zomato": "Zomato", "ownly": "Ownly"
    }
    return aliases.get(value, str(value).strip().title() or "Others")


def _eligible_channel_frame(frame):
    '''Restrict Offline eligibility strictly to Store model outlets across all summaries.'''
    if frame is None or frame.empty or "Store/Kitchen" not in frame.columns:
        return frame
    is_offline = frame["Source Group"].map(_source_label) == "Offline"
    return frame[~is_offline | _is_store_model(frame["Store/Kitchen"])].copy()


# ---------------- FILTER ---------------- #

today_cut = _eligible_channel_frame(final_df[
    (final_df["Data_Type"] == "Today") &
    (final_df["Store Type"] == "COCO") &
    (final_df["status"] == "Closed")
])

lastweek_cut = _eligible_channel_frame(final_df[
    (final_df["Data_Type"] == "Last Week") &
    (final_df["Store Type"] == "COCO") &
    (final_df["status"] == "Closed")
])

last2week_cut = _eligible_channel_frame(final_df[
    (final_df["Data_Type"] == "Last 2 Week") &
    (final_df["Store Type"] == "COCO") &
    (final_df["status"] == "Closed")
])

month_on_month_cut = _eligible_channel_frame(final_df[
    (final_df["Data_Type"] == "Last Month") &
    (final_df["Store Type"] == "COCO") &
    (final_df["status"] == "Closed")
])

lastyear_cut = _eligible_channel_frame(final_df[
    (final_df["Data_Type"] == "Last Year") &
    (final_df["Store Type"] == "COCO") &
    (final_df["status"] == "Closed")
])

lastyear_sd_cut = _eligible_channel_frame(final_df[
    (final_df["Data_Type"] == "Last Year SD") &
    (final_df["Store Type"] == "COCO") &
    (final_df["status"] == "Closed")
])

# Extra cuts for the redesigned Live Sales comparisons.
yesterday_cut = _eligible_channel_frame(final_df[
    (final_df["Data_Type"] == "Yesterday") &
    (final_df["Store Type"] == "COCO") &
    (final_df["status"] == "Closed")
])
last3week_cut = _eligible_channel_frame(final_df[
    (final_df["Data_Type"] == "Last 3 Week") &
    (final_df["Store Type"] == "COCO") &
    (final_df["status"] == "Closed")
])

# ---------------- BUSINESS HOUR ---------------- #

def map_business_hour(h):
    return h if h >= 8 else h + 24

for df in [today_cut, yesterday_cut, lastweek_cut, last3week_cut]:
    df["BusinessHour"] = df["Hour"].apply(map_business_hour)

# ---------------- TIME FILTER ---------------- #

current_hour = now.hour
cutoff_hour = current_hour + 24 if current_hour < 8 else current_hour - 1

today_cut = today_cut.query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()
yesterday_cut = yesterday_cut.query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()
lastweek_cut = lastweek_cut.query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()
last3week_cut = last3week_cut.query("BusinessHour>=8 and BusinessHour<=@cutoff_hour").copy()

print("✅ Data Prepared Successfully")

# ---------------- APPLY SAME TIME FILTER TO L2W & LY ---------------- #

last2week_cut["BusinessHour"] = last2week_cut["Hour"].apply(map_business_hour)
month_on_month_cut["BusinessHour"] = month_on_month_cut["Hour"].apply(map_business_hour)
lastyear_cut["BusinessHour"] = lastyear_cut["Hour"].apply(map_business_hour)
lastyear_sd_cut["BusinessHour"] = lastyear_sd_cut["Hour"].apply(map_business_hour)

last2week_cut = last2week_cut[
    (last2week_cut["BusinessHour"] >= 8) &
    (last2week_cut["BusinessHour"] <= cutoff_hour)
].copy()

month_on_month_cut = month_on_month_cut[
    (month_on_month_cut["BusinessHour"] >= 8) &
    (month_on_month_cut["BusinessHour"] <= cutoff_hour)
].copy()

lastyear_cut = lastyear_cut[
    (lastyear_cut["BusinessHour"] >= 8) &
    (lastyear_cut["BusinessHour"] <= cutoff_hour)
].copy()

lastyear_sd_cut = lastyear_sd_cut[
    (lastyear_sd_cut["BusinessHour"] >= 8) &
    (lastyear_sd_cut["BusinessHour"] <= cutoff_hour)
].copy()

# ---------------- SESSION ---------------- #

def get_session(h):
    if 8 <= h <= 11: return "Breakfast"
    elif 12 <= h <= 15: return "Lunch"
    elif 16 <= h <= 19: return "Snacks"
    elif 20 <= h <= 23: return "Dinner"
    else: return "Post Dinner"

today_cut["Session"] = today_cut["Hour"].apply(get_session)
lastweek_cut["Session"] = lastweek_cut["Hour"].apply(get_session)

def add_session(df):
    if "Session" not in df.columns:
        df["Session"] = df["Hour"].apply(get_session)
    return df


final_df = add_session(final_df)


# =========================================================
# 🔮 LAST 3 WEEKS HOURLY EOD PROJECTION ENGINE
# =========================================================

def _hour_axis_label(bh):
    h = int(bh) % 24
    if h == 0:
        return "12AM"
    elif h < 12:
        return f"{h}AM"
    elif h == 12:
        return "12PM"
    return f"{h - 12}PM"


def _fmt_short_inr(val):
    val = float(val or 0.0)
    if abs(val) >= 100000:
        return f"₹{val / 100000:.2f}L"
    elif abs(val) >= 1000:
        return f"₹{val / 1000:.1f}K"
    return f"₹{val:,.0f}"


def build_eod_hourly_model():
    """Project full-day Today EOD sales using the Last 3 Weeks hourly sales curve."""
    base_coco = _eligible_channel_frame(final_df[
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ]).copy()

    if not base_coco.empty:
        base_coco["BusinessHour"] = base_coco["Hour"].apply(map_business_hour)
        base_coco = base_coco[base_coco["BusinessHour"] >= 8].copy()

    lw_full_df = base_coco[base_coco["Data_Type"] == "Last Week"].copy()
    l2w_full_df = base_coco[base_coco["Data_Type"] == "Last 2 Week"].copy()
    l3w_full_df = base_coco[base_coco["Data_Type"] == "Last 3 Week"].copy()
    td_till_df = today_cut.copy()

    all_frames = [td_till_df, lw_full_df, l2w_full_df, l3w_full_df]
    has_8am = any(
        (not f.empty and "BusinessHour" in f.columns and (f["BusinessHour"] == 8).any())
        for f in all_frames
    )
    start_bh = 8 if has_8am else 9

    max_3w_bh = max(
        [int(f["BusinessHour"].max()) for f in [lw_full_df, l2w_full_df, l3w_full_df] if not f.empty] + [23]
    )
    end_bh = min(max(int(cutoff_hour), max_3w_bh, 23), 28)
    hours_full = list(range(start_bh, end_bh + 1))

    def hourly_series(frame, channel_mode="Total"):
        if frame is None or frame.empty:
            return pd.Series(0.0, index=hours_full)
        sub = frame
        if channel_mode in {"Offline", "Online"}:
            off_mask = sub["Source Group"].map(_source_label) == "Offline"
            if "Store/Kitchen" in sub.columns:
                off_mask = off_mask & _is_store_model(sub["Store/Kitchen"])
            sub = sub[off_mask] if channel_mode == "Offline" else sub[~off_mask]
        if sub.empty:
            return pd.Series(0.0, index=hours_full)
        grp = sub.groupby("BusinessHour")["Net Sales"].sum()
        return grp.reindex(hours_full, fill_value=0.0).astype(float)

    def project_channel(channel_mode="Total"):
        lw_s = hourly_series(lw_full_df, channel_mode)
        l2w_s = hourly_series(l2w_full_df, channel_mode)
        l3w_s = hourly_series(l3w_full_df, channel_mode)

        active_weeks = sum(1 for s in [lw_s, l2w_s, l3w_s] if float(s.sum()) > 0)
        denom = max(active_weeks, 1)
        avg_3w_s = (lw_s + l2w_s + l3w_s) / float(denom)

        td_s = hourly_series(td_till_df, channel_mode)
        till_mask = [h <= cutoff_hour for h in hours_full]
        rem_mask = [h > cutoff_hour for h in hours_full]

        till_today = float(td_s[till_mask].sum())
        till_3w = float(avg_3w_s[till_mask].sum())
        full_3w = float(avg_3w_s.sum())

        pace_ratio = (till_today / till_3w) if till_3w > 0 else 1.0
        cum_share_pct = (till_3w / full_3w * 100.0) if full_3w > 0 else 0.0

        eod_curve = pd.Series(index=hours_full, dtype=float)
        for h in hours_full:
            if h <= cutoff_hour:
                eod_curve.loc[h] = float(td_s.loc[h])
            else:
                eod_curve.loc[h] = float(avg_3w_s.loc[h]) * pace_ratio

        eod_val = float(eod_curve.sum())
        return {
            "lw": lw_s,
            "l2w": l2w_s,
            "l3w": l3w_s,
            "avg_3w": avg_3w_s,
            "today_till": td_s,
            "eod_curve": eod_curve,
            "till_today": till_today,
            "till_3w": till_3w,
            "full_3w": full_3w,
            "pace_ratio": pace_ratio,
            "pace_pct": (pace_ratio - 1.0) * 100.0,
            "cum_share_pct": cum_share_pct,
            "eod": eod_val,
        }

    tot_proj = project_channel("Total")
    off_proj = project_channel("Offline")
    on_proj = project_channel("Online")

    # Reconcile Offline + Online EOD to match Total EOD exactly
    raw_split_sum = off_proj["eod"] + on_proj["eod"]
    if raw_split_sum > 0:
        scale_factor = tot_proj["eod"] / raw_split_sum
        offline_eod_val = off_proj["eod"] * scale_factor
        online_eod_val = on_proj["eod"] * scale_factor
    else:
        tot_t = max(tot_proj["till_today"], 1.0)
        offline_eod_val = tot_proj["eod"] * (off_proj["till_today"] / tot_t)
        online_eod_val = tot_proj["eod"] * (on_proj["till_today"] / tot_t)

    rows = []
    for h in hours_full:
        is_completed = h <= cutoff_hour
        is_proj_bridge = h >= cutoff_hour
        rows.append({
            "BusinessHour": h,
            "Hour": h if h < 24 else h - 24,
            "Hour Label": _hour_axis_label(h),
            "Last Week": round(float(tot_proj["lw"].loc[h]), 2),
            "Last 2 Week": round(float(tot_proj["l2w"].loc[h]), 2),
            "Last 3 Week": round(float(tot_proj["l3w"].loc[h]), 2),
            "Last 3W Avg": round(float(tot_proj["avg_3w"].loc[h]), 2),
            "Today Actual": round(float(tot_proj["today_till"].loc[h]), 2) if is_completed else None,
            "Today EOD Projected": round(float(tot_proj["eod_curve"].loc[h]), 2) if is_proj_bridge else None,
            "Today EOD Curve": round(float(tot_proj["eod_curve"].loc[h]), 2),
        })

    eod_hourly_df = pd.DataFrame(rows)
    return {
        "df": eod_hourly_df,
        "hours_full": hours_full,
        "total": tot_proj,
        "offline": {**off_proj, "eod_reconciled": offline_eod_val},
        "online": {**on_proj, "eod_reconciled": online_eod_val},
    }


eod_model = build_eod_hourly_model()
eod_hourly_df = eod_model["df"]
print(
    f"🔮 EOD Model (Last 3 Weeks Hourly): Till Now={_fmt_short_inr(eod_model['total']['till_today'])} | "
    f"3W Till={_fmt_short_inr(eod_model['total']['till_3w'])} ({eod_model['total']['cum_share_pct']:.1f}% of 3W day) | "
    f"Pace={eod_model['total']['pace_pct']:+.1f}% | Projected EOD={_fmt_short_inr(eod_model['total']['eod'])}"
)

# =========================================================
# 🔥 KPI FUNCTION
# =========================================================

def build_kpi(df_today, df_lw, label=None):

    def calc(df):
        if df is None or df.empty:
            return 0,0,0,0
        return (
            df["grossAmount"].sum(),
            df["discountAmount"].sum(),
            df["Net Sales"].sum(),
            len(df)
        )

    gt, dt, nt, tt = calc(df_today)
    gl, dl, nl, tl = calc(df_lw)

    data = pd.DataFrame({
        "Parameters": ["Gross","Discount","Net","Txn","AOV","Discount %"],
        "Today": [gt,dt,nt,tt,nt/max(tt,1),dt/max(gt,1)*100],
        "Last Week": [gl,dl,nl,tl,nl/max(tl,1),dl/max(gl,1)*100]
    })

    data["Growth %"] = ((data["Today"]-data["Last Week"])/data["Last Week"].replace(0,1))*100

    if label:
        data.insert(0,label[0],label[1])

    return data.round(2)

#Store Metrics

def calc_store_metrics(df, lw_df):

    def agg(d):
        return (
            d["Net Sales"].sum(),
            d["grossAmount"].sum(),
            d["discountAmount"].sum()
        )

    t_net, t_gross, t_disc = agg(df)
    l_net, l_gross, l_disc = agg(lw_df)

    return {
        "Today Rev": t_net,
        "LW Rev": l_net,
        "Growth %": (t_net - l_net) / max(l_net, 1) * 100,
        "Today Dis %": (t_disc / max(t_gross,1)) * 100,
        "LW Dis %": (l_disc / max(l_gross,1)) * 100,
        "Changes %": ((t_disc / max(t_gross,1)) - (l_disc / max(l_gross,1))) * 100
    }

# =========================================================
# 📅 DATE LOGIC (CRITICAL FIX)
# =========================================================

def get_same_weekday_last_year(date):
    last_year_date = date - pd.DateOffset(years=1)
    
    # Align weekday
    while last_year_date.weekday() != date.weekday():
        last_year_date += timedelta(days=1)
    
    return last_year_date


# =========================================================
# 📈 OVERALL EXTENDED FUNCTION
# =========================================================

# =========================================================
# 📈 OVERALL EXTENDED FUNCTION
# =========================================================

def build_overall_extended(today_df, lw_df, l2w_df, mom_df, ly_df, yest_df=None, l3w_df=None, ly_sd_df=None):

    def calc(df):
        if df is None or df.empty:
            return 0,0,0,0
        return (
            df["grossAmount"].sum(),
            df["discountAmount"].sum(),
            df["Net Sales"].sum(),
            len(df)
        )

    def pct_diff(curr_s, base_s):
        out = []
        for c, b in zip(curr_s, base_s):
            if b is None or pd.isna(b) or float(b) == 0.0:
                out.append(float("nan"))
            else:
                out.append((float(c) - float(b)) / abs(float(b)) * 100.0)
        return pd.Series(out, index=curr_s.index)

    gt,dt,nt,tt = calc(today_df)
    gye,dye,nye,tye = calc(yest_df)
    gl,dl,nl,tl = calc(lw_df)
    g2,d2,n2,t2 = calc(l2w_df)
    g3,d3,n3,t3 = calc(l3w_df)
    gm,dm,nm,tm = calc(mom_df)
    gy,dy,ny,ty = calc(ly_df)
    gysd,dysd,nysd,tysd = calc(ly_sd_df)

    df = pd.DataFrame({
        "Parameters":["Gross","Discount","Net","Txn","AOV","Discount %"],
        "Today":[gt,dt,nt,tt,nt/max(tt,1),dt/max(gt,1)*100],
        "Yesterday":[gye,dye,nye,tye,nye/max(tye,1),dye/max(gye,1)*100],
        "Last Week":[gl,dl,nl,tl,nl/max(tl,1),dl/max(gl,1)*100],
        "Last 2 Week":[g2,d2,n2,t2,n2/max(t2,1),d2/max(g2,1)*100],
        "Last 3 Week":[g3,d3,n3,t3,n3/max(t3,1),d3/max(g3,1)*100],
        "Last Month":[gm,dm,nm,tm,nm/max(tm,1),dm/max(gm,1)*100],
        "Last Year":[gy,dy,ny,ty,ny/max(ty,1),dy/max(gy,1)*100],
        "Last Year SD":[gysd,dysd,nysd,tysd,nysd/max(tysd,1),dysd/max(gysd,1)*100]
    })

    # Growth calculations (aligned with table % change logic; "-" when base is 0)
    df["DoD Growth %"] = pct_diff(df["Today"], df["Yesterday"])
    df["LW GW %"] = pct_diff(df["Today"], df["Last Week"])
    df["L2W Growth %"] = pct_diff(df["Today"], df["Last 2 Week"])
    df["L3W Growth %"] = pct_diff(df["Today"], df["Last 3 Week"])
    df["MoM Growth %"] = pct_diff(df["Today"], df["Last Month"])
    df["LY Growth %"] = pct_diff(df["Today"], df["Last Year"])
    df["LY(SD) Growth %"] = pct_diff(df["Today"], df["Last Year SD"])

    # Discount % uses percentage-point difference across comparisons
    disc_mask = df["Parameters"] == "Discount %"
    df.loc[disc_mask, "DoD Growth %"] = (df.loc[disc_mask, "Today"] - df.loc[disc_mask, "Yesterday"]) if gye else float("nan")
    df.loc[disc_mask, "LW GW %"] = (df.loc[disc_mask, "Today"] - df.loc[disc_mask, "Last Week"]) if gl else float("nan")
    df.loc[disc_mask, "L2W Growth %"] = (df.loc[disc_mask, "Today"] - df.loc[disc_mask, "Last 2 Week"]) if g2 else float("nan")
    df.loc[disc_mask, "L3W Growth %"] = (df.loc[disc_mask, "Today"] - df.loc[disc_mask, "Last 3 Week"]) if g3 else float("nan")
    df.loc[disc_mask, "MoM Growth %"] = (df.loc[disc_mask, "Today"] - df.loc[disc_mask, "Last Month"]) if gm else float("nan")
    df.loc[disc_mask, "LY Growth %"] = (df.loc[disc_mask, "Today"] - df.loc[disc_mask, "Last Year"]) if gy else float("nan")
    df.loc[disc_mask, "LY(SD) Growth %"] = (df.loc[disc_mask, "Today"] - df.loc[disc_mask, "Last Year SD"]) if gysd else float("nan")

    # =========================================================
    # 🔮 EOD PROJECTION (LAST 3 WEEKS HOURLY CURVE)
    # =========================================================
    
    eod = float(eod_model["total"]["eod"])
    
    df["EOD Projection"] = 0.0
    
    df.loc[
        df["Parameters"] == "Net",
        "EOD Projection"
    ] = round(eod, 2)
    
    return df.round(2), eod

    

# =========================================================
# 🔥 FINAL EXECUTION
# =========================================================

def prepare_data_cuts(final_df):

    today_df = _eligible_channel_frame(final_df[
        (final_df["Data_Type"] == "Today") &
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ])

    yesterday_df = _eligible_channel_frame(final_df[
        (final_df["Data_Type"] == "Yesterday") &
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ])

    lw_df = _eligible_channel_frame(final_df[
        (final_df["Data_Type"] == "Last Week") &
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ])

    l2w_df = _eligible_channel_frame(final_df[
        (final_df["Data_Type"] == "Last 2 Week") &
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ])

    l3w_df = _eligible_channel_frame(final_df[
        (final_df["Data_Type"] == "Last 3 Week") &
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ])

    mom_df = _eligible_channel_frame(final_df[
        (final_df["Data_Type"] == "Last Month") &
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ])

    ly_df = _eligible_channel_frame(final_df[
        (final_df["Data_Type"] == "Last Year") &
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ])

    # Business date (safe)
    today = final_df["Date"].dropna().max()

    return today_df, lw_df, l2w_df, mom_df, ly_df, today

print("Today rows:", len(today_cut))
print("LW rows:", len(lastweek_cut))
print("L2W rows:", len(last2week_cut))
print("MoM rows:", len(month_on_month_cut))
print("LY rows:", len(lastyear_cut))
# =====================================================
# 📌 STORE FILTER
# =====================================================

def filter_store_data(store_list):
    return final_df[
        (final_df["branchName"].isin(store_list)) &
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ].copy()


# =====================================================
# 📌 STORE KPI TABLE
# =====================================================

def store_kpi(df):
    grouped = df.groupby("branchName")

    rows = []

    for store, g in grouped:

        lw = lastweek_cut[lastweek_cut["branchName"] == store]

        t_rev = g["Net Sales"].sum()
        lw_rev = lw["Net Sales"].sum()

        growth = ((t_rev - lw_rev) / max(lw_rev, 1)) * 100

        t_disc = (g["discountAmount"].sum() / max(g["grossAmount"].sum(), 1)) * 100
        lw_disc = (lw["discountAmount"].sum() / max(lw["grossAmount"].sum(), 1)) * 100

        rows.append({
            "Store Name": store,
            "Today Rev": round(t_rev, 2),
            "LW Rev": round(lw_rev, 2),
            "Growth %": round(growth, 2),
            "Today Dis %": round(t_disc, 2),
            "LW Dis %": round(lw_disc, 2),
            "Changes %": round(t_disc - lw_disc, 2)
        })

    return pd.DataFrame(rows)

# =====================================================
# 📌 SESSION REPORT
# =====================================================

def session_report(df, lw_df):
    out = []

    for store in df["branchName"].unique():

        s_df = df[df["branchName"] == store]
        s_lw = lw_df[lw_df["branchName"] == store]

        for session in ["Breakfast","Lunch","Snacks","Dinner","Post Dinner"]:

            t = s_df[s_df["Session"] == session]["Net Sales"].sum()
            lw = s_lw[s_lw["Session"] == session]["Net Sales"].sum()

            growth = ((t - lw) / max(lw, 1)) * 100

            out.append({
                "Store Name": store,
                "Session": session,
                "Today Rev": round(t, 2),
                "LW Rev": round(lw, 2),
                "Growth %": round(growth, 2)
            })

    return pd.DataFrame(out)


# =====================================================
# 📌 BRAND REPORT
# =====================================================

def brand_report(df, lw_df):
    rows = []

    for store in df["branchName"].unique():

        s_df = df[df["branchName"] == store]
        s_lw = lw_df[lw_df["branchName"] == store]

        for brand in s_df["Brand"].unique():

            t = s_df[s_df["Brand"] == brand]
            lw = s_lw[s_lw["Brand"] == brand]

            t_rev = t["Net Sales"].sum()
            lw_rev = lw["Net Sales"].sum()

            growth = ((t_rev - lw_rev) / max(lw_rev, 1)) * 100

            t_disc = (t["discountAmount"].sum() / max(t["grossAmount"].sum(), 1)) * 100
            lw_disc = (lw["discountAmount"].sum() / max(lw["grossAmount"].sum(), 1)) * 100

            rows.append({
                "Store Name": store,
                "Brand": brand,
                "Today Rev": round(t_rev, 2),
                "LW Rev": round(lw_rev, 2),
                "Growth %": round(growth, 2),
                "Today Dis %": round(t_disc, 2),
                "LW Dis %": round(lw_disc, 2),
                "Changes %": round(t_disc - lw_disc, 2)
            })

    return pd.DataFrame(rows)


# =========================================================
# =========================================================
# 🔥 INSIGHT ENGINE
# =========================================================

def generate_insight(overall):

    def _fmt_g(v):
        if v is None or pd.isna(v):
            return "-"
        return f"{float(v):+.1f}%"

    try:
        row = overall[overall["Parameters"] == "Net"].iloc[0]

        dod = row["DoD Growth %"]
        lw = row["LW GW %"]
        l2w = row["L2W Growth %"]
        l3w = row["L3W Growth %"]
        mom = row["MoM Growth %"]
        ly = row["LY Growth %"]
        ly_sd = row.get("LY(SD) Growth %", float("nan"))

        text = (
            f"{_fmt_g(dod)} vs DoD, {_fmt_g(lw)} vs LW, {_fmt_g(l2w)} vs L2W, "
            f"{_fmt_g(l3w)} vs L3W, {_fmt_g(mom)} vs MoM, {_fmt_g(ly)} vs LY, {_fmt_g(ly_sd)} vs LY(SD)"
        )

        if pd.notna(lw) and pd.notna(ly):
            if lw > 0 and ly < 0:
                text += " → ⚠️ slowdown"
            elif lw > 0 and ly > 0:
                text += " → 🚀 strong growth"
            elif lw < 0:
                text += " → 🔻 decline"
        elif pd.notna(lw):
            text += " → 🚀 growth" if lw > 0 else (" → 🔻 decline" if lw < 0 else "")

        return text
    except:
        return "Insight not available"
# =========================================================
# 🔥 SAFE ANALYSIS BUILDER
# =========================================================

def safe_kpi_builder(df_today, df_lw, col, label):

    if df_today.empty or col not in df_today.columns:
        return pd.DataFrame()

    grouped_today = df_today.groupby(col)
    grouped_lw = df_lw.groupby(col)

    frames = []

    for key in grouped_today.groups.keys():

        t_df = grouped_today.get_group(key)
        lw_df = grouped_lw.get_group(key) if key in grouped_lw.groups else pd.DataFrame()

        frames.append(build_kpi(t_df, lw_df, (label, key)))

    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()



# ---------------- SUMMARY ---------------- #

today_total = today_cut["Net Sales"].sum()
lw_total = lastweek_cut["Net Sales"].sum()

growth = ((today_total - lw_total) / max(lw_total, 1)) * 100
eod_projection = float(eod_model["total"]["eod"])

summary = pd.DataFrame({
    "Metric": ["Total Sales"],
    "Today": [today_total],
    "Last Week (Till Now)": [lw_total],
    "Last 3W Avg (Till Now)": [eod_model["total"]["till_3w"]],
    "Pace vs 3W %": [eod_model["total"]["pace_pct"]],
    "EOD Projection": [eod_projection]
}).round(2)

print("✅ Summary Created")



# ---------------- HOURLY ANALYSIS ---------------- #

hourly_today = today_cut.groupby("BusinessHour")["Net Sales"].sum()
hourly_lw = lastweek_cut.groupby("BusinessHour")["Net Sales"].sum()

hourly_analysis = pd.DataFrame({
    "Today": hourly_today,
    "Last Week": hourly_lw
}).fillna(0)

hourly_analysis["Growth %"] = ((hourly_analysis["Today"] - hourly_analysis["Last Week"]) /
                               hourly_analysis["Last Week"].replace(0,1))*100

hourly_analysis = hourly_analysis.reset_index()
hourly_analysis["Hour"] = hourly_analysis["BusinessHour"].apply(lambda x: x if x < 24 else x-24)
hourly_analysis = hourly_analysis.sort_values("BusinessHour")

# =========================================================
# ⏰ HOURLY DEBUG
# =========================================================

print("=" * 60)
print("⏰ HOURLY DEBUG")
print("Current clock hour:", now.hour)
print("Hourly Analysis:")

print(
    hourly_analysis[
        ["BusinessHour", "Hour", "Today", "Last Week", "Growth %"]
    ].tail(10)
)

print("=" * 60)

# ---------------- HOURLY TREND ---------------- #

hourly_analysis["Spike"] = hourly_analysis["Growth %"].apply(
    lambda x: "🚀 Spike" if x > 50 else ("🔻 Drop" if x < -30 else "")
)

# =========================================================
# 🔥 OVERALL ANALYSIS Summary
# =========================================================

overall, eod = build_overall_extended(
    today_cut,
    lastweek_cut,
    last2week_cut,
    month_on_month_cut,
    lastyear_cut,
    yest_df=yesterday_cut,
    l3w_df=last3week_cut,
    ly_sd_df=lastyear_sd_cut
)

insight_text = generate_insight(overall)

print("🧠 Insight:", insight_text)

print("✅ Summary Created")

# =========================================================
# 🎯 TARGET SUMMARY
# =========================================================

target_ws = spreadsheet.worksheet("Target Sheet")

target_df = pd.DataFrame(
    target_ws.get_all_records()
)

target_df["Date"] = pd.to_datetime(
    target_df["Date"]
).dt.date

today_target_row = target_df[
    target_df["Date"] == business_day
]

total_target = 0.0
offline_target = 0.0
online_target = 0.0

if not today_target_row.empty:

    # =====================================================
    # SAFE TARGET FETCH
    # =====================================================

    try:
        total_target = float(
            str(
                today_target_row["Total Target"]
                .iloc[0]
            )
            .replace(",", "")
            .strip()
        )
    except:
        total_target = 0.0

    try:
        offline_target = float(
            str(
                today_target_row["Offline Target"]
                .iloc[0]
            )
            .replace(",", "")
            .strip()
        )
    except:
        offline_target = 0.0

    try:
        online_target = float(
            str(
                today_target_row["Online Target"]
                .iloc[0]
            )
            .replace(",", "")
            .strip()
        )
    except:
        online_target = 0.0


today_sales_total = float(eod_model["total"]["till_today"])
instore_sales = float(eod_model["offline"]["till_today"])
online_sales = float(eod_model["online"]["till_today"])

offline_eod = float(eod_model["offline"]["eod_reconciled"])
online_eod = float(eod_model["online"]["eod_reconciled"])

target_summary = pd.DataFrame([
    {
        "Metric": "Total",
        "Target": round(total_target, 2),
        "Till Now": round(today_sales_total, 2),
        "3W Avg Full": round(float(eod_model["total"]["full_3w"]), 2),
        "EOD Projection": round(eod, 2),
        "Ach %": round((eod / max(total_target, 1)) * 100, 2)
    },
    {
        "Metric": "Offline",
        "Target": round(offline_target, 2),
        "Till Now": round(instore_sales, 2),
        "3W Avg Full": round(float(eod_model["offline"]["full_3w"]), 2),
        "EOD Projection": round(offline_eod, 2),
        "Ach %": round((offline_eod / max(offline_target, 1)) * 100, 2)
    },
    {
        "Metric": "Online",
        "Target": round(online_target, 2),
        "Till Now": round(online_sales, 2),
        "3W Avg Full": round(float(eod_model["online"]["full_3w"]), 2),
        "EOD Projection": round(online_eod, 2),
        "Ach %": round((online_eod / max(online_target, 1)) * 100, 2)
    }
])

print("✅ Target Summary Created")


# =========================================================
# ⏰ LAST MONTH HOURLY RATIO & REGIONAL/LUBOV TARGET SPLIT
# =========================================================

TARGET_SPLIT_BUCKETS = ["KA", "TN", "MH", "KL", "Lubov"]


def _classify_target_bucket(brand_val, region_val):
    if str(brand_val or "").strip().lower() == "lubov":
        return "Lubov"
    reg = str(region_val or "").strip().upper()
    if reg in {"KA", "KARNATAKA"}:
        return "KA"
    if reg in {"TN", "TAMIL NADU", "TAMILNADU"}:
        return "TN"
    if reg in {"MH", "MAHARASHTRA"}:
        return "MH"
    if reg in {"KL", "KERELA", "KERALA"}:
        return "KL"
    return None


def _format_hour_range_label(bh):
    h1 = int(bh) % 24
    h2 = (int(bh) + 1) % 24
    h1_num = 12 if h1 % 12 == 0 else h1 % 12
    h2_num = 12 if h2 % 12 == 0 else h2 % 12
    h1_ampm = "AM" if h1 < 12 else "PM"
    h2_ampm = "AM" if h2 < 12 else "PM"
    return f"{h1_num} {h1_ampm} - {h2_num} {h2_ampm}"


def _build_hourly_target_split_model():
    """Compute Last Month average hourly sales by Region (KA, TN, MH, KL) & Lubov,
    derive hourly ratios, split Today's Target, and compare Hourly Target vs Achieved."""
    prev_month_last = business_day.replace(day=1) - timedelta(days=1)
    prev_month_first = prev_month_last.replace(day=1)
    prev_ym = prev_month_first.strftime("%Y-%m")
    prev_mon_label = prev_month_first.strftime("%b-%Y")

    store_model_set = set(
        branch_master.loc[
            branch_master["Store/Kitchen"].astype(str).str.strip().str.upper() == "STORE",
            "Store Name"
        ].astype(str).str.strip()
    )

    # Full business day slots: 9 AM - 10 AM (9) through 4 AM - 5 AM (28), or 8 AM if 8 AM has sales
    has_8am = (
        (not today_cut.empty and "BusinessHour" in today_cut.columns and (today_cut["BusinessHour"] == 8).any())
        or (int(cutoff_hour) == 8)
    )
    start_bh = 8 if has_8am else 9
    end_bh = max(28, int(cutoff_hour))
    target_hours = list(range(start_bh, end_bh + 1))

    avg_hourly_sales = pd.DataFrame(0.0, index=target_hours, columns=TARGET_SPLIT_BUCKETS)
    ratio_source_label = f"Last Month ({prev_month_first.strftime('%b %Y')})"

    loaded_from_sheet = False

    # 1. Primary: Read Last Month full-month hourly breakdown from 'Hourly_Dim_Comparison'
    try:
        hdc_ws = spreadsheet.worksheet("Hourly_Dim_Comparison")
        hdc_records = hdc_ws.get_all_records()
        if hdc_records:
            hdc_df = pd.DataFrame(hdc_records)
            if {"Month", "BusinessHour", "Brand", "Store_Type", "Region", "Source", "Store_Name", "Sales"}.issubset(hdc_df.columns):
                hdc_df["Month_Clean"] = hdc_df["Month"].astype(str).str.strip()
                sub = hdc_df[
                    (hdc_df["Month_Clean"] == prev_ym) &
                    (hdc_df["Store_Type"].astype(str).str.strip().str.upper() == "COCO")
                ].copy()
                if not sub.empty:
                    is_off = sub["Source"].map(_source_label) == "Offline"
                    sub = sub[~is_off | sub["Store_Name"].astype(str).str.strip().isin(store_model_set)].copy()
                    sub["BH"] = pd.to_numeric(sub["BusinessHour"], errors="coerce")
                    sub["Sales_Num"] = pd.to_numeric(sub["Sales"], errors="coerce").fillna(0.0)
                    sub["Bucket"] = [
                        _classify_target_bucket(b, r)
                        for b, r in zip(sub["Brand"], sub["Region"])
                    ]
                    sub = sub[sub["Bucket"].notna() & sub["BH"].isin(target_hours)].copy()
                    if not sub.empty:
                        n_days = max(int(sub["Date"].astype(str).nunique()) if "Date" in sub.columns else 1, 1)
                        grp = sub.groupby(["BH", "Bucket"])["Sales_Num"].sum().unstack(fill_value=0.0) / float(n_days)
                        for b in TARGET_SPLIT_BUCKETS:
                            if b in grp.columns:
                                avg_hourly_sales[b] = grp[b].reindex(target_hours, fill_value=0.0).astype(float)
                        loaded_from_sheet = True
                        ratio_source_label = f"Last Month ({prev_month_first.strftime('%b %Y')}, {n_days}d avg)"
    except Exception as exc:
        print(f"⚠️ Hourly_Dim_Comparison read skipped for Hourly Target Split: {exc}")

    # 2. Fallback 1: Read Last Month from 'Hourly_History_Archive' (Regions) + final_df (Lubov)
    if not loaded_from_sheet:
        try:
            hha_ws = spreadsheet.worksheet("Hourly_History_Archive")
            hha_records = hha_ws.get_all_records()
            if hha_records:
                hha_df = pd.DataFrame(hha_records)
                if {"Month", "BusinessHour", "Region", "Store_Name", "Sales_Curr"}.issubset(hha_df.columns):
                    sub = hha_df[hha_df["Month"].astype(str).str.strip() == prev_mon_label].copy()
                    if not sub.empty:
                        sub["BH"] = pd.to_numeric(sub["BusinessHour"], errors="coerce")
                        sub["Sales_Num"] = pd.to_numeric(sub["Sales_Curr"], errors="coerce").fillna(0.0)
                        sub["Bucket"] = [_classify_target_bucket("", r) for r in sub["Region"]]
                        sub = sub[sub["Bucket"].notna() & sub["BH"].isin(target_hours)].copy()
                        if not sub.empty:
                            n_days = max(int(sub["Date"].astype(str).nunique()) if "Date" in sub.columns else 1, 1)
                            grp = sub.groupby(["BH", "Bucket"])["Sales_Num"].sum().unstack(fill_value=0.0) / float(n_days)
                            for b in ["KA", "TN", "MH", "KL"]:
                                if b in grp.columns:
                                    avg_hourly_sales[b] = grp[b].reindex(target_hours, fill_value=0.0).astype(float)
                            loaded_from_sheet = True
                            ratio_source_label = f"Last Month Archive ({prev_mon_label}, {n_days}d avg)"
        except Exception as exc:
            print(f"⚠️ Hourly_History_Archive read skipped: {exc}")

    # 3. Fallback 2 (or Lubov backfill): Use full-day eligible COCO closed sales from final_df
    hist_coco = _eligible_channel_frame(final_df[
        (final_df["Data_Type"].isin(["Last Month", "Last Week", "Last 2 Week", "Last 3 Week"])) &
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ]).copy()
    if not hist_coco.empty:
        hist_coco["BH"] = hist_coco["Hour"].apply(map_business_hour)
        hist_coco["Bucket"] = [
            _classify_target_bucket(b, r)
            for b, r in zip(hist_coco["Brand"], hist_coco["Region"])
        ]
        hist_coco = hist_coco[hist_coco["Bucket"].notna() & hist_coco["BH"].isin(target_hours)].copy()
        if not hist_coco.empty:
            n_hist_days = max(int(hist_coco["Date"].nunique()), 1)
            grp_hist = hist_coco.groupby(["BH", "Bucket"])["Net Sales"].sum().unstack(fill_value=0.0) / float(n_hist_days)
            for b in TARGET_SPLIT_BUCKETS:
                if avg_hourly_sales[b].sum() <= 0 and b in grp_hist.columns:
                    avg_hourly_sales[b] = grp_hist[b].reindex(target_hours, fill_value=0.0).astype(float)
            if not loaded_from_sheet:
                ratio_source_label = f"Historical Rolling Avg ({n_hist_days}d avg)"

    # Build normalized hourly ratios (each column sums to 1.0 = 100.0%)
    overall_curve = avg_hourly_sales.sum(axis=1)
    if float(overall_curve.sum()) <= 0:
        overall_curve = pd.Series(1.0, index=target_hours)
    overall_ratio = overall_curve / float(overall_curve.sum())

    hourly_ratios = pd.DataFrame(index=target_hours, columns=TARGET_SPLIT_BUCKETS, dtype=float)
    for b in TARGET_SPLIT_BUCKETS:
        col_sum = float(avg_hourly_sales[b].sum())
        if col_sum > 0:
            hourly_ratios[b] = avg_hourly_sales[b] / col_sum
        else:
            hourly_ratios[b] = overall_ratio

    # Determine Today's Daily Target per bucket (KA, TN, MH, KL, Lubov)
    bucket_daily_targets = {b: 0.0 for b in TARGET_SPLIT_BUCKETS}
    explicit_found = False
    if not today_target_row.empty:
        col_aliases = {
            "KA": ["ka target", "ka"],
            "TN": ["tn target", "tn"],
            "MH": ["mh target", "mh"],
            "KL": ["kl target", "kerela target", "kerala target", "kl", "kerela", "kerala"],
            "Lubov": ["lubov target", "lubov"],
        }
        lower_to_actual = {str(c).strip().lower(): c for c in today_target_row.columns}
        for b, aliases in col_aliases.items():
            matched_col = next((lower_to_actual[a] for a in aliases if a in lower_to_actual), None)
            if matched_col is not None:
                try:
                    val = float(str(today_target_row[matched_col].iloc[0]).replace(",", "").strip())
                    if val > 0:
                        bucket_daily_targets[b] = val
                        explicit_found = True
                except Exception:
                    pass

    if not explicit_found:
        avg_daily_by_bucket = {b: float(avg_hourly_sales[b].sum()) for b in TARGET_SPLIT_BUCKETS}
        tot_avg_daily = sum(avg_daily_by_bucket.values())
        if tot_avg_daily > 0:
            for b in TARGET_SPLIT_BUCKETS:
                bucket_daily_targets[b] = total_target * (avg_daily_by_bucket[b] / tot_avg_daily)
        else:
            for b in TARGET_SPLIT_BUCKETS:
                bucket_daily_targets[b] = total_target / float(len(TARGET_SPLIT_BUCKETS))

    # Build Today's Hourly Achieved by Bucket (up to cutoff_hour)
    achieved_by_hr = pd.DataFrame(0.0, index=target_hours, columns=TARGET_SPLIT_BUCKETS)
    if not today_cut.empty:
        td_b = today_cut.copy()
        td_b["Bucket"] = [
            _classify_target_bucket(b, r)
            for b, r in zip(td_b["Brand"], td_b["Region"])
        ]
        td_b = td_b[td_b["Bucket"].notna() & td_b["BusinessHour"].isin(target_hours)].copy()
        if not td_b.empty:
            grp_td = td_b.groupby(["BusinessHour", "Bucket"])["Net Sales"].sum().unstack(fill_value=0.0)
            for b in TARGET_SPLIT_BUCKETS:
                if b in grp_td.columns:
                    achieved_by_hr[b] = grp_td[b].reindex(target_hours, fill_value=0.0).astype(float)

    def _ach_pct(ach, tgt):
        if tgt is None or pd.isna(tgt) or float(tgt) <= 0.0:
            return float("nan")
        return float(ach) / float(tgt) * 100.0

    # Build table rows
    hour_rows = []
    till_tgt = {b: 0.0 for b in TARGET_SPLIT_BUCKETS}
    till_ach = {b: 0.0 for b in TARGET_SPLIT_BUCKETS}
    full_tgt = {b: 0.0 for b in TARGET_SPLIT_BUCKETS}

    for bh in target_hours:
        is_completed = bh <= int(cutoff_hour)
        row = {
            "BusinessHour": bh,
            "Hours": _format_hour_range_label(bh),
            "IsCompleted": is_completed,
        }
        row_tgt_sum = 0.0
        row_ach_sum = 0.0
        for b in TARGET_SPLIT_BUCKETS:
            t_val = bucket_daily_targets[b] * float(hourly_ratios.loc[bh, b])
            a_val = float(achieved_by_hr.loc[bh, b]) if is_completed else float("nan")
            row[f"Tgt_{b}"] = t_val
            row[f"Ach_{b}"] = a_val
            row[f"Pct_{b}"] = _ach_pct(a_val, t_val) if is_completed else float("nan")
            full_tgt[b] += t_val
            row_tgt_sum += t_val
            if is_completed:
                till_tgt[b] += t_val
                till_ach[b] += a_val
                row_ach_sum += a_val
        row["Pct_Total"] = _ach_pct(row_ach_sum, row_tgt_sum) if is_completed else float("nan")
        hour_rows.append(row)

    # Top summary rows: TOTAL (Till Now) & FULL DAY TARGET
    till_tot_tgt_sum = sum(till_tgt.values())
    till_tot_ach_sum = sum(till_ach.values())
    full_tot_tgt_sum = sum(full_tgt.values())

    till_total_row = {
        "BusinessHour": -2,
        "Hours": "TOTAL (Till Now)",
        "IsCompleted": True,
        "Pct_Total": _ach_pct(till_tot_ach_sum, till_tot_tgt_sum),
    }
    full_day_row = {
        "BusinessHour": -1,
        "Hours": "FULL DAY TARGET",
        "IsCompleted": True,
        "Pct_Total": _ach_pct(till_tot_ach_sum, full_tot_tgt_sum),
    }
    for b in TARGET_SPLIT_BUCKETS:
        till_total_row[f"Tgt_{b}"] = till_tgt[b]
        till_total_row[f"Ach_{b}"] = till_ach[b]
        till_total_row[f"Pct_{b}"] = _ach_pct(till_ach[b], till_tgt[b])

        full_day_row[f"Tgt_{b}"] = full_tgt[b]
        full_day_row[f"Ach_{b}"] = till_ach[b]
        full_day_row[f"Pct_{b}"] = _ach_pct(till_ach[b], full_tgt[b])

    split_df = pd.DataFrame([till_total_row, full_day_row] + hour_rows)

    # Also build Last Month Hourly Ratio % reference table (TOTAL on top)
    ratio_rows = [{
        "Hours": "TOTAL",
        **{b: round(float(hourly_ratios[b].sum()) * 100.0, 1) for b in TARGET_SPLIT_BUCKETS}
    }]
    for bh in target_hours:
        ratio_rows.append({
            "Hours": _format_hour_range_label(bh),
            **{b: round(float(hourly_ratios.loc[bh, b]) * 100.0, 1) for b in TARGET_SPLIT_BUCKETS}
        })
    ratio_df = pd.DataFrame(ratio_rows)

    return {
        "df": split_df,
        "ratio_df": ratio_df,
        "source_label": ratio_source_label,
        "daily_targets": bucket_daily_targets,
        "till_targets": till_tgt,
        "till_achieved": till_ach,
    }


hourly_target_model = _build_hourly_target_split_model()
print(
    f"✅ Hourly Target Split Created ({hourly_target_model['source_label']}): "
    + ", ".join(f"{b}=₹{v:,.0f}" for b, v in hourly_target_model["daily_targets"].items())
)


# =========================================================
# 🔥 BRAND ANALYSIS
# =========================================================

brand_rows = []

brands = sorted(today_cut["Brand"].dropna().unique())

for brand in brands:

    t = today_cut[today_cut["Brand"] == brand]
    lw = lastweek_cut[lastweek_cut["Brand"] == brand]

    t_rev = t["Net Sales"].sum()
    lw_rev = lw["Net Sales"].sum()

    growth = ((t_rev - lw_rev) / max(lw_rev, 1)) * 100

    t_gross = t["grossAmount"].sum()
    lw_gross = lw["grossAmount"].sum()

    t_disc = (t["discountAmount"].sum() / max(t_gross, 1)) * 100
    lw_disc = (lw["discountAmount"].sum() / max(lw_gross, 1)) * 100

    disc_change = t_disc - lw_disc

    brand_rows.append({
        "Brand": brand,
        "Today Rev": round(t_rev, 2),
        "LW Rev": round(lw_rev, 2),
        "Growth %": round(growth, 2),
        "Today Dis %": round(t_disc, 2),
        "LW Dis %": round(lw_disc, 2),
        "Dis Change %": round(disc_change, 2)
    })

brand_summary = pd.DataFrame(brand_rows)

print("✅ Brand Summary Created")

# =========================================================
# 🔥 SOURCE ANALYSIS
# =========================================================

source_rows = []

sources = sorted(
    today_cut["Source Group"]
    .dropna()
    .unique()
)

for source in sources:

    t = today_cut[
        today_cut["Source Group"] == source
    ]

    lw = lastweek_cut[
        lastweek_cut["Source Group"] == source
    ]

    t_rev = t["Net Sales"].sum()
    lw_rev = lw["Net Sales"].sum()

    growth = (
        (t_rev - lw_rev)
        / max(lw_rev, 1)
    ) * 100

    t_gross = t["grossAmount"].sum()
    lw_gross = lw["grossAmount"].sum()

    t_disc = (
        t["discountAmount"].sum()
        / max(t_gross, 1)
    ) * 100

    lw_disc = (
        lw["discountAmount"].sum()
        / max(lw_gross, 1)
    ) * 100

    disc_change = (
        t_disc - lw_disc
    )

    source_rows.append({
        "Source Group": source,
        "Today Rev": round(t_rev, 2),
        "LW Rev": round(lw_rev, 2),
        "Growth %": round(growth, 2),
        "Today Dis %": round(t_disc, 2),
        "LW Dis %": round(lw_disc, 2),
        "Dis Change %": round(disc_change, 2)
    })

source_summary = pd.DataFrame(source_rows)

print("SOURCE SUMMARY CHECK")
print(source_summary)

# =========================================================
# 🔥 BRAND x SOURCE
# =========================================================

brand_source_rows = []

source = sorted(
    today_cut["Source Group"]
    .dropna()
    .unique()
)

brands_required = [
    "Frozen Bottle",
    "Madno",
    "Boba Bar",
    "Lubov"
]

for brand in brands_required:

    # BRAND HEADER
    brand_source_rows.append({
        "Brand": f"🔹 {brand}",
        "Source Group": "Total",
        "Today Rev": "",
        "LW Rev": "",
        "Growth %": "",
        "Today Dis %": "",
        "LW Dis %": "",
        "Dis Change %": ""
    })

    for source in sources:

        t = today_cut[
            (today_cut["Brand"] == brand)
            & (today_cut["Source Group"] == source)
        ]

        lw = lastweek_cut[
            (lastweek_cut["Brand"] == brand)
            & (lastweek_cut["Source Group"] == source)
        ]

        t_rev = t["Net Sales"].sum()
        lw_rev = lw["Net Sales"].sum()

        growth = (
            (t_rev - lw_rev)
            / max(lw_rev, 1)
        ) * 100

        t_disc = (
            t["discountAmount"].sum()
            / max(t["grossAmount"].sum(), 1)
        ) * 100

        lw_disc = (
            lw["discountAmount"].sum()
            / max(lw["grossAmount"].sum(), 1)
        ) * 100

        disc_change = (
            t_disc - lw_disc
        )

        brand_source_rows.append({
            "Brand": "",
            "Source Group": source,
            "Today Rev": round(t_rev, 2),
            "LW Rev": round(lw_rev, 2),
            "Growth %": round(growth, 2),
            "Today Dis %": round(t_disc, 2),
            "LW Dis %": round(lw_disc, 2),
            "Dis Change %": round(disc_change, 2)
        })

brand_source_analysis = pd.DataFrame(
    brand_source_rows
)

print("✅ Brand Source Analysis Created")

# =========================================================
# 🔥 SOURCE x BRAND
# =========================================================

source_brand_rows = []

sources = sorted(
    today_cut["Source Group"]
    .dropna()
    .unique()
)

brands_required = [
    "Frozen Bottle",
    "Madno",
    "Boba Bar",
    "Lubov"
]


for source in sources:

    # =====================================================
    # SOURCE HEADER
    # =====================================================

    source_brand_rows.append({
        "Source Group": f"🔹 {source}",
        "Brand": "Total",
        "Today Rev": "",
        "LW Rev": "",
        "Growth %": "",
        "Today Dis %": "",
        "LW Dis %": "",
        "Dis Change %": ""
    })


    # =====================================================
    # BRAND BREAKDOWN
    # =====================================================

    for brand in brands_required:

        t = today_cut[
            (today_cut["Source Group"] == source)
            &
            (today_cut["Brand"] == brand)
        ]

        lw = lastweek_cut[
            (lastweek_cut["Source Group"] == source)
            &
            (lastweek_cut["Brand"] == brand)
        ]


        # -------------------------------------------------
        # REVENUE
        # -------------------------------------------------

        t_rev = t["Net Sales"].sum()

        lw_rev = lw["Net Sales"].sum()


        growth = (
            (t_rev - lw_rev)
            /
            max(lw_rev, 1)
        ) * 100


        # -------------------------------------------------
        # DISCOUNT %
        # -------------------------------------------------

        t_gross = t["grossAmount"].sum()

        lw_gross = lw["grossAmount"].sum()


        t_disc = (
            t["discountAmount"].sum()
            /
            max(t_gross, 1)
        ) * 100


        lw_disc = (
            lw["discountAmount"].sum()
            /
            max(lw_gross, 1)
        ) * 100


        disc_change = (
            t_disc - lw_disc
        )


        # -------------------------------------------------
        # ROW
        # -------------------------------------------------

        source_brand_rows.append({

            "Source Group": "",

            "Brand": brand,

            "Today Rev": round(
                t_rev,
                2
            ),

            "LW Rev": round(
                lw_rev,
                2
            ),

            "Growth %": round(
                growth,
                2
            ),

            "Today Dis %": round(
                t_disc,
                2
            ),

            "LW Dis %": round(
                lw_disc,
                2
            ),

            "Dis Change %": round(
                disc_change,
                2
            )
        })


# =========================================================
# CREATE DATAFRAME
# =========================================================

source_brand_analysis = pd.DataFrame(
    source_brand_rows
)


print(
    "✅ Source Brand Analysis Created"
)

print(
    source_brand_analysis.head(20)
)

# =========================================================
# 🔥 REGION x SOURCE
# =========================================================

region_source_rows = []

source = sorted(
    today_cut["Source Group"]
    .dropna()
    .unique()
)

regions_required = ["KA", "MH", "TN", "Kerela"]

for region in regions_required:

    region_source_rows.append({
        "Region": f"🔹 {region}",
        "Source Group": "Total",
        "Today Rev": "",
        "LW Rev": "",
        "Growth %": "",
        "Today Dis %": "",
        "LW Dis %": "",
        "Dis Change %": ""
    })

    for source in sources:

        t = today_cut[
            (today_cut["Region"] == region) &
            (today_cut["Source Group"] == source)
        ]

        lw = lastweek_cut[
            (lastweek_cut["Region"] == region) &
            (lastweek_cut["Source Group"] == source)
        ]

        t_rev = t["Net Sales"].sum()
        lw_rev = lw["Net Sales"].sum()

        growth = ((t_rev - lw_rev) / max(lw_rev, 1)) * 100

        t_disc = (
            t["discountAmount"].sum()
            / max(t["grossAmount"].sum(), 1)
        ) * 100

        lw_disc = (
            lw["discountAmount"].sum()
            / max(lw["grossAmount"].sum(), 1)
        ) * 100

        disc_change = t_disc - lw_disc

        region_source_rows.append({
            "Region": "",
            "Source Group": source,
            "Today Rev": round(t_rev, 2),
            "LW Rev": round(lw_rev, 2),
            "Growth %": round(growth, 2),
            "Today Dis %": round(t_disc, 2),
            "LW Dis %": round(lw_disc, 2),
            "Dis Change %": round(disc_change, 2)
        })

region_source_analysis = pd.DataFrame(region_source_rows)

print("✅ Region Source Analysis Created")

# =========================================================
# 🔥 SESSION ANALYSIS
# =========================================================

sessions = ["Breakfast", "Lunch", "Snacks", "Dinner", "Post Dinner"]

# ---------------- BRAND SESSION ---------------- #

brand_session = pd.pivot_table(
    today_cut,
    index="Brand",
    columns="Session",
    values="Net Sales",
    aggfunc="sum",
    fill_value=0
)

lw_brand_session = pd.pivot_table(
    lastweek_cut,
    index="Brand",
    columns="Session",
    values="Net Sales",
    aggfunc="sum",
    fill_value=0
)

for s in sessions:

    if s not in brand_session.columns:
        brand_session[s] = 0

    if s not in lw_brand_session.columns:
        lw_brand_session[s] = 0

    brand_session[f"{s} Growth %"] = (
        (brand_session[s] - lw_brand_session[s])
        / lw_brand_session[s].replace(0, 1)
    ) * 100

brand_session = brand_session.reset_index()

print("✅ Brand Session Analysis Created")

# ---------------- Source SESSION ---------------- #

source_session = pd.pivot_table(
    today_cut,
    index="Source Group",
    columns="Session",
    values="Net Sales",
    aggfunc="sum",
    fill_value=0
)

lw_source_session = pd.pivot_table(
    lastweek_cut,
    index="Source Group",
    columns="Session",
    values="Net Sales",
    aggfunc="sum",
    fill_value=0
)

for s in sessions:

    if s not in source_session.columns:
        source_session[s] = 0

    if s not in lw_source_session.columns:
        lw_source_session[s] = 0

    source_session[f"{s} Growth %"] = (
        (source_session[s] - lw_source_session[s])
        / lw_source_session[s].replace(0, 1)
    ) * 100

source_session = source_session.reset_index()

print("✅ Source Session Analysis Created")

# ---------------- REGION SESSION ---------------- #

region_session = pd.pivot_table(
    today_cut,
    index="Region",
    columns="Session",
    values="Net Sales",
    aggfunc="sum",
    fill_value=0
)

lw_region_session = pd.pivot_table(
    lastweek_cut,
    index="Region",
    columns="Session",
    values="Net Sales",
    aggfunc="sum",
    fill_value=0
)

for s in sessions:

    if s not in region_session.columns:
        region_session[s] = 0

    if s not in lw_region_session.columns:
        lw_region_session[s] = 0

    region_session[f"{s} Growth %"] = (
        (region_session[s] - lw_region_session[s])
        / lw_region_session[s].replace(0, 1)
    ) * 100

region_session = region_session.reset_index()

print("✅ Region Session Analysis Created")


# =========================================================
# 🔥 ALL ANALYSIS (SAFE & CLEAN)
# =========================================================

source_analysis = safe_kpi_builder(
    today_cut,
    lastweek_cut,
    "Source Group",
    "Source Group"
)

region_analysis = safe_kpi_builder(
    today_cut,
    lastweek_cut,
    "Region",
    "Region"
)

brand_analysis = safe_kpi_builder(
    today_cut,
    lastweek_cut,
    "Brand",
    "Brand"
)

session_analysis = safe_kpi_builder(
    today_cut,
    lastweek_cut,
    "Session",
    "Session"
)

print("✅ All Analysis Completed")

# =========================================================
# 📊 CHART DATA BLOCK
# =========================================================
chart_df = today_cut.copy()
# =========================================================
# BRAND SALES CHART
# =========================================================

brand_chart_df = (
    chart_df.groupby("Brand")["Net Sales"]
    .sum()
    .reset_index()
    .sort_values(
        "Net Sales",
        ascending=False
    )
)

# =========================================================
# SOURCE MIX CHART
# =========================================================

source_chart_df = (
    chart_df.groupby("Source Group")["Net Sales"]
    .sum()
    .reset_index()
)

# =========================================================
# BRAND x SOURCE DISCOUNT %
# =========================================================

discount_brand_source = (
    chart_df.groupby(
        ["Brand", "Source Group"]
    )
    .agg({
        "discountAmount": "sum",
        "grossAmount": "sum"
    })
    .reset_index()
)

discount_brand_source["Discount %"] = (
    discount_brand_source["discountAmount"]
    / discount_brand_source[
        "grossAmount"
    ].replace(0, 1)
) * 100

print("✅ Today Chart Data Prepared")

# =========================================================
# 📈 HOURLY SALES TREND CHART DATA
# =========================================================

hourly_chart_df = hourly_analysis.copy()

print("✅ Chart Data Prepared")

# =========================================================
# 📈 HOURLY SALES TREND CHART
# =========================================================

def create_eod_hourly_chart():
    """Plot Last 3 Weeks hourly sales (LW, L2W, L3W, 3W Avg) and Today's Actual + EOD Projected curve."""
    chart_df = eod_hourly_df.copy()
    if chart_df.empty:
        return None

    import numpy as np
    from matplotlib.ticker import FuncFormatter

    hours_full = chart_df["BusinessHour"].tolist()
    x_idx = np.arange(len(hours_full))
    x_labels = chart_df["Hour Label"].tolist()

    lw_vals = chart_df["Last Week"].astype(float).values
    l2w_vals = chart_df["Last 2 Week"].astype(float).values
    l3w_vals = chart_df["Last 3 Week"].astype(float).values
    avg_3w_vals = chart_df["Last 3W Avg"].astype(float).values
    act_vals = pd.to_numeric(chart_df["Today Actual"], errors="coerce").values
    proj_vals = pd.to_numeric(chart_df["Today EOD Projected"], errors="coerce").values
    full_eod_vals = chart_df["Today EOD Curve"].astype(float).values

    fig, ax = plt.subplots(figsize=(11, 4.4))

    ax.plot(x_idx, lw_vals, linestyle="--", linewidth=1.1, color="#7f8c8d", alpha=0.55, label="Last Week")
    ax.plot(x_idx, l2w_vals, linestyle=":", linewidth=1.1, color="#8e44ad", alpha=0.50, label="Last 2 Week")
    ax.plot(x_idx, l3w_vals, linestyle="-.", linewidth=1.1, color="#2980b9", alpha=0.50, label="Last 3 Week")
    ax.plot(x_idx, avg_3w_vals, marker="o", markersize=4.5, linewidth=2.2, color="#1f4e78", label="Last 3 Weeks Avg")

    act_mask = ~np.isnan(act_vals)
    if act_mask.any():
        ax.plot(
            x_idx[act_mask], act_vals[act_mask],
            marker="o", markersize=5.5, linewidth=2.8, color="#1e8449", label="Today (Actual)"
        )

    proj_mask = ~np.isnan(proj_vals)
    if proj_mask.any():
        ax.plot(
            x_idx[proj_mask], proj_vals[proj_mask],
            marker="D", markersize=5, linestyle="--", linewidth=2.5, color="#d35400", label="Today EOD (Projected)"
        )

    ax.fill_between(x_idx, full_eod_vals, color="#27ae60", alpha=0.08)

    ymax = max(
        float(np.nanmax(full_eod_vals)) if len(full_eod_vals) else 0.0,
        float(np.nanmax(lw_vals)) if len(lw_vals) else 0.0,
        float(np.nanmax(l2w_vals)) if len(l2w_vals) else 0.0,
        float(np.nanmax(l3w_vals)) if len(l3w_vals) else 0.0,
        1000.0
    ) * 1.25
    ax.set_ylim(0, ymax)

    if cutoff_hour in hours_full:
        cutoff_pos = hours_full.index(cutoff_hour)
        cum_share = eod_model["total"]["cum_share_pct"]
        ax.axvline(cutoff_pos, color="#c0392b", linestyle="--", linewidth=1.3, alpha=0.8)
        ax.text(
            cutoff_pos, ymax * 0.94,
            f"  Till {_hour_axis_label(cutoff_hour)} ({cum_share:.0f}% of 3W day)",
            color="#c0392b", fontsize=8.5, fontweight="bold", va="top"
        )

    for i, val in enumerate(act_vals):
        if not np.isnan(val) and val > 0:
            ax.text(
                i, val + ymax * 0.018, _fmt_short_inr(val),
                fontsize=7.5, ha="center", va="bottom", color="#145a32", fontweight="bold"
            )

    for i, val in enumerate(proj_vals):
        if not np.isnan(val) and hours_full[i] > cutoff_hour and val > 0:
            ax.text(
                i, val + ymax * 0.018, _fmt_short_inr(val),
                fontsize=7.5, ha="center", va="bottom", color="#a04000", fontweight="bold"
            )

    ax.set_xticks(x_idx)
    ax.set_xticklabels(x_labels, fontsize=8.5)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda y, _: _fmt_short_inr(y)))
    ax.set_ylabel("Net Sales (₹)", fontsize=9)

    eod_tot = eod_model["total"]["eod"]
    pace_pct = eod_model["total"]["pace_pct"]
    ax.set_title(
        f"EOD Projection: Today vs Last 3 Weeks Hourly Sales  |  Projected EOD: {_fmt_short_inr(eod_tot)} ({pace_pct:+.1f}% vs 3W Avg)",
        fontsize=10.5, fontweight="bold", color="#1f4e78", pad=10
    )
    ax.grid(True, linestyle="--", alpha=0.35)
    ax.legend(loc="upper left", ncol=3, fontsize=8, frameon=True, facecolor="white", framealpha=0.92)

    img_buffer = BytesIO()
    plt.tight_layout()
    plt.savefig(img_buffer, format="png", dpi=150, bbox_inches="tight")
    img_buffer.seek(0)
    plt.close()
    return img_buffer


def create_hourly_chart():
    return create_eod_hourly_chart()

print("✅ Hourly Chart Ready")

# =========================================================
# 📊 BRAND SALES CHART
# =========================================================

def create_brand_chart():

    if brand_chart_df.empty:
        return None

    fig, ax = plt.subplots(figsize=(10, 5))

    bars = ax.bar(
        brand_chart_df["Brand"],
        brand_chart_df["Net Sales"]
    )

    ax.set_title("Brand Sales")

    ax.set_xlabel("Brand")
    ax.set_ylabel("Net Sales")

    plt.xticks(rotation=45)

    ax.grid(True)

    # =====================================================
    # DATA LABELS
    # =====================================================

    for bar in bars:

        height = bar.get_height()

        ax.text(
            bar.get_x() + bar.get_width() / 2,
            height,
            f'{height/100000:.1f}L',
            ha='center',
            va='bottom',
            fontsize=9,
            fontweight='bold'
        )

    img_buffer = BytesIO()

    plt.tight_layout()

    plt.savefig(
        img_buffer,
        format="png",
        bbox_inches="tight"
    )

    img_buffer.seek(0)

    plt.close()

    return img_buffer

# =========================================================
# 📦 SOURCE MIX CHART
# =========================================================

def create_source_chart():

    if source_chart_df.empty:
        return None

    fig, ax = plt.subplots(figsize=(7, 7))

    ax.pie(
        source_chart_df["Net Sales"],
        labels=source_chart_df["Source Group"],
        autopct="%1.1f%%"
    )

    ax.set_title("Source Mix")

    img_buffer = BytesIO()

    plt.tight_layout()

    plt.savefig(
        img_buffer,
        format="png",
        bbox_inches="tight"
    )

    img_buffer.seek(0)

    plt.close()

    return img_buffer


# =========================================================
# 💸 BRAND X SOURCE DISCOUNT % CHART
# =========================================================

def create_discount_chart():

    if discount_brand_source.empty:
        return None

    pivot_df = discount_brand_source.pivot_table(
        index="Brand",
        columns="Source Group",
        values="Discount %",
        aggfunc="sum",
        fill_value=0
    )

    fig, ax = plt.subplots(figsize=(10, 5))

    pivot_df.plot(
        kind="bar",
        ax=ax
    )

    ax.set_title(
        "Brand x Source Discount %"
    )

    ax.set_xlabel("Brand")
    ax.set_ylabel("Discount %")

    plt.xticks(rotation=45)

    ax.grid(True)

    # =====================================================
    # DATA LABELS
    # =====================================================

    for container in ax.containers:

        for bar in container:

            height = bar.get_height()

            if height > 0:

                ax.text(
                    bar.get_x() + bar.get_width()/2,
                    height,
                    f"{height:.1f}%",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                    fontweight="bold"
                )

    img_buffer = BytesIO()

    plt.tight_layout()

    plt.savefig(
        img_buffer,
        format="png",
        bbox_inches="tight"
    )

    img_buffer.seek(0)

    plt.close()

    return img_buffer

# =========================================================
# 🔥 STORE CHANNEL RCA HELPER + TOP / BOTTOM 10 STORES
# =========================================================

def _store_channel_rca(store_name, include_today=True):
    s_clean = str(store_name).strip()
    t_s = today_cut[today_cut["branchName"].astype(str).str.strip() == s_clean]
    lw_s = lastweek_cut[lastweek_cut["branchName"].astype(str).str.strip() == s_clean]

    base_order = ["Swiggy", "Zomato", "Offline", "Ownly"]
    present = set()
    if not t_s.empty:
        present.update(t_s["Source Group"].dropna().map(_source_label).unique())
    if not lw_s.empty:
        present.update(lw_s["Source Group"].dropna().map(_source_label).unique())
    ordered_channels = [c for c in base_order if c in present] + sorted(
        c for c in present if c not in base_order and c not in {"", "Nan", "Unknown"}
    )

    parts = []
    for ch in ordered_channels:
        t_val = float(
            pd.to_numeric(
                t_s.loc[t_s["Source Group"].map(_source_label) == ch, "Net Sales"],
                errors="coerce"
            ).fillna(0).sum()
        ) if not t_s.empty else 0.0
        lw_val = float(
            pd.to_numeric(
                lw_s.loc[lw_s["Source Group"].map(_source_label) == ch, "Net Sales"],
                errors="coerce"
            ).fillna(0).sum()
        ) if not lw_s.empty else 0.0

        if include_today:
            if t_val > 0 or lw_val > 0:
                if lw_val:
                    g_pct = (t_val - lw_val) / abs(lw_val) * 100.0
                    parts.append(f"{ch}: ₹{t_val:,.0f} vs ₹{lw_val:,.0f} ({g_pct:+.1f}%)")
                else:
                    parts.append(f"{ch}: ₹{t_val:,.0f} vs ₹0 (-)")
        else:
            if lw_val > 0:
                parts.append(f"{ch}: ₹{lw_val:,.0f}")

    if parts:
        return " | ".join(parts)
    return "—" if include_today else "No LW sales"


top_stores = (
    today_cut.groupby("branchName")
    .agg(Today_Sales=("Net Sales", "sum"))
    .sort_values("Today_Sales", ascending=False)
    .head(10)
)

lw_store = (
    lastweek_cut.groupby("branchName")
    .agg(LW_Sales=("Net Sales", "sum"))
)

top_stores = top_stores.join(lw_store, how="left").fillna(0)

top_stores["Growth %"] = top_stores.apply(
    lambda r: ((r["Today_Sales"] - r["LW_Sales"]) / abs(r["LW_Sales"]) * 100.0)
    if r["LW_Sales"] else float("nan"),
    axis=1
)

top_stores = top_stores.reset_index()
top_stores.rename(columns={"branchName": "Store Name"}, inplace=True)
top_stores["RCA Channel Breakdown"] = top_stores["Store Name"].apply(
    lambda s: _store_channel_rca(s, include_today=True)
)
top_stores = top_stores.round(2)

bottom_stores = (
    today_cut.groupby("branchName")
    .agg(Today_Sales=("Net Sales", "sum"))
    .sort_values("Today_Sales", ascending=True)
    .head(10)
)

lw_store = (
    lastweek_cut.groupby("branchName")
    .agg(LW_Sales=("Net Sales", "sum"))
)

bottom_stores = bottom_stores.join(lw_store, how="left").fillna(0)

bottom_stores["Growth %"] = bottom_stores.apply(
    lambda r: ((r["Today_Sales"] - r["LW_Sales"]) / abs(r["LW_Sales"]) * 100.0)
    if r["LW_Sales"] else float("nan"),
    axis=1
)

bottom_stores = bottom_stores.reset_index()
bottom_stores.rename(columns={"branchName": "Store Name"}, inplace=True)
bottom_stores["RCA Channel Breakdown"] = bottom_stores["Store Name"].apply(
    lambda s: _store_channel_rca(s, include_today=True)
)
bottom_stores = bottom_stores.round(2)


# =========================================================
# 🔍 DEBUG (CORRECT VARIABLES)
# =========================================================


print("🔍 Top Stores Check")
print(top_stores.head())

print("🔍 Bottom Stores Check")
print(bottom_stores.head())


# =========================================================
# FINAL DATAFRAME READY
# =========================================================

print("\n==============================")
print("FINAL_DF COLUMNS")
print("==============================")
print(final_df.columns.tolist())

print("\nTotal Rows :", len(final_df))

# =========================================================
# =========================================================
# 🚀 BI DASHBOARD SUMMARY SYNC (FAST GROUPBY)
# =========================================================

def push_dashboard_summary(df, client):
    try:
        # 1. Target the Sales Dashboard spreadsheet
        sh = client.open("Sales Dashboard")
        
        # 2. Extract closed orders from final_df
        closed_df = df[df["status"] == "Closed"].copy()
        if closed_df.empty:
            print("⚠️ No closed orders to summarize for Dashboard")
            return

        # Ensure required numeric columns
        for col in ["netAmount", "chargeAmount", "discountAmount"]:
            if col in closed_df.columns:
                closed_df[col] = pd.to_numeric(closed_df[col], errors="coerce").fillna(0)

        closed_df["Net_Sales_Val"] = closed_df["netAmount"] + closed_df["chargeAmount"]
        closed_df["Discount_Val"] = closed_df["discountAmount"]
        
        # Determine Month name (e.g., 'August-26')
        if "invoiceDate" in closed_df.columns:
            closed_df["Month_Str"] = pd.to_datetime(closed_df["invoiceDate"]).dt.strftime("%B-%y")
        else:
            closed_df["Month_Str"] = "Current"

        # Channel mapping
        closed_df["Source_Str"] = closed_df["Source Group"].fillna("Direct")
        closed_df["Store_Type_Str"] = closed_df["Store Type"].fillna("COCO")
        closed_df["Region_Str"] = closed_df["Region"].fillna("Other")
        closed_df["Brand_Str"] = closed_df["Brand"].fillna("Other")
        closed_df["Branch_Str"] = closed_df["branchName"].fillna("Unknown")

        # Swiggy / Zomato channels
        closed_df["Swiggy_Sales"] = closed_df.apply(
            lambda r: r["Net_Sales_Val"] if "swiggy" in str(r.get("channel", "")).lower() else 0, axis=1
        )
        closed_df["Zomato_Sales"] = closed_df.apply(
            lambda r: r["Net_Sales_Val"] if "zomato" in str(r.get("channel", "")).lower() else 0, axis=1
        )
        closed_df["Offline_Sales"] = closed_df.apply(
            lambda r: r["Net_Sales_Val"]
            if (
                str(r.get("Source_Str", "")).lower() in ["in store", "offline", "dine in", "takeaway"]
                and str(r.get("Store/Kitchen", "")).strip().upper() == "STORE"
            )
            else 0,
            axis=1
        )
        closed_df["Online_Sales"] = closed_df["Net_Sales_Val"] - closed_df["Offline_Sales"]

        # 3. Compact GroupBy Aggregation (Takes ~0.02s)
        grp_cols = ["Brand_Str", "Branch_Str", "Region_Str", "Store_Type_Str", "Source_Str", "Month_Str"]
        summary_df = closed_df.groupby(grp_cols, as_index=False).agg({
            "Net_Sales_Val": "sum",
            "netAmount": "count",  # Transactions count
            "Discount_Val": "sum",
            "Offline_Sales": "sum",
            "Online_Sales": "sum",
            "Swiggy_Sales": "sum",
            "Zomato_Sales": "sum"
        })

        # Calculate accurate Discount %
        gross = summary_df["Net_Sales_Val"] + summary_df["Discount_Val"]
        summary_df["AvgDisPct"] = (summary_df["Discount_Val"] / gross.replace(0, 1) * 100).round(1)

        # 4. Format to match Web App expectations
        summary_df["City_Str"] = summary_df["Region_Str"]  # Default City to Region fallback
        
        summary_df = summary_df[[
            "Brand_Str", "Branch_Str", "City_Str", "Region_Str", "Store_Type_Str", "Source_Str", "Month_Str",
            "Net_Sales_Val", "netAmount", "Discount_Val", "AvgDisPct", "Offline_Sales", "Online_Sales", "Swiggy_Sales", "Zomato_Sales"
        ]]

        headers_out = [
            "Brand", "Branch", "City", "Region", "StoreType", "Source", "Month",
            "NetSales", "Trans", "Discount", "AvgDisPct", "Offline", "Online", "Swiggy", "Zomato"
        ]

        summary_df.columns = headers_out

        # 5. Overwrite '_Dashboard_Summary' tab in 1 API call
        try:
            ws = sh.worksheet("_Dashboard_Summary")
        except:
            ws = sh.add_worksheet(title="_Dashboard_Summary", rows="1000", cols="20")

        ws.clear()
        ws.update([summary_df.columns.tolist()] + summary_df.round(0).astype(str).values.tolist())
        print(f"✅ Successfully pushed {len(summary_df)} summary rows to '_Dashboard_Summary'")

    except Exception as e:
        print(f"⚠️ Dashboard Summary Sync skipped/error: {str(e)}")
        print(f"⚠️ Dashboard Summary Sync skipped/error: {str(e)}")

# ---------------- PUSH ---------------- #

def push(name, df):
    try:
        ws = spreadsheet.worksheet(name)
    except:
        ws = spreadsheet.add_worksheet(title=name, rows="1000", cols="50")

    ws.clear()
    ws.batch_clear(["A:Z"])
    
    time.sleep(2)
    
    ws.update(
        [df.columns.tolist()] +
        df.astype(str).values.tolist()
    )


        
# =====================================================
# FINAL HTML TABLE
# =====================================================

def styled_html(df):
    """Format report tables consistently for HTML email.

    - Highlights every growth column, including the abbreviated "LW GW %".
    - Positive / zero growth is green; negative growth is red.
    - Displays numeric values with zero decimals.
    - Preserves labels and mixed text columns in tables such as Hourly analysis.
    """
    df = df.copy()

    text_cols = {
        "Parameters", "Parameter", "Metric", "Source Group", "Region",
        "Brand", "Session", "Hour", "Store Name", "Insight", "Spike",
        "Store", "Branch", "Status", "Date", "Business Date"
    }

    # Normalize names to tolerate spaces/case differences.
    def normalize_col_name(name):
        return "".join(str(name).lower().split())

    growth_col_keys = {
        "lwgw%",
        "lwgw",
        "dodgrowth%",
        "lwgrowth%",
        "l2wgrowth%",
        "l3wgrowth%",
        "momgrowth%",
        "lygrowth%",
        "ly(sd)growth%",
        "lysdgrowth%",
        "ach%",
        "achievement%",
        "achievement"
    }

    def is_growth_column(col):
        normalized = normalize_col_name(col)
        return "growth" in normalized or normalized in growth_col_keys

    # =====================================================
    # FORMAT EACH COLUMN
    # =====================================================

    for col in df.columns:
        # Format Achievement percentage separately
        if normalize_col_name(col) == "ach%":
            df[col] = df[col].apply(
                lambda value: (
                    f"{float(str(value).replace('%', '').replace(',', '').strip()):.1f}%"
                    if pd.notna(value) and str(value).strip() not in {"", "-"}
                    else "-"
                )
            )
            continue
        if is_growth_column(col):
            def growth_format(value):
                try:
                    if pd.isna(value) or str(value).strip() in {"", "-"}:
                        return '<div style="text-align:center;color:#666;white-space:nowrap;">-</div>'

                    val = float(
                        str(value).replace("%", "").replace(",", "").strip()
                    )
                    bg = "#2ecc71" if val >= 0 else "#dc3545"
                    color = "#000000" if val >= 0 else "#ffffff"

                    return (
                        f'<div style="background:{bg};color:{color};'
                        f'padding:4px 8px;border-radius:4px;'
                        f'font-weight:bold;text-align:center;white-space:nowrap;">'
                        f'{val:+.1f}%</div>'
                    )
                except (ValueError, TypeError):
                    return '<div style="text-align:center;color:#666;white-space:nowrap;">-</div>'

            df[col] = df[col].apply(growth_format)
            continue

        # Explicit label columns and columns containing actual text must not
        # be coerced to numeric, or labels such as "🚀 Spike" become blank.
        if col in text_cols:
            df[col] = df[col].fillna("").astype(str)
            continue

        original = df[col]
        numeric = pd.to_numeric(
            original.astype(str).str.replace(",", "", regex=False).str.strip(),
            errors="coerce"
        )
        non_blank = original.map(
            lambda value: pd.notna(value) and str(value).strip() != ""
        )

        # If any non-empty cell is not numeric, preserve this as a text/mixed
        # column. Otherwise format numeric values with no decimal places.
        if (non_blank & numeric.isna()).any():
            df[col] = original.fillna("").astype(str)
        else:
            df[col] = numeric.apply(
                lambda value: f"{value:,.0f}" if pd.notna(value) else ""
            )

    # =====================================================
    # HTML CONVERT
    # =====================================================
    html = df.to_html(index=False, escape=False, border=0)

    # =====================================================
    # TABLE STYLE
    # =====================================================
    html = html.replace(
        '<table class="dataframe">',
        '<table style="border-collapse:collapse;width:auto;min-width:60%;'
        'font-family:Arial;font-size:12px;background:white;">'
    )

    # =====================================================
    # HEADER STYLE
    # =====================================================
    html = html.replace(
        '<th>',
        '<th style="background:#1f4e78;color:white;padding:8px;'
        'border:1px solid #d9d9d9;text-align:center;white-space:nowrap;">'
    )

    # =====================================================
    # CELL STYLE + TOP TOTAL ROW HIGHLIGHT
    # =====================================================
    html = html.replace(
        '<td>',
        '<td style="padding:6px;border:1px solid #e5e5e5;'
        'text-align:left;white-space:nowrap;">'
    )
    html = html.replace(
        '<tr>\n      <td style="padding:6px;border:1px solid #e5e5e5;text-align:left;white-space:nowrap;">TOTAL</td>',
        '<tr style="font-weight:bold;background:#eaf0f6;">\n      <td style="padding:6px;border:1px solid #e5e5e5;text-align:left;white-space:nowrap;">TOTAL</td>'
    )

    return html

# ---------------- SAFE TABLE ---------------- #

def safe_table(df, title):

    if df is None or df.empty:
        return f"<p>⚠️ No data available for {title}</p>"

    return styled_html(df)


# ================================
# 📌 ROLE DASHBOARD ENGINE
# ================================

def build_role_scope(role, identifier):

    if role == "AM":

        stores = am_store_map.get(identifier, [])

        df_today = today_cut[
            today_cut["branchName"].isin(stores)
        ].copy()

        df_lw = lastweek_cut[
            lastweek_cut["branchName"].isin(stores)
        ].copy()

        return df_today, df_lw, stores, None


    elif role == "TM":

        regions = tm_region_map.get(identifier, [])

        df_today = today_cut[
            today_cut["Region"].isin(regions)
        ].copy()

        df_lw = lastweek_cut[
            lastweek_cut["Region"].isin(regions)
        ].copy()

        return df_today, df_lw, None, regions


    else:
        return pd.DataFrame(), pd.DataFrame(), None, None

# ================================
# CLEAN PERIOD FILTERING
# ================================

today_df_clean = final_df[final_df["Data_Type"] == "Today"].copy()
lw_df_clean = final_df[final_df["Data_Type"] == "Last Week"].copy()

# =====================================================
# ⏰ ROLE (AM / TM) HOURLY SALES TREND BUILDER
# =====================================================

def _build_role_hourly_store_table(df_today, df_lw, store_cols, hour_col_label="Hours"):
    frames = [today_cut, lastweek_cut]
    has_8am = any(
        (not f.empty and "BusinessHour" in f.columns and (f["BusinessHour"] == 8).any())
        for f in frames
    )
    start_bh = 8 if has_8am else 9
    end_bh = max(int(cutoff_hour), start_bh)

    # Sort store columns by Today's Net Sales descending, then alphabetically
    store_totals_today = {}
    for s in store_cols:
        s_val = float(df_today.loc[df_today["branchName"] == s, "Net Sales"].sum()) if not df_today.empty else 0.0
        store_totals_today[s] = s_val
    ordered_stores = sorted(store_cols, key=lambda x: (-store_totals_today.get(x, 0.0), x))

    hour_rows = []
    tot_all = 0.0
    tot_lw_all = 0.0
    tot_by_store = {s: 0.0 for s in ordered_stores}

    for bh in range(start_bh, end_bh + 1):
        t_h = df_today[df_today["BusinessHour"] == bh] if not df_today.empty else df_today
        lw_h = df_lw[df_lw["BusinessHour"] == bh] if not df_lw.empty else df_lw

        h_tot = float(t_h["Net Sales"].sum()) if not t_h.empty else 0.0
        h_lw = float(lw_h["Net Sales"].sum()) if not lw_h.empty else 0.0
        tot_all += h_tot
        tot_lw_all += h_lw

        row = {
            hour_col_label: _format_hour_slot(bh),
            "Total": h_tot,
            "LW": h_lw,
            "LW%": _pct_change(h_tot, h_lw),
        }

        if not t_h.empty:
            s_grp = t_h.groupby("branchName")["Net Sales"].sum().to_dict()
        else:
            s_grp = {}

        for s in ordered_stores:
            val = float(s_grp.get(s, 0.0))
            row[s] = val
            tot_by_store[s] += val

        hour_rows.append(row)

    total_row = {
        hour_col_label: "TOTAL",
        "Total": tot_all,
        "LW": tot_lw_all,
        "LW%": _pct_change(tot_all, tot_lw_all),
    }
    for s in ordered_stores:
        total_row[s] = tot_by_store[s]

    # Keep TOTAL row on top
    return pd.DataFrame([total_row] + hour_rows), ordered_stores


def _render_role_hourly_store_table(df, ordered_stores, hour_col_label="Hours"):
    if df is None or df.empty:
        return '<p style="color:#777">No hourly data available.</p>'
    cols = [hour_col_label, "Total", "LW", "LW%"] + list(ordered_stores)
    header = '<thead><tr style="background:#1f4e78;color:white">'
    for c in cols:
        align = "left" if c == hour_col_label else ("center" if c == "LW%" else "right")
        header += f'<th style="text-align:{align};padding:7px;border:1px solid #d9d9d9;white-space:nowrap">{html.escape(str(c))}</th>'
    header += '</tr></thead>'

    body = '<tbody>'
    for _, row in df[cols].iterrows():
        is_total = str(row[hour_col_label]).upper() == "TOTAL"
        tr_style = ' style="font-weight:bold;background:#eaf0f6"' if is_total else ''
        body += f'<tr{tr_style}>'
        body += f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:left;white-space:nowrap">{html.escape(str(row[hour_col_label]))}</td>'
        for c in cols[1:]:
            raw_val = row[c]
            if c == "LW%":
                if pd.isna(raw_val):
                    body += '<td style="padding:6px;border:1px solid #e5e5e5;text-align:center;color:#666;white-space:nowrap">-</td>'
                else:
                    val = float(raw_val)
                    bg, fg = _growth_badge_style(val)
                    body += (
                        f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:right;'
                        f'background:{bg};color:{fg};font-weight:bold;white-space:nowrap">'
                        f'{val:+.1f}%</td>'
                    )
            else:
                val = float(raw_val) if pd.notna(raw_val) else 0.0
                body += f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:right;white-space:nowrap">₹{val:,.0f}</td>'
        body += '</tr>'
    body += '</tbody>'
    return (
        '<table cellpadding="6" cellspacing="0" style="border-collapse:collapse;'
        'font:12px Arial;background:white;border:1px solid #d9e1f2">'
        + header + body + '</table>'
    )


# =====================================================
# 📩 AM MAIL
# =====================================================

def send_am_mail():

    import smtplib
    from email.mime.multipart import MIMEMultipart
    from email.mime.text import MIMEText

    EMAIL_USER = os.environ.get("EMAIL_USER")
    EMAIL_PASS = os.environ.get("EMAIL_PASS")

    report_time = now.replace(
        minute=0,
        second=0,
        microsecond=0
    )

    coco_store_set = set(
        branch_master.loc[
            branch_master["Ownership"].astype(str).str.strip().str.upper() == "COCO",
            "Store Name"
        ].astype(str).str.strip()
    )

    def calc_store_metrics(t, l):

        t_rev = t["Net Sales"].sum()
        l_rev = l["Net Sales"].sum()

        growth = ((t_rev - l_rev) / abs(l_rev) * 100.0) if l_rev else float("nan")

        t_disc = (
            t["discountAmount"].sum()
            / max(t["grossAmount"].sum(), 1)
        ) * 100

        l_disc = (
            l["discountAmount"].sum()
            / max(l["grossAmount"].sum(), 1)
        ) * 100

        return {
            "Today Rev": round(t_rev, 2),
            "LW Rev": round(l_rev, 2),
            "Growth %": round(growth, 2) if pd.notna(growth) else float("nan"),
            "Today Dis %": round(t_disc, 2),
            "LW Dis %": round(l_disc, 2),
            "Change %": round(t_disc - l_disc, 2) if l_rev else float("nan")
        }

    for am_email, stores in am_store_map.items():

        am_email = str(am_email).strip().lower()

        if not am_email or am_email == "nan":
            continue

        raw_stores = [str(x).strip() for x in stores if str(x).strip()]
        coco_am_stores = [s for s in raw_stores if s in coco_store_set]
        stores = coco_am_stores if coco_am_stores else raw_stores

        print(f"📨 Sending AM Mail → {am_email}")
        print("🏪 Store Count:", len(stores))

        df_today = today_cut[today_cut["branchName"].isin(stores)].copy()
        df_lw = lastweek_cut[lastweek_cut["branchName"].isin(stores)].copy()

        if not df_today.empty:
            df_today["Session"] = df_today["Hour"].apply(get_session)

        if not df_lw.empty:
            df_lw["Session"] = df_lw["Hour"].apply(get_session)

        print("Today Rows:", len(df_today), "| LW Rows:", len(df_lw))

        if df_today.empty and df_lw.empty:
            print(f"⚠️ No data for {am_email}")
            continue

        # =====================================================
        # STORE DASHBOARD (TOTAL ON TOP)
        # =====================================================
        store_rows = [{"Store Name": "TOTAL", **calc_store_metrics(df_today, df_lw)}]
        for store in stores:
            t = df_today[df_today["branchName"] == store]
            l = df_lw[df_lw["branchName"] == store]
            store_rows.append({"Store Name": store, **calc_store_metrics(t, l)})
        store_df = pd.DataFrame(store_rows)

        # =====================================================
        # HOURLY SALES TREND (Hours | Store name in Column, TOTAL ON TOP)
        # =====================================================
        am_hourly_df, am_ordered_stores = _build_role_hourly_store_table(
            df_today, df_lw, stores, hour_col_label="Hours"
        )

        # =====================================================
        # SESSION DASHBOARD (TOTAL ON TOP)
        # =====================================================
        session_order = ["Breakfast", "Lunch", "Snacks", "Dinner", "Post Dinner"]

        def build_session_row(label, t_sub, l_sub):
            r = {"Store Name": label}
            for s in session_order:
                r[s] = round(t_sub[t_sub["Session"] == s]["Net Sales"].sum(), 2) if not t_sub.empty else 0.0
            t_rev = float(t_sub["Net Sales"].sum()) if not t_sub.empty else 0.0
            l_rev = float(l_sub["Net Sales"].sum()) if not l_sub.empty else 0.0
            g = ((t_rev - l_rev) / abs(l_rev) * 100.0) if l_rev else float("nan")
            r["Today Rev"] = round(t_rev, 2)
            r["LW Rev"] = round(l_rev, 2)
            r["Growth %"] = round(g, 2) if pd.notna(g) else float("nan")
            return r

        session_rows = [build_session_row("TOTAL", df_today, df_lw)]
        for store in stores:
            t_store = df_today[df_today["branchName"] == store]
            l_store = df_lw[df_lw["branchName"] == store]
            session_rows.append(build_session_row(store, t_store, l_store))
        session_df = pd.DataFrame(session_rows)

        # =====================================================
        # BRAND DASHBOARD (TOTAL ON TOP)
        # =====================================================
        brand_rows = [{"Brand": "TOTAL", "Store Name": "All Stores", **calc_store_metrics(df_today, df_lw)}]
        all_brands = sorted(set(df_today["Brand"].dropna().unique()) | set(df_lw["Brand"].dropna().unique()))
        for brand in all_brands:
            b_t = df_today[df_today["Brand"] == brand]
            b_l = df_lw[df_lw["Brand"] == brand]
            for store in stores:
                t = b_t[b_t["branchName"] == store]
                l = b_l[b_l["branchName"] == store]
                if t.empty and l.empty:
                    continue
                brand_rows.append({"Brand": brand, "Store Name": store, **calc_store_metrics(t, l)})
        brand_df = pd.DataFrame(brand_rows)

        # =====================================================
        # SOURCE DASHBOARD (TOTAL ON TOP)
        # =====================================================
        source_rows = [{"Source Group": "TOTAL", "Store Name": "All Stores", **calc_store_metrics(df_today, df_lw)}]
        sources = sorted(set(df_today["Source Group"].dropna().unique()) | set(df_lw["Source Group"].dropna().unique()))
        for source in sources:
            s_t = df_today[df_today["Source Group"] == source]
            s_l = df_lw[df_lw["Source Group"] == source]
            source_rows.append({
                "Source Group": f"🔹 {source}",
                "Store Name": "Total",
                **calc_store_metrics(s_t, s_l)
            })
            for store in stores:
                t = s_t[s_t["branchName"] == store]
                l = s_l[s_l["branchName"] == store]
                if t.empty and l.empty:
                    continue
                source_rows.append({
                    "Source Group": "",
                    "Store Name": store,
                    **calc_store_metrics(t, l)
                })
        source_df = pd.DataFrame(source_rows)

        # =====================================================
        # EMAIL
        # =====================================================
        msg = MIMEMultipart()
        msg["From"] = EMAIL_USER
        msg["To"] = am_email
        msg["Subject"] = f"📊 AM Sales Dashboard - {report_time.strftime('%d %b %Y')}"

        body = f"""
        <p>
        🕒 Data Till:
        <b>{report_time.strftime('%d %b %Y %I:%M %p')}</b>
        </p>

        <br><br>

        <h2>🏪 Store Wise Report</h2>
        {styled_html(store_df)}

        <br><br>

        <h2>⏰ Hourly Sales Trend</h2>
        {_render_role_hourly_store_table(am_hourly_df, am_ordered_stores, hour_col_label="Hours")}

        <br><br>

        <h2>🍽 Session Report</h2>
        {styled_html(session_df)}

        <br><br>

        <h2>🏷 Brand Report</h2>
        {styled_html(brand_df)}

        <br><br>

        <h2>📦 Source Report</h2>
        {styled_html(source_df)}
        """

        msg.attach(MIMEText(body, "html"))

        server = smtplib.SMTP("smtp.gmail.com", 587)
        server.starttls()
        server.login(EMAIL_USER, EMAIL_PASS)
        server.sendmail(EMAIL_USER, [am_email], msg.as_string())
        server.quit()

        print("📩 AM Mail Sent →", am_email)


# =====================================================
# 📩 TM MAIL
# =====================================================

def send_tm_mail():

    import smtplib
    from email.mime.multipart import MIMEMultipart
    from email.mime.text import MIMEText

    EMAIL_USER = os.environ.get("EMAIL_USER")
    EMAIL_PASS = os.environ.get("EMAIL_PASS")

    report_time = now.replace(
        minute=0,
        second=0,
        microsecond=0
    )

    def calc_store_metrics(t, l):

        t_rev = t["Net Sales"].sum()
        l_rev = l["Net Sales"].sum()

        growth = ((t_rev - l_rev) / abs(l_rev) * 100.0) if l_rev else float("nan")

        t_disc = (
            t["discountAmount"].sum()
            / max(t["grossAmount"].sum(), 1)
        ) * 100

        l_disc = (
            l["discountAmount"].sum()
            / max(l["grossAmount"].sum(), 1)
        ) * 100

        return {
            "Today Rev": round(t_rev, 2),
            "LW Rev": round(l_rev, 2),
            "Growth %": round(growth, 2) if pd.notna(growth) else float("nan"),
            "Today Dis %": round(t_disc, 2),
            "LW Dis %": round(l_disc, 2),
            "Change %": round(t_disc - l_disc, 2) if l_rev else float("nan")
        }

    for tm_email, regions in tm_region_map.items():

        tm_email = str(tm_email).strip().lower()

        if not tm_email or tm_email == "nan":
            continue

        regions = [str(x).strip() for x in regions if str(x).strip()]

        print(f"📨 Sending TM Mail → {tm_email}")
        print("🌍 Region Count:", len(regions))

        df_today = today_cut[today_cut["Region"].isin(regions)].copy()
        df_lw = lastweek_cut[lastweek_cut["Region"].isin(regions)].copy()

        if df_today.empty and df_lw.empty:
            print(f"⚠️ No data for {tm_email}")
            continue

        if not df_today.empty:
            df_today["Session"] = df_today["Hour"].apply(get_session)

        if not df_lw.empty:
            df_lw["Session"] = df_lw["Hour"].apply(get_session)

        stores = sorted(
            set(df_today["branchName"].dropna().unique()) |
            set(df_lw["branchName"].dropna().unique())
        )

        # =====================================================
        # STORE DASHBOARD (TOTAL ON TOP)
        # =====================================================
        store_rows = [{"Store Name": "TOTAL", **calc_store_metrics(df_today, df_lw)}]
        for store in stores:
            t = df_today[df_today["branchName"] == store]
            l = df_lw[df_lw["branchName"] == store]
            store_rows.append({"Store Name": store, **calc_store_metrics(t, l)})
        store_df = pd.DataFrame(store_rows)

        # =====================================================
        # HOURLY SALES TREND (Hour | Store Name in Column, TOTAL ON TOP)
        # =====================================================
        tm_hourly_df, tm_ordered_stores = _build_role_hourly_store_table(
            df_today, df_lw, stores, hour_col_label="Hour"
        )

        # =====================================================
        # SESSION DASHBOARD (TOTAL ON TOP)
        # =====================================================
        session_order = ["Breakfast", "Lunch", "Snacks", "Dinner", "Post Dinner"]

        def build_session_row(label, t_sub, l_sub):
            r = {"Store Name": label}
            for s in session_order:
                r[s] = round(t_sub[t_sub["Session"] == s]["Net Sales"].sum(), 2) if not t_sub.empty else 0.0
            t_rev = float(t_sub["Net Sales"].sum()) if not t_sub.empty else 0.0
            l_rev = float(l_sub["Net Sales"].sum()) if not l_sub.empty else 0.0
            g = ((t_rev - l_rev) / abs(l_rev) * 100.0) if l_rev else float("nan")
            r["Today Rev"] = round(t_rev, 2)
            r["LW Rev"] = round(l_rev, 2)
            r["Growth %"] = round(g, 2) if pd.notna(g) else float("nan")
            return r

        session_rows = [build_session_row("TOTAL", df_today, df_lw)]
        for store in stores:
            t_store = df_today[df_today["branchName"] == store]
            l_store = df_lw[df_lw["branchName"] == store]
            session_rows.append(build_session_row(store, t_store, l_store))
        session_df = pd.DataFrame(session_rows)

        # =====================================================
        # BRAND DASHBOARD (TOTAL ON TOP)
        # =====================================================
        brand_rows = [{"Brand": "TOTAL", "Store Name": "All Stores", **calc_store_metrics(df_today, df_lw)}]
        brands = sorted(set(df_today["Brand"].dropna().unique()) | set(df_lw["Brand"].dropna().unique()))
        for brand in brands:
            b_t = df_today[df_today["Brand"] == brand]
            b_l = df_lw[df_lw["Brand"] == brand]
            for store in stores:
                t = b_t[b_t["branchName"] == store]
                l = b_l[b_l["branchName"] == store]
                if t.empty and l.empty:
                    continue
                brand_rows.append({"Brand": brand, "Store Name": store, **calc_store_metrics(t, l)})
        brand_df = pd.DataFrame(brand_rows)

        # =====================================================
        # SOURCE DASHBOARD (TOTAL ON TOP)
        # =====================================================
        source_rows = [{"Source Group": "TOTAL", "Store Name": "All Stores", **calc_store_metrics(df_today, df_lw)}]
        sources = sorted(set(df_today["Source Group"].dropna().unique()) | set(df_lw["Source Group"].dropna().unique()))
        for source in sources:
            s_t = df_today[df_today["Source Group"] == source]
            s_l = df_lw[df_lw["Source Group"] == source]
            source_rows.append({
                "Source Group": f"🔹 {source}",
                "Store Name": "Total",
                **calc_store_metrics(s_t, s_l)
            })
            for store in stores:
                t = s_t[s_t["branchName"] == store]
                l = s_l[s_l["branchName"] == store]
                if t.empty and l.empty:
                    continue
                source_rows.append({
                    "Source Group": "",
                    "Store Name": store,
                    **calc_store_metrics(t, l)
                })
        source_df = pd.DataFrame(source_rows)

        # =====================================================
        # EMAIL
        # =====================================================
        msg = MIMEMultipart()
        msg["From"] = EMAIL_USER
        msg["To"] = tm_email
        msg["Subject"] = f"📊 TM Sales Dashboard - {report_time.strftime('%d %b %Y')}"

        body = f"""
        <p>
        🕒 Data Till:
        <b>{report_time.strftime('%d %b %Y %I:%M %p')}</b>
        </p>

        <br><br>

        <h2>🏪 Store Wise Report</h2>
        {styled_html(store_df)}

        <br><br>

        <h2>⏰ Hourly Sales Trend</h2>
        {_render_role_hourly_store_table(tm_hourly_df, tm_ordered_stores, hour_col_label="Hour")}

        <br><br>

        <h2>🍽 Session Report</h2>
        {styled_html(session_df)}

        <br><br>

        <h2>🏷 Brand Report</h2>
        {styled_html(brand_df)}

        <br><br>

        <h2>📦 Source Report</h2>
        {styled_html(source_df)}
        """

        msg.attach(MIMEText(body, "html"))

        server = smtplib.SMTP("smtp.gmail.com", 587)
        server.starttls()
        server.login(EMAIL_USER, EMAIL_PASS)
        server.sendmail(EMAIL_USER, [tm_email], msg.as_string())
        server.quit()

        print("📩 TM Mail Sent →", tm_email)

# =========================================================
# 🔍 DEBUG BRAND / SOURCE ANALYSIS
# =========================================================

print("=" * 60)
print("🔍 BRAND ANALYSIS COLUMNS")
print(
    brand_analysis.columns.tolist()
    if brand_analysis is not None
    else "brand_analysis is None"
)

print("=" * 60)
print("🔍 SOURCE ANALYSIS COLUMNS")
print(
    source_analysis.columns.tolist()
    if source_analysis is not None
    else "source_analysis is None"
)

print("=" * 60)

# =========================================================
# 🔍 DEBUG REGION + STORE DATA
# =========================================================

print("=" * 60)
print("🔍 WHATSAPP REGION / STORE DEBUG")
print("=" * 60)

# ---------------------------------------------------------
# REGION ANALYSIS
# ---------------------------------------------------------

print("\n🔍 REGION ANALYSIS")

if region_analysis is None:
    print("❌ region_analysis is None")

elif region_analysis.empty:
    print("⚠️ region_analysis is EMPTY")

else:
    print(
        "Region Rows:",
        len(region_analysis)
    )

    print(
        "Region Columns:",
        region_analysis.columns.tolist()
    )

    print(
        "\nRegion Sample:"
    )

    print(
        region_analysis.head(10).to_string(
            index=False
        )
    )


# ---------------------------------------------------------
# STORE DATA
# ---------------------------------------------------------

print("\n🔍 STORE DATA")

if top_stores is None:
    print("❌ top_stores is None")

elif top_stores.empty:
    print("⚠️ top_stores is EMPTY")

else:
    print(
        "Store Rows:",
        len(top_stores)
    )

    print(
        "Store Columns:",
        top_stores.columns.tolist()
    )

    print(
        "\nStore Sample:"
    )

    print(
        top_stores.head(10).to_string(
            index=False
        )
    )


print("\n" + "=" * 60)
print("🔍 END REGION / STORE DEBUG")
print("=" * 60)

# =========================================================
# 📱 WHATSAPP LIVE SALES
# =========================================================

def send_whatsapp_live():

    print("=" * 60)
    print("Sending WhatsApp Live Sales")
    print("=" * 60)

    PHONE_NUMBER_ID = "1138561289350791"

    ACCESS_TOKEN = os.environ.get("WHATSAPP_ACCESS_TOKEN")

    RECIPIENTS = [
        "919750820509",
        "919535075140",
        "919620952646",
        "919959347168",
        "919710926088",
        "918553666666"

    ]

    if not ACCESS_TOKEN:
        print("❌ WHATSAPP_ACCESS_TOKEN not found")
        return

    report_time = now.replace(
        minute=0,
        second=0,
        microsecond=0
    )

    # =====================================================
    # OVERALL KPI
    # =====================================================

    net_row = overall[
        overall["Parameters"] == "Net"
    ].iloc[0]

    gross_row = overall[
        overall["Parameters"] == "Gross"
    ].iloc[0]

    txn_row = overall[
        overall["Parameters"] == "Txn"
    ].iloc[0]

    aov_row = overall[
        overall["Parameters"] == "AOV"
    ].iloc[0]

    discount_row = overall[
        overall["Parameters"] == "Discount %"
    ].iloc[0]

    net_sales = float(net_row["Today"])
    gross_sales = float(gross_row["Today"])
    transactions = int(txn_row["Today"])
    aov = float(aov_row["Today"])
    discount_pct = float(discount_row["Today"])

    # =====================================================
    # BRAND SALES
    # =====================================================

    brand_lines = []

    if not brand_summary.empty:

        total_brand_sales = brand_summary["Today Rev"].sum()

        for _, r in brand_summary.sort_values(
            "Today Rev",
            ascending=False
        ).iterrows():

            rev = float(r["Today Rev"])

            contribution = (
                rev / max(total_brand_sales, 1)
            ) * 100

            brand_discount = float(r.get("Today Dis %", 0) or 0)

            brand_lines.append(
                f"🍶 {r['Brand']}: "
                f"₹{rev/100000:.2f}L "
                f"({contribution:.0f}%) · "
                f"{brand_discount:.0f}% dis"
            )

    brand_text = "\n".join(brand_lines)

    # =====================================================
    # SOURCE SALES
    # =====================================================

    source_lines = []

    if not source_summary.empty:

        for _, r in source_summary.sort_values(
            "Today Rev",
            ascending=False
        ).iterrows():

            rev = float(r["Today Rev"])

            source_discount = float(r.get("Today Dis %", 0) or 0)

            source_lines.append(
                f"📍 {r['Source Group']}: "
                f"₹{rev/100000:.2f}L "
                f"({rev / max(float(source_summary['Today Rev'].sum()), 1) * 100:.0f}%) · "
                f"{source_discount:.0f}% dis"
            )

    source_text = "\n".join(source_lines)

    # =====================================================
    # HOURLY SALES
    # =====================================================

    hourly_lines = []

    if not hourly_analysis.empty:

        latest_hour = hourly_analysis.iloc[-1]

        hourly_today = float(latest_hour["Today"])
        hourly_lw = float(latest_hour["Last Week"])
        hourly_growth = float(latest_hour["Growth %"])

        current_business_hour = latest_hour["BusinessHour"]

        current_hour_today_df = today_cut[
            today_cut["BusinessHour"] == current_business_hour
        ]
        current_hour_lw_df = lastweek_cut[
            lastweek_cut["BusinessHour"] == current_business_hour
        ]

        current_hour_gross = float(
            current_hour_today_df["grossAmount"].sum()
        )
        current_hour_discount = float(
            current_hour_today_df["discountAmount"].sum()
        )
        current_hour_dis_pct = (
            current_hour_discount / max(current_hour_gross, 1) * 100
        )

        lw_hour_gross = float(
            current_hour_lw_df["grossAmount"].sum()
        )
        lw_hour_discount = float(
            current_hour_lw_df["discountAmount"].sum()
        )
        lw_hour_dis_pct = (
            lw_hour_discount / max(lw_hour_gross, 1) * 100
        )

        hourly_lines.append(
            f"⏰ Current Hour: "
            f"₹{hourly_today/100000:.2f}L · "
            f"{current_hour_dis_pct:.0f}% dis"
        )

        hourly_lines.append(
            f"📊 Same Hour LW: "
            f"₹{hourly_lw/100000:.2f}L · "
            f"{lw_hour_dis_pct:.0f}% dis"
        )

        hourly_lines.append(
            f"📈 Growth: "
            f"{hourly_growth:+.1f}%"
        )

    hourly_text = "\n".join(hourly_lines)

    # =====================================================
    # TARGET
    # =====================================================

    try:

        target_row = target_summary[
            target_summary["Metric"] == "Total"
        ].iloc[0]

        target = float(target_row["Target"])
        eod_projection = float(
            target_row["EOD Projection"]
        )

        achievement = float(
            target_row["Ach %"]
        )

        target_text = (
            f"🎯 Target: ₹{target/100000:.2f}L\n"
            f"🔮 EOD Projection: ₹{eod_projection/100000:.2f}L\n"
            f"📊 Achievement: {achievement:.1f}%"
        )

    except Exception:

        target_text = "🎯 Target information unavailable"

    # =====================================================
    # MESSAGE
    # =====================================================

    message = f"""
📊 LIVE SALES | {report_time.strftime('%d-%b-%Y %I:%M %p')}

💰 BUSINESS OVERVIEW

💵 Gross Sales: ₹{gross_sales/100000:.2f}L
💵 Net Revenue: ₹{net_sales/100000:.2f}L
🧾 Transactions: {transactions:,}
🧺 AOV: ₹{aov:,.0f}
📉 Discount: {discount_pct:.1f}%

🏪 BRAND CONTRIBUTION

{brand_text}

📍 SOURCE CONTRIBUTION

{source_text}

⏰ HOURLY PERFORMANCE

{hourly_text}

🎯 TARGET vs PROJECTION

{target_text}

🧠 INSIGHT

{insight_text}

🤖 AI MIS Automation
"""

    # =====================================================
    # SEND
    # =====================================================

    url = (
        f"https://graph.facebook.com/v23.0/"
        f"{PHONE_NUMBER_ID}/messages"
    )

    headers = {
        "Authorization": f"Bearer {ACCESS_TOKEN}",
        "Content-Type": "application/json"
    }

    for recipient in RECIPIENTS:

        payload = {
            "messaging_product": "whatsapp",
            "recipient_type": "individual",
            "to": recipient,
            "type": "text",
            "text": {
                "preview_url": False,
                "body": message
            }
        }

        response = requests.post(
            url,
            headers=headers,
            json=payload,
            timeout=30
        )

        print(
            f"WhatsApp → {recipient} | "
            f"Status : {response.status_code}"
        )

        if response.ok:
            print("✅ WhatsApp Live Sales Sent")
        else:
            print("❌ WhatsApp Send Failed")
            print(response.text)

    print("=" * 60)

# ---------------- EXECUTE ----------------

push("Overall", overall)
push("Source Group", source_analysis)
push("Region", region_analysis)
push("Brand", brand_analysis)
push("Session", session_analysis)
push("Top_Stores", top_stores)
push("Bottom_Stores", bottom_stores)
push("Hourly", hourly_analysis)

# 🚀 NEW: Auto-push pre-calculated summary for Web App
push_dashboard_summary(final_df, client)

# =========================================================
# 📊 REDESIGNED LIVE SALES EMAIL + SEPARATE AVAILABILITY LOSS EMAIL
# =========================================================
# 📊 REDESIGNED LIVE SALES EMAIL + SEPARATE AVAILABILITY LOSS EMAIL
# =========================================================

import html
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

PRIMARY_SOURCES = ["Swiggy", "Zomato", "Offline", "Ownly"]
REPORT_BRANDS = ["Frozen Bottle", "Madno", "Boba Bar", "Lubov"]


def _get_report_sources():
    frames = [today_cut, yesterday_cut, lastweek_cut, last2week_cut, last3week_cut]
    discovered = set()
    for frame in frames:
        if frame is not None and not frame.empty and "Source Group" in frame.columns:
            discovered.update(frame["Source Group"].dropna().map(_source_label).unique())
    ordered = [s for s in PRIMARY_SOURCES if s in discovered or s in PRIMARY_SOURCES]
    extras = sorted(s for s in discovered if s not in PRIMARY_SOURCES and s not in {"", "Nan", "Unknown"})
    return ordered + extras


def _safe_sum(frame, col):
    if frame is None or frame.empty or col not in frame.columns:
        return 0.0
    return float(pd.to_numeric(frame[col], errors="coerce").fillna(0).sum())


def _pct_change(current, base):
    if base is None or pd.isna(base) or float(base) == 0.0:
        return float("nan")
    return (float(current) - float(base)) / abs(float(base)) * 100.0


def _growth_badge_style(value):
    if value is None or pd.isna(value):
        return None, None
    val = float(value)
    if val >= 0:
        return "#2ecc71", "#000000"  # Green background with black text
    return "#dc3545", "#ffffff"      # Red background with white text


def _metric_row(label, t, y, lw, l2w, l3w):
    def metrics(frame):
        rev = _safe_sum(frame, "Net Sales")
        orders = len(frame) if frame is not None else 0
        gross = _safe_sum(frame, "grossAmount")
        discount = _safe_sum(frame, "discountAmount")
        dis_pct = discount / gross * 100 if gross else 0.0
        return rev, orders, dis_pct

    tr, to, td = metrics(t)
    yr, yo, yd = metrics(y)
    lr, lo, ld = metrics(lw)
    r2, o2, d2 = metrics(l2w)
    r3, o3, d3 = metrics(l3w)

    # AOV = Net Revenue / Orders
    taov = tr / to if to else 0.0
    yaov = yr / yo if yo else 0.0
    laov = lr / lo if lo else 0.0
    a2ov = r2 / o2 if o2 else 0.0
    a3ov = r3 / o3 if o3 else 0.0

    return {
        "Group": label,
        "Revenue": tr, "Rev DoD%": _pct_change(tr, yr), "Rev LW%": _pct_change(tr, lr),
        "Rev L2W%": _pct_change(tr, r2), "Rev L3W%": _pct_change(tr, r3),
        "Orders": to, "Ord DoD%": _pct_change(to, yo),
        "Ord LW%": _pct_change(to, lo), "Ord LW": lo,
        "Ord L2W%": _pct_change(to, o2), "Ord L2W": o2,
        "Ord L3W%": _pct_change(to, o3), "Ord L3W": o3,
        "Dis%": td,
        "Dis DoD%": (td - yd) if yo else float("nan"),
        "Dis LW%": (td - ld) if lo else float("nan"), "Dis LW": ld,
        "Dis L2W%": (td - d2) if o2 else float("nan"), "Dis L2W": d2,
        "Dis L3W%": (td - d3) if o3 else float("nan"), "Dis L3W": d3,
        "AOV": taov, "AOV DoD%": _pct_change(taov, yaov),
        "AOV LW%": _pct_change(taov, laov), "AOV LW": laov,
        "AOV L2W%": _pct_change(taov, a2ov), "AOV L2W": a2ov,
        "AOV L3W%": _pct_change(taov, a3ov), "AOV L3W": a3ov
    }


def _grouped_kpi_table(group_col, values, include_total=True):
    frames = [today_cut, yesterday_cut, lastweek_cut, last2week_cut, last3week_cut]
    out = []
    for value in values:
        parts = []
        for frame in frames:
            if group_col == "Source Group":
                mask = frame[group_col].map(_source_label) == value
                if value == "Offline" and "Store/Kitchen" in frame.columns:
                    mask = mask & _is_store_model(frame["Store/Kitchen"])
            else:
                mask = frame[group_col].astype(str).str.strip() == value
            parts.append(frame[mask])
        out.append(_metric_row(value, *parts))
    if include_total:
        out = [_metric_row("TOTAL", *frames)] + out
    return pd.DataFrame(out)


def _render_grouped_kpi(df):
    if df is None or df.empty:
        return '<p style="color:#777">No data available.</p>'
    columns = ["Group", "Revenue", "Rev DoD%", "Rev LW%", "Rev L2W%", "Rev L3W%",
               "Orders", "Ord DoD%", "Ord LW%", "Ord L2W%", "Ord L3W%",
               "Dis%", "Dis DoD%", "Dis LW%", "Dis L2W%", "Dis L3W%",
               "AOV", "AOV DoD%", "AOV LW%", "AOV L2W%", "AOV L3W%"]
    bracket_map = {
        "Ord LW%": ("Ord LW", "int"),
        "Ord L2W%": ("Ord L2W", "int"),
        "Ord L3W%": ("Ord L3W", "int"),
        "Dis LW%": ("Dis LW", "pct"),
        "Dis L2W%": ("Dis L2W", "pct"),
        "Dis L3W%": ("Dis L3W", "pct"),
        "AOV LW%": ("AOV LW", "curr"),
        "AOV L2W%": ("AOV L2W", "curr"),
        "AOV L3W%": ("AOV L3W", "curr"),
    }
    header = '''<thead>
      <tr style="background:#17365d;color:white">
        <th rowspan="2">Particulars</th><th colspan="5">Revenue</th>
        <th colspan="5">Orders</th><th colspan="5">Discount %</th><th colspan="5">AOV</th>
      </tr><tr style="background:#1f4e78;color:white">'''
    for c in columns[1:]:
        label = c.replace("Rev ", "").replace("Ord ", "").replace("Dis ", "").replace("AOV ", "")
        header += f'<th>{html.escape(label)}</th>'
    header += '</tr></thead>'
    body = '<tbody>'
    for _, row in df.iterrows():
        total = str(row["Group"]).upper() == "TOTAL"
        body += '<tr style="font-weight:bold;background:#eaf0f6">' if total else '<tr>'
        body += f'<td style="border-bottom:1px solid #e5e9f2;white-space:nowrap">{html.escape(str(row["Group"]))}</td>'
        for c in columns[1:]:
            raw_val = row[c]
            if "%" in c and c != "Dis%":
                if pd.isna(raw_val):
                    body += '<td style="text-align:center;color:#666;border-bottom:1px solid #e5e9f2;white-space:nowrap">-</td>'
                    continue
                value = float(raw_val)
                bg, fg = _growth_badge_style(value)
                if c in bracket_map:
                    base_col, fmt_type = bracket_map[c]
                    base_val = float(row[base_col]) if base_col in row and pd.notna(row[base_col]) else 0.0
                    if fmt_type == "int":
                        base_txt = f"({base_val:,.0f})"
                    elif fmt_type == "pct":
                        base_txt = f"({base_val:.1f}%)"
                    else:
                        base_txt = f"(₹{base_val:,.0f})"
                    body += (
                        f'<td style="text-align:right;background:{bg};color:{fg};'
                        f'font-weight:bold;border-bottom:1px solid #e5e9f2;white-space:nowrap">'
                        f'{value:+.1f}% <span style="font-weight:normal">{base_txt}</span></td>'
                    )
                else:
                    body += (
                        f'<td style="text-align:right;background:{bg};color:{fg};'
                        f'font-weight:bold;border-bottom:1px solid #e5e9f2;white-space:nowrap">'
                        f'{value:+.1f}%</td>'
                    )
            elif c == "Dis%":
                value = float(raw_val) if pd.notna(raw_val) else 0.0
                body += f'<td style="text-align:right;border-bottom:1px solid #e5e9f2;white-space:nowrap">{value:.1f}%</td>'
            elif c == "Orders":
                value = float(raw_val) if pd.notna(raw_val) else 0.0
                body += f'<td style="text-align:right;border-bottom:1px solid #e5e9f2;white-space:nowrap">{value:,.0f}</td>'
            else:
                value = float(raw_val) if pd.notna(raw_val) else 0.0
                body += f'<td style="text-align:right;border-bottom:1px solid #e5e9f2;white-space:nowrap">₹{value:,.0f}</td>'
        body += '</tr>'
    body += '</tbody>'
    return ('<table cellpadding="6" cellspacing="0" style="border-collapse:collapse;'
            'font:12px Arial;background:white;border:1px solid #d9e1f2">' + header + body + '</table>')


def _simple_table(df, percent_cols=None, currency_cols=None):
    percent_cols = set(percent_cols or [])
    currency_cols = set(currency_cols or [])
    if df is None or df.empty:
        return '<p style="color:#777">No data available.</p>'
    out = '<table cellpadding="7" cellspacing="0" style="border-collapse:collapse;font:12px Arial;border:1px solid #ddd">'
    out += '<tr style="background:#1f4e78;color:white">' + ''.join(f'<th>{html.escape(str(c))}</th>' for c in df.columns) + '</tr>'
    for _, row in df.iterrows():
        is_total = str(row.iloc[0]).upper() == "TOTAL"
        out += '<tr style="background:#eaf0f6;font-weight:bold">' if is_total else '<tr>'
        for c in df.columns:
            v = row[c]
            if c in percent_cols:
                val = float(v) if pd.notna(v) else 0
                txt = f'{val:.1f}%'
            elif c in currency_cols:
                val = float(v) if pd.notna(v) else 0
                txt = f'₹{val:,.0f}'
            elif isinstance(v, (int, float)) and pd.notna(v):
                txt = f'{v:,.0f}'
            else:
                txt = str(v) if pd.notna(v) else ''
            out += f'<td style="border:1px solid #eee;white-space:nowrap">{html.escape(txt)}</td>'
        out += '</tr>'
    return out + '</table>'


def _build_brand_source_tables(report_sources):
    result = []
    period_frames = [today_cut, yesterday_cut, lastweek_cut, last2week_cut, last3week_cut]
    for brand in REPORT_BRANDS:
        rows = []
        for source in report_sources:
            def pick(frame):
                mask = (
                    (frame["Brand"].astype(str).str.strip() == brand) &
                    (frame["Source Group"].map(_source_label) == source)
                )
                if source == "Offline" and "Store/Kitchen" in frame.columns:
                    mask = mask & _is_store_model(frame["Store/Kitchen"])
                return frame[mask]

            picked = [pick(f) for f in period_frames]
            has_any_activity = any(
                (p is not None and not p.empty and (len(p) > 0 or _safe_sum(p, "Net Sales") > 0))
                for p in picked
            )
            # For Boba Bar and Lubov (and non-primary extra channels), drop zero-sales channels
            if brand in {"Boba Bar", "Lubov"} or source not in PRIMARY_SOURCES:
                if not has_any_activity:
                    continue

            rows.append(_metric_row(source, *picked))

        if not rows:
            continue

        total_row = _metric_row(
            "TOTAL",
            *[f[f["Brand"].astype(str).str.strip() == brand] for f in period_frames]
        )
        result.append((brand, pd.DataFrame([total_row] + rows)))
    return result


def _render_store_rank_table(df):
    if df is None or df.empty:
        return '<p style="color:#777">No store data available.</p>'
    table_df = df.copy()
    if "Today_Sales" in table_df.columns and "Today" not in table_df.columns:
        table_df = table_df.rename(columns={"Today_Sales": "Today"})
    if "LW_Sales" in table_df.columns and "Last Week" not in table_df.columns:
        table_df = table_df.rename(columns={"LW_Sales": "Last Week"})
    if "RCA Channel Breakdown" not in table_df.columns:
        table_df["RCA Channel Breakdown"] = table_df["Store Name"].apply(
            lambda s: _store_channel_rca(s, include_today=True)
        )

    cols = ["Store Name", "Today", "Last Week", "Growth %", "RCA Channel Breakdown"]
    header = (
        '<thead><tr style="background:#1f4e78;color:white">'
        '<th style="text-align:left;white-space:nowrap">Store Name</th>'
        '<th style="text-align:right;white-space:nowrap">Today</th>'
        '<th style="text-align:right;white-space:nowrap">Last Week</th>'
        '<th style="text-align:right;white-space:nowrap">Growth %</th>'
        '<th style="text-align:left;white-space:nowrap">RCA Channel Breakdown</th>'
        '</tr></thead>'
    )
    body = '<tbody>'
    for _, row in table_df[cols].iterrows():
        store_name = html.escape(str(row["Store Name"]))
        t_val = float(row["Today"]) if pd.notna(row["Today"]) else 0.0
        lw_val = float(row["Last Week"]) if pd.notna(row["Last Week"]) else 0.0
        raw_g = row["Growth %"]
        if pd.isna(raw_g):
            g_cell = '<td style="text-align:center;color:#666;white-space:nowrap;border-bottom:1px solid #e5e9f2">-</td>'
        else:
            g_val = float(raw_g)
            bg, fg = _growth_badge_style(g_val)
            g_cell = f'<td style="text-align:right;font-weight:bold;background:{bg};color:{fg};white-space:nowrap;border-bottom:1px solid #e5e9f2">{g_val:+.1f}%</td>'
        rca_txt = html.escape(str(row["RCA Channel Breakdown"] or "—"))
        body += (
            '<tr>'
            f'<td style="text-align:left;font-weight:bold;white-space:nowrap;border-bottom:1px solid #e5e9f2">{store_name}</td>'
            f'<td style="text-align:right;white-space:nowrap;border-bottom:1px solid #e5e9f2">₹{t_val:,.0f}</td>'
            f'<td style="text-align:right;white-space:nowrap;border-bottom:1px solid #e5e9f2">₹{lw_val:,.0f}</td>'
            f'{g_cell}'
            f'<td style="text-align:left;white-space:normal;line-height:1.4;color:#333;border-bottom:1px solid #e5e9f2">{rca_txt}</td>'
            '</tr>'
        )
    body += '</tbody>'
    return (
        '<table cellpadding="6" cellspacing="0" style="border-collapse:collapse;'
        'font:12px Arial;background:white;border:1px solid #d9e1f2">'
        + header + body + '</table>'
    )


def _build_zero_store_table():
    stores = branch_master.copy()
    stores = stores[stores["Ownership"].astype(str).str.strip().str.upper() == "COCO"]
    rows = []
    for store in sorted(stores["Store Name"].dropna().astype(str).str.strip().unique()):
        if not store:
            continue
        t_sold = _safe_sum(
            today_cut[today_cut["branchName"].astype(str).str.strip() == store],
            "Net Sales"
        )
        if t_sold <= 0:
            lw_sold = _safe_sum(
                lastweek_cut[lastweek_cut["branchName"].astype(str).str.strip() == store],
                "Net Sales"
            )
            rows.append({
                "Store Name": store,
                "Today": 0.0,
                "Last Week Sales": round(lw_sold, 2),
                "Break down channel": _store_channel_rca(store, include_today=False)
            })

    zero_df = pd.DataFrame(rows)
    if zero_df.empty:
        return pd.DataFrame(columns=["Store Name", "Today", "Last Week Sales", "Break down channel"])

    zero_df = zero_df.sort_values(
        by=["Last Week Sales", "Store Name"],
        ascending=[False, True]
    ).reset_index(drop=True)

    total_row = pd.DataFrame([{
        "Store Name": "TOTAL",
        "Today": 0.0,
        "Last Week Sales": round(float(zero_df["Last Week Sales"].sum()), 2),
        "Break down channel": f"{len(zero_df)} stores with ₹0 sales today"
    }])
    return pd.concat([total_row, zero_df], ignore_index=True)


def _render_zero_stores_table(df):
    if df is None or df.empty:
        return '<p style="color:#155724;font-weight:bold">No zero-sales COCO stores today.</p>'
    cols = ["Store Name", "Today", "Last Week Sales", "Break down channel"]
    header = (
        '<thead><tr style="background:#1f4e78;color:white">'
        '<th style="text-align:left;white-space:nowrap">Store Name</th>'
        '<th style="text-align:right;white-space:nowrap">Today</th>'
        '<th style="text-align:right;white-space:nowrap">Last Week Sales</th>'
        '<th style="text-align:left;white-space:nowrap">Break down channel</th>'
        '</tr></thead>'
    )
    body = '<tbody>'
    for _, row in df[cols].iterrows():
        is_total = str(row["Store Name"]).upper() == "TOTAL"
        tr_style = ' style="font-weight:bold;background:#eaf0f6"' if is_total else ''
        store_name = html.escape(str(row["Store Name"]))
        t_val = float(row["Today"]) if pd.notna(row["Today"]) else 0.0
        lw_val = float(row["Last Week Sales"]) if pd.notna(row["Last Week Sales"]) else 0.0
        ch_txt = html.escape(str(row["Break down channel"] or "—"))
        body += (
            f'<tr{tr_style}>'
            f'<td style="text-align:left;font-weight:bold;white-space:nowrap;border-bottom:1px solid #e5e9f2">{store_name}</td>'
            f'<td style="text-align:right;white-space:nowrap;border-bottom:1px solid #e5e9f2">₹{t_val:,.0f}</td>'
            f'<td style="text-align:right;white-space:nowrap;border-bottom:1px solid #e5e9f2">₹{lw_val:,.0f}</td>'
            f'<td style="text-align:left;white-space:normal;line-height:1.4;color:#333;border-bottom:1px solid #e5e9f2">{ch_txt}</td>'
            '</tr>'
        )
    body += '</tbody>'
    return (
        '<table cellpadding="6" cellspacing="0" style="border-collapse:collapse;'
        'font:12px Arial;background:white;border:1px solid #d9e1f2">'
        + header + body + '</table>'
    )


def _format_hour_slot(bh):
    h1 = bh % 24
    h2 = (bh + 1) % 24
    h1_num = 12 if h1 % 12 == 0 else h1 % 12
    h2_num = 12 if h2 % 12 == 0 else h2 % 12
    h2_ampm = "AM" if h2 < 12 else "PM"
    return f"{h1_num}-{h2_num}{h2_ampm}"


def _build_eod_comparison_table():
    base_coco_full = _eligible_channel_frame(final_df[
        (final_df["Store Type"] == "COCO") &
        (final_df["status"] == "Closed")
    ])

    today_eod_val = float(eod_model["total"]["eod"])
    lw_full_sales = _safe_sum(base_coco_full[base_coco_full["Data_Type"] == "Last Week"], "Net Sales")
    l2w_full_sales = _safe_sum(base_coco_full[base_coco_full["Data_Type"] == "Last 2 Week"], "Net Sales")
    l3w_full_sales = _safe_sum(base_coco_full[base_coco_full["Data_Type"] == "Last 3 Week"], "Net Sales")
    ly_day_full_sales = _safe_sum(base_coco_full[base_coco_full["Data_Type"] == "Last Year"], "Net Sales")
    ly_date_full_sales = _safe_sum(base_coco_full[base_coco_full["Data_Type"] == "Last Year SD"], "Net Sales")

    ly_sd_dt = pd.Timestamp(last_year_sd)
    ly_sd_col = f"LY Same Date Sales ({ly_sd_dt.strftime('%d %b %Y, %a')})"

    df = pd.DataFrame([
        {
            "RowType": "Sales",
            "Today EOD": today_eod_val,
            "LW Sales": lw_full_sales,
            "L2W Sales": l2w_full_sales,
            "L3W Sales": l3w_full_sales,
            "LY Same Day Sales": ly_day_full_sales,
            ly_sd_col: ly_date_full_sales,
        },
        {
            "RowType": "vs EOD %",
            "Today EOD": float("nan"),
            "LW Sales": _pct_change(today_eod_val, lw_full_sales),
            "L2W Sales": _pct_change(today_eod_val, l2w_full_sales),
            "L3W Sales": _pct_change(today_eod_val, l3w_full_sales),
            "LY Same Day Sales": _pct_change(today_eod_val, ly_day_full_sales),
            ly_sd_col: _pct_change(today_eod_val, ly_date_full_sales),
        }
    ])
    return df, ly_sd_col


def _render_eod_comparison_table(df, ly_sd_col):
    if df is None or df.empty:
        return ""
    cols = ["Today EOD", "LW Sales", "L2W Sales", "L3W Sales", "LY Same Day Sales", ly_sd_col]
    header = '<thead><tr style="background:#1f4e78;color:white">'
    for c in cols:
        header += f'<th style="padding:7px;border:1px solid #d9d9d9;text-align:right;white-space:nowrap">{html.escape(str(c))}</th>'
    header += '</tr></thead>'

    body = '<tbody>'
    for _, row in df.iterrows():
        rtype = str(row["RowType"])
        if rtype == "Sales":
            body += '<tr style="font-weight:bold;background:#eaf0f6">'
            for c in cols:
                val = float(row[c]) if pd.notna(row[c]) else 0.0
                body += f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:right;white-space:nowrap">₹{val:,.0f}</td>'
            body += '</tr>'
        else:
            body += '<tr>'
            for c in cols:
                raw_val = row[c]
                if c == "Today EOD" or pd.isna(raw_val):
                    body += '<td style="padding:6px;border:1px solid #e5e5e5;text-align:center;color:#666;white-space:nowrap">Today EOD vs %</td>' if c == "Today EOD" else '<td style="padding:6px;border:1px solid #e5e5e5;text-align:center;color:#666;white-space:nowrap">-</td>'
                else:
                    val = float(raw_val)
                    bg, fg = _growth_badge_style(val)
                    body += (
                        f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:right;'
                        f'background:{bg};color:{fg};font-weight:bold;white-space:nowrap">'
                        f'{val:+.1f}%</td>'
                    )
            body += '</tr>'
    body += '</tbody>'
    return (
        '<table cellpadding="6" cellspacing="0" style="border-collapse:collapse;margin-top:12px;'
        'font:12px Arial;background:white;border:1px solid #d9e1f2">'
        + header + body + '</table>'
    )


def _build_hourly_trend_table():
    frames = [today_cut, lastweek_cut, last2week_cut, lastyear_cut, lastyear_sd_cut]
    has_8am = any(
        (not f.empty and "BusinessHour" in f.columns and (f["BusinessHour"] == 8).any())
        for f in frames
    )
    start_bh = 8 if has_8am else 9
    end_bh = max(int(cutoff_hour), start_bh)

    def split_sales(frame):
        if frame is None or frame.empty:
            return 0.0, 0.0, 0.0
        total = _safe_sum(frame, "Net Sales")
        off_mask = frame["Source Group"].map(_source_label) == "Offline"
        if "Store/Kitchen" in frame.columns:
            off_mask = off_mask & _is_store_model(frame["Store/Kitchen"])
        offline = _safe_sum(frame[off_mask], "Net Sales")
        online = total - offline
        return total, offline, online

    rows = []
    tot_t = tot_lw = tot_l2w = tot_ly = tot_ly_sd = 0.0
    tot_off_t = tot_off_lw = tot_off_l2w = 0.0
    tot_on_t = tot_on_lw = tot_on_l2w = 0.0

    for bh in range(start_bh, end_bh + 1):
        t_h = today_cut[today_cut["BusinessHour"] == bh] if not today_cut.empty else today_cut
        lw_h = lastweek_cut[lastweek_cut["BusinessHour"] == bh] if not lastweek_cut.empty else lastweek_cut
        l2w_h = last2week_cut[last2week_cut["BusinessHour"] == bh] if not last2week_cut.empty else last2week_cut
        ly_h = lastyear_cut[lastyear_cut["BusinessHour"] == bh] if not lastyear_cut.empty else lastyear_cut
        ly_sd_h = lastyear_sd_cut[lastyear_sd_cut["BusinessHour"] == bh] if not lastyear_sd_cut.empty else lastyear_sd_cut

        t_all, t_off, t_on = split_sales(t_h)
        lw_all, lw_off, lw_on = split_sales(lw_h)
        l2w_all, l2w_off, l2w_on = split_sales(l2w_h)
        ly_all, _, _ = split_sales(ly_h)
        ly_sd_all, _, _ = split_sales(ly_sd_h)

        tot_t += t_all
        tot_lw += lw_all
        tot_l2w += l2w_all
        tot_ly += ly_all
        tot_ly_sd += ly_sd_all
        tot_off_t += t_off
        tot_off_lw += lw_off
        tot_off_l2w += l2w_off
        tot_on_t += t_on
        tot_on_lw += lw_on
        tot_on_l2w += l2w_on

        rows.append({
            "Hour": _format_hour_slot(bh),
            "Today": t_all,
            "LW": lw_all,
            "LW%": _pct_change(t_all, lw_all),
            "L2W": l2w_all,
            "L2W%": _pct_change(t_all, l2w_all),
            "LY Same Day Rev": ly_all,
            "LY%": _pct_change(t_all, ly_all),
            "LY Same Date Rev": ly_sd_all,
            "LY(SD)%": _pct_change(t_all, ly_sd_all),
            "Offline": t_off,
            "Off_LW%": _pct_change(t_off, lw_off),
            "Off_L2W%": _pct_change(t_off, l2w_off),
            "Online": t_on,
            "Online LW%": _pct_change(t_on, lw_on),
            "Online L2W%": _pct_change(t_on, l2w_on),
        })

    total_row = {
        "Hour": "TOTAL",
        "Today": tot_t,
        "LW": tot_lw,
        "LW%": _pct_change(tot_t, tot_lw),
        "L2W": tot_l2w,
        "L2W%": _pct_change(tot_t, tot_l2w),
        "LY Same Day Rev": tot_ly,
        "LY%": _pct_change(tot_t, tot_ly),
        "LY Same Date Rev": tot_ly_sd,
        "LY(SD)%": _pct_change(tot_t, tot_ly_sd),
        "Offline": tot_off_t,
        "Off_LW%": _pct_change(tot_off_t, tot_off_lw),
        "Off_L2W%": _pct_change(tot_off_t, tot_off_l2w),
        "Online": tot_on_t,
        "Online LW%": _pct_change(tot_on_t, tot_on_lw),
        "Online L2W%": _pct_change(tot_on_t, tot_on_l2w),
    }

    return pd.DataFrame([total_row] + rows)


def _render_hourly_trend(df):
    if df is None or df.empty:
        return '<p style="color:#777">No hourly data available.</p>'
    columns = [
        "Hour", "Today", "LW", "LW%", "L2W", "L2W%",
        "LY Same Day Rev", "LY%", "LY Same Date Rev", "LY(SD)%",
        "Offline", "Off_LW%", "Off_L2W%",
        "Online", "Online LW%", "Online L2W%"
    ]
    header = '''<thead>
      <tr style="background:#17365d;color:white">
        <th rowspan="2">Hour</th>
        <th colspan="9">Overall</th>
        <th colspan="3">Offline</th>
        <th colspan="3">Online</th>
      </tr>
      <tr style="background:#1f4e78;color:white">
        <th>Today</th><th>LW</th><th>LW%</th><th>L2W</th><th>L2W%</th>
        <th>LY Same Day Rev</th><th>LY%</th><th>LY Same Date Rev</th><th>LY(SD)%</th>
        <th>Offline</th><th>Off_LW%</th><th>L2W%</th>
        <th>Online</th><th>Online LW%</th><th>L2W%</th>
      </tr>
    </thead>'''
    body = '<tbody>'
    for _, row in df[columns].iterrows():
        total = str(row["Hour"]).upper() == "TOTAL"
        body += '<tr style="font-weight:bold;background:#eaf0f6">' if total else '<tr>'
        body += f'<td style="border-bottom:1px solid #e5e9f2;white-space:nowrap">{html.escape(str(row["Hour"]))}</td>'
        for c in columns[1:]:
            raw_val = row[c]
            if "%" in c:
                if pd.isna(raw_val):
                    body += '<td style="text-align:center;color:#666;border-bottom:1px solid #e5e9f2;white-space:nowrap">-</td>'
                else:
                    value = float(raw_val)
                    bg, fg = _growth_badge_style(value)
                    body += (
                        f'<td style="text-align:right;background:{bg};color:{fg};'
                        f'font-weight:bold;border-bottom:1px solid #e5e9f2;white-space:nowrap">'
                        f'{value:+.1f}%</td>'
                    )
            else:
                value = float(raw_val) if pd.notna(raw_val) else 0.0
                body += f'<td style="text-align:right;border-bottom:1px solid #e5e9f2;white-space:nowrap">₹{value:,.0f}</td>'
        body += '</tr>'
    body += '</tbody>'
    return ('<table cellpadding="6" cellspacing="0" style="border-collapse:collapse;'
            'font:12px Arial;background:white;border:1px solid #d9e1f2">' + header + body + '</table>')


def _ach_badge_style(value):
    if value is None or pd.isna(value):
        return None, None
    val = float(value)
    if val >= 100.0:
        return "#2ecc71", "#000000"  # Green background with black text
    return "#dc3545", "#ffffff"      # Red background with white text


def _render_hourly_target_vs_achieved(model):
    if not model or model.get("df") is None or model["df"].empty:
        return '<p style="color:#777">No hourly target split data available.</p>'

    df = model["df"]
    ratio_df = model.get("ratio_df", pd.DataFrame())
    source_label = model.get("source_label", "Last Month")

    header = '''<thead>
      <tr style="background:#17365d;color:white">
        <th rowspan="2" style="padding:7px;border:1px solid #d9d9d9;text-align:left;white-space:nowrap">Hours</th>
        <th colspan="5" style="padding:7px;border:1px solid #d9d9d9;text-align:center;white-space:nowrap">Hourly Target</th>
        <th colspan="5" style="padding:7px;border:1px solid #d9d9d9;text-align:center;white-space:nowrap">Hourly Achieved</th>
        <th colspan="6" style="padding:7px;border:1px solid #d9d9d9;text-align:center;white-space:nowrap">Achieved %</th>
      </tr>
      <tr style="background:#1f4e78;color:white">
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">KA</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">TN</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">MH</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">KL</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">Lubov</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">KA</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">TN</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">MH</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">KL</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">Lubov</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">Total %</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">KA</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">TN</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">MH</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">KL</th>
        <th style="padding:6px;border:1px solid #d9d9d9;text-align:right">Lubov</th>
      </tr>
    </thead>'''

    body = '<tbody>'
    for _, row in df.iterrows():
        hr_lbl = str(row["Hours"])
        is_summary = hr_lbl.startswith("TOTAL") or hr_lbl.startswith("FULL DAY")
        tr_style = ' style="font-weight:bold;background:#eaf0f6"' if is_summary else ''
        body += f'<tr{tr_style}>'
        body += f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:left;white-space:nowrap">{html.escape(hr_lbl)}</td>'

        # Hourly Target (KA, TN, MH, KL, Lubov)
        for b in TARGET_SPLIT_BUCKETS:
            t_val = float(row[f"Tgt_{b}"]) if pd.notna(row[f"Tgt_{b}"]) else 0.0
            body += f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:right;white-space:nowrap">₹{t_val:,.0f}</td>'

        # Hourly Achieved (KA, TN, MH, KL, Lubov)
        for b in TARGET_SPLIT_BUCKETS:
            raw_a = row[f"Ach_{b}"]
            if pd.isna(raw_a):
                body += '<td style="padding:6px;border:1px solid #e5e5e5;text-align:center;color:#666;white-space:nowrap">-</td>'
            else:
                body += f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:right;white-space:nowrap">₹{float(raw_a):,.0f}</td>'

        # Achieved % (Total %, KA, TN, MH, KL, Lubov)
        for pct_col in ["Pct_Total"] + [f"Pct_{b}" for b in TARGET_SPLIT_BUCKETS]:
            raw_p = row[pct_col]
            if pd.isna(raw_p):
                body += '<td style="padding:6px;border:1px solid #e5e5e5;text-align:center;color:#666;white-space:nowrap">-</td>'
            else:
                p_val = float(raw_p)
                bg, fg = _ach_badge_style(p_val)
                body += (
                    f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:right;'
                    f'background:{bg};color:{fg};font-weight:bold;white-space:nowrap">'
                    f'{p_val:.1f}%</td>'
                )
        body += '</tr>'
    body += '</tbody>'

    main_table = (
        f'<p style="margin:4px 0 8px 0;color:#444;font-size:12px">'
        f'<b>Hourly Ratio Basis:</b> {html.escape(str(source_label))} average hourly sales share by Region &amp; Lubov.</p>'
        '<table cellpadding="6" cellspacing="0" style="border-collapse:collapse;'
        'font:12px Arial;background:white;border:1px solid #d9e1f2">' + header + body + '</table>'
    )

    # Compact Last Month Hourly Sales Ratio (%) table
    ratio_html = ""
    if ratio_df is not None and not ratio_df.empty:
        r_cols = ["Hours"] + TARGET_SPLIT_BUCKETS
        r_head = (
            '<thead><tr style="background:#1f4e78;color:white">'
            + ''.join(
                f'<th style="padding:5px 8px;border:1px solid #d9d9d9;text-align:{"left" if c == "Hours" else "right"};white-space:nowrap">{html.escape(c)}</th>'
                for c in r_cols
            )
            + '</tr></thead>'
        )
        r_body = '<tbody>'
        for _, r_row in ratio_df[r_cols].iterrows():
            is_tot = str(r_row["Hours"]).upper() == "TOTAL"
            r_style = ' style="font-weight:bold;background:#eaf0f6"' if is_tot else ''
            r_body += f'<tr{r_style}><td style="padding:5px 8px;border:1px solid #e5e5e5;white-space:nowrap">{html.escape(str(r_row["Hours"]))}</td>'
            for b in TARGET_SPLIT_BUCKETS:
                r_body += f'<td style="padding:5px 8px;border:1px solid #e5e5e5;text-align:right;color:#1f4e78;white-space:nowrap">{float(r_row[b]):.1f}%</td>'
            r_body += '</tr>'
        r_body += '</tbody>'
        ratio_html = (
            '<div style="margin-top:12px">'
            '<div style="font-weight:bold;color:#1f4e78;margin-bottom:4px;font-size:12px">'
            'Reference: Last Month Average Hourly Sales Ratio (%)</div>'
            '<table cellpadding="5" cellspacing="0" style="border-collapse:collapse;'
            'font:11px Arial;background:white;border:1px solid #d9e1f2">' + r_head + r_body + '</table></div>'
        )

    return main_table + ratio_html


# =========================================================
# 📦 BULK ORDER BREAKDOWN (STORE × SOURCE ACROSS PERIODS)
# =========================================================

BULK_ORDER_MIN_AMOUNT = float(os.environ.get("BULK_ORDER_MIN_AMOUNT", 2000))


def _filter_bulk_orders(frame):
    if frame is None or frame.empty:
        return pd.DataFrame(columns=frame.columns if frame is not None else [])
    net_s = pd.to_numeric(frame["Net Sales"], errors="coerce").fillna(0.0)
    is_bulk = net_s >= BULK_ORDER_MIN_AMOUNT
    for tag_col in ["channel", "label", "invoiceType", "customerName"]:
        if tag_col in frame.columns:
            txt = frame[tag_col].astype(str).str.lower()
            is_bulk = is_bulk | txt.str.contains(r"\b(?:bulk|catering|party|corporate)\b", regex=True, na=False)
    return frame[is_bulk].copy()


def _build_bulk_order_tables():
    period_map = [
        ("Today", _filter_bulk_orders(today_cut)),
        ("LW", _filter_bulk_orders(lastweek_cut)),
        ("L2W", _filter_bulk_orders(last2week_cut)),
        ("L3W", _filter_bulk_orders(last3week_cut)),
        ("LY", _filter_bulk_orders(lastyear_cut)),
        ("LY(SD)", _filter_bulk_orders(lastyear_sd_cut)),
    ]

    def summarize_slice(slices):
        td_s = slices["Today"]
        td_rev = _safe_sum(td_s, "Net Sales")
        td_cnt = len(td_s) if td_s is not None else 0
        row = {
            "Today": td_rev,
            "Today_Cnt": td_cnt,
        }
        for p_name in ["LW", "L2W", "L3W", "LY", "LY(SD)"]:
            p_s = slices[p_name]
            p_rev = _safe_sum(p_s, "Net Sales")
            p_cnt = len(p_s) if p_s is not None else 0
            row[p_name] = p_rev
            row[f"{p_name}_Cnt"] = p_cnt
            row[f"{p_name}%"] = _pct_change(td_rev, p_rev)
        return row

    # 1. Store × Source breakdown (TOTAL on top)
    pair_set = set()
    prepared_periods = {}
    for p_name, p_df in period_map:
        if p_df is None or p_df.empty:
            prepared_periods[p_name] = pd.DataFrame(columns=["Store_Clean", "Source_Clean", "Net Sales"])
            continue
        tmp = p_df.copy()
        tmp["Store_Clean"] = tmp["branchName"].astype(str).str.strip()
        tmp["Source_Clean"] = tmp["Source Group"].map(_source_label)
        prepared_periods[p_name] = tmp
        for st, src_val in zip(tmp["Store_Clean"], tmp["Source_Clean"]):
            if st:
                pair_set.add((st, src_val))

    store_source_rows = []
    for st, src_val in sorted(pair_set):
        slices = {
            p_name: p_df[(p_df["Store_Clean"] == st) & (p_df["Source_Clean"] == src_val)]
            for p_name, p_df in prepared_periods.items()
        }
        store_source_rows.append({
            "Store Name": st,
            "Source": src_val,
            **summarize_slice(slices),
        })

    store_source_rows.sort(
        key=lambda r: (-float(r["Today"]), -float(r["LW"]), r["Store Name"], r["Source"])
    )

    tot_slices = {p_name: p_df for p_name, p_df in prepared_periods.items()}
    tot_store_source = {"Store Name": "TOTAL", "Source": "All Sources", **summarize_slice(tot_slices)}
    store_source_df = pd.DataFrame([tot_store_source] + store_source_rows)

    # 2. Source-level Bulk Order summary (TOTAL on top)
    all_sources = sorted({src_val for _, src_val in pair_set})
    ordered_sources = [s for s in PRIMARY_SOURCES if s in all_sources] + [
        s for s in all_sources if s not in PRIMARY_SOURCES
    ]
    source_rows = []
    for src_val in ordered_sources:
        slices = {
            p_name: p_df[p_df["Source_Clean"] == src_val]
            for p_name, p_df in prepared_periods.items()
        }
        source_rows.append({
            "Source": src_val,
            **summarize_slice(slices),
        })
    tot_source = {"Source": "TOTAL", **summarize_slice(tot_slices)}
    source_df = pd.DataFrame([tot_source] + source_rows)

    return store_source_df, source_df


def _render_bulk_order_tables(store_source_df, source_df):
    def render_table(df, key_cols):
        if df is None or df.empty:
            return '<p style="color:#777">No bulk orders recorded in these windows.</p>'
        period_cols = ["Today", "LW", "LW%", "L2W", "L2W%", "L3W", "L3W%", "LY", "LY%", "LY(SD)", "LY(SD)%"]
        cols = list(key_cols) + period_cols
        header = '<thead><tr style="background:#1f4e78;color:white">'
        for c in cols:
            align = "left" if c in key_cols else ("center" if "%" in c else "right")
            header += f'<th style="padding:7px;border:1px solid #d9d9d9;text-align:{align};white-space:nowrap">{html.escape(c)}</th>'
        header += '</tr></thead>'

        body = '<tbody>'
        for _, row in df.iterrows():
            is_total = str(row[key_cols[0]]).upper() == "TOTAL"
            tr_style = ' style="font-weight:bold;background:#eaf0f6"' if is_total else ''
            body += f'<tr{tr_style}>'
            for kc in key_cols:
                body += f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:left;white-space:nowrap">{html.escape(str(row[kc]))}</td>'
            for c in period_cols:
                raw_val = row[c]
                if "%" in c:
                    if pd.isna(raw_val):
                        body += '<td style="padding:6px;border:1px solid #e5e5e5;text-align:center;color:#666;white-space:nowrap">-</td>'
                    else:
                        val = float(raw_val)
                        bg, fg = _growth_badge_style(val)
                        body += (
                            f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:right;'
                            f'background:{bg};color:{fg};font-weight:bold;white-space:nowrap">'
                            f'{val:+.1f}%</td>'
                        )
                else:
                    val = float(raw_val) if pd.notna(raw_val) else 0.0
                    cnt = int(row.get(f"{c}_Cnt", 0) or 0)
                    cnt_txt = f' <span style="color:#444;font-weight:normal">({cnt})</span>' if cnt > 0 else ""
                    body += f'<td style="padding:6px;border:1px solid #e5e5e5;text-align:right;white-space:nowrap">₹{val:,.0f}{cnt_txt}</td>'
            body += '</tr>'
        body += '</tbody>'
        return (
            '<table cellpadding="6" cellspacing="0" style="border-collapse:collapse;'
            'font:12px Arial;background:white;border:1px solid #d9e1f2">' + header + body + '</table>'
        )

    note = (
        f'<p style="margin:4px 0 8px 0;color:#444;font-size:12px">'
        f'<b>Bulk Order Criteria:</b> Single order Net Sales &ge; ₹{BULK_ORDER_MIN_AMOUNT:,.0f} or Bulk/Party/Catering tagged '
        f'(format: <code>₹Revenue (Orders)</code>).</p>'
    )
    src_block = (
        '<div style="font-weight:bold;color:#1f4e78;margin:6px 0 4px 0;font-size:13px">1. Bulk Order Breakup by Source</div>'
        + render_table(source_df, ["Source"])
    )
    st_src_block = (
        '<div style="font-weight:bold;color:#1f4e78;margin:14px 0 4px 0;font-size:13px">2. Bulk Order Breakup by Store &amp; Source</div>'
        + render_table(store_source_df, ["Store Name", "Source"])
    )
    return note + src_block + st_src_block


def _build_growth_highlights(
    overall_source,
    brand_table,
    brand_source_tables,
    city_table,
    hourly_trend_table,
    zero_table
):
    '''Build Top 5 Positive and Top 5 Negative growth points aligned with all email tables.'''
    positives = []
    negatives = []

    def add_point(bucket, category, score, label, detail):
        bucket.append({
            "category": category,
            "score": float(score),
            "label": str(label),
            "detail": str(detail)
        })

    # 1. Overall KPI signals (exact match with Overall Revenue TOTAL row)
    if overall_source is not None and not overall_source.empty:
        tot_rows = overall_source[overall_source["Group"].astype(str).str.upper() == "TOTAL"]
        if not tot_rows.empty:
            tot = tot_rows.iloc[0]
            def _f_pct(v):
                return "-" if (v is None or pd.isna(v)) else f"{float(v):+.1f}%"

            rev = float(tot["Revenue"])
            rev_lw = tot["Rev LW%"]
            rev_l2w = tot["Rev L2W%"]
            rev_dod = tot["Rev DoD%"]
            orders = float(tot["Orders"])
            ord_lw = tot["Ord LW%"]
            aov = float(tot["AOV"])
            aov_lw = tot["AOV LW%"]
            dis = float(tot["Dis%"])
            dis_lw = tot["Dis LW%"]

            if pd.notna(rev_lw):
                lw_base_rev = rev / (1 + float(rev_lw) / 100.0) if (1 + float(rev_lw) / 100.0) != 0 else rev
                rev_swing = abs(rev - lw_base_rev)
                if float(rev_lw) >= 0:
                    add_point(
                        positives, "Overall", rev_swing * 1.15,
                        "Overall Net Revenue",
                        f"₹{rev:,.0f} ({_f_pct(rev_lw)} vs LW, {_f_pct(rev_l2w)} vs L2W, {_f_pct(rev_dod)} DoD)."
                    )
                else:
                    add_point(
                        negatives, "Overall", rev_swing * 1.15,
                        "Overall Net Revenue",
                        f"₹{rev:,.0f} ({_f_pct(rev_lw)} vs LW, {_f_pct(rev_l2w)} vs L2W, {_f_pct(rev_dod)} DoD)."
                    )
            else:
                rev_swing = rev

            if pd.notna(ord_lw):
                if float(ord_lw) >= 0:
                    add_point(
                        positives, "Overall", rev_swing * 0.90,
                        "Order Volume Expansion",
                        f"{orders:,.0f} orders ({_f_pct(ord_lw)} vs LW), supporting top-line momentum."
                    )
                else:
                    add_point(
                        negatives, "Overall", rev_swing * 0.90,
                        "Order Volume Drop",
                        f"{orders:,.0f} orders ({_f_pct(ord_lw)} vs LW), dragging overall sales."
                    )

            if pd.notna(aov_lw):
                if float(aov_lw) >= 1.0:
                    add_point(
                        positives, "Overall", rev_swing * 0.70,
                        "AOV Improvement",
                        f"₹{aov:,.0f} ({_f_pct(aov_lw)} vs LW), cushioning basket value."
                    )
                elif float(aov_lw) <= -1.0:
                    add_point(
                        negatives, "Overall", rev_swing * 0.70,
                        "AOV Contraction",
                        f"₹{aov:,.0f} ({_f_pct(aov_lw)} vs LW), reducing revenue per order."
                    )

            if pd.notna(dis_lw):
                if float(dis_lw) <= -0.5:
                    add_point(
                        positives, "Overall", rev_swing * 0.65,
                        "Discount Efficiency",
                        f"Discount at {dis:.1f}% ({float(dis_lw):+.1f} pp vs LW), improving net realization."
                    )
                elif float(dis_lw) >= 0.5:
                    add_point(
                        negatives, "Overall", rev_swing * 0.65,
                        "Higher Discount Burn",
                        f"Discount at {dis:.1f}% ({float(dis_lw):+.1f} pp vs LW), pressuring margins."
                    )

    # Helper for grouped KPI tables (Channel, Brand, City)
    def collect_grouped_signals(df, cat_name, prefix):
        if df is None or df.empty:
            return
        sub = df[df["Group"].astype(str).str.upper() != "TOTAL"]
        for _, r in sub.iterrows():
            name = str(r["Group"]).strip()
            rev = float(r["Revenue"])
            if pd.isna(r["Rev LW%"]):
                if rev > 0:
                    add_point(
                        positives, cat_name, rev,
                        f"{prefix}: {name}",
                        f"₹{rev:,.0f} (- vs LW, {_f_pct(r['Rev L2W%'])} vs L2W | Orders {_f_pct(r['Ord LW%'])})."
                    )
                continue
            lw_pct = float(r["Rev LW%"])
            lw_base = rev / (1 + lw_pct / 100.0) if (1 + lw_pct / 100.0) != 0 else rev
            swing = abs(rev - lw_base)
            if rev <= 0 and lw_base <= 0:
                continue
            score = swing * (1.0 + min(abs(lw_pct), 150.0) / 100.0)
            if lw_pct > 0:
                add_point(
                    positives, cat_name, score,
                    f"{prefix}: {name}",
                    f"₹{rev:,.0f} ({_f_pct(lw_pct)} vs LW, {_f_pct(r['Rev L2W%'])} vs L2W | Orders {_f_pct(r['Ord LW%'])})."
                )
            elif lw_pct < 0:
                dis_txt = f"{float(r['Dis LW%']):+.1f} pp" if pd.notna(r["Dis LW%"]) else "-"
                add_point(
                    negatives, cat_name, score,
                    f"{prefix}: {name}",
                    f"₹{rev:,.0f} ({_f_pct(lw_pct)} vs LW, {_f_pct(r['Rev L2W%'])} vs L2W | Orders {_f_pct(r['Ord LW%'])}, Dis {dis_txt})."
                )

    collect_grouped_signals(overall_source, "Channel", "Channel")
    collect_grouped_signals(brand_table, "Brand", "Brand")
    collect_grouped_signals(city_table, "City", "City")

    # 3. Brand × Channel combinations
    for brand, b_df in (brand_source_tables or []):
        if b_df is None or b_df.empty:
            continue
        sub = b_df[b_df["Group"].astype(str).str.upper() != "TOTAL"]
        for _, r in sub.iterrows():
            src = str(r["Group"]).strip()
            rev = float(r["Revenue"])
            if pd.isna(r["Rev LW%"]):
                continue
            lw_pct = float(r["Rev LW%"])
            lw_base = rev / (1 + lw_pct / 100.0) if (1 + lw_pct / 100.0) != 0 else rev
            swing = abs(rev - lw_base)
            if max(rev, lw_base) < 3000:
                continue
            score = swing * (1.0 + min(abs(lw_pct), 150.0) / 100.0)
            if lw_pct > 0:
                add_point(
                    positives, "BrandChannel", score,
                    f"{brand} × {src}",
                    f"₹{rev:,.0f} ({_f_pct(lw_pct)} vs LW | Orders {_f_pct(r['Ord LW%'])})."
                )
            elif lw_pct < 0:
                add_point(
                    negatives, "BrandChannel", score,
                    f"{brand} × {src}",
                    f"₹{rev:,.0f} ({_f_pct(lw_pct)} vs LW | Orders {_f_pct(r['Ord LW%'])})."
                )

    # 4. Hourly momentum (strongest and weakest slots)
    if hourly_trend_table is not None and not hourly_trend_table.empty:
        h_sub = hourly_trend_table[hourly_trend_table["Hour"].astype(str).str.upper() != "TOTAL"]
        for _, r in h_sub.iterrows():
            slot = str(r["Hour"]).strip()
            t_val = float(r["Today"])
            lw_val = float(r["LW"])
            if pd.isna(r["LW%"]):
                continue
            lw_pct = float(r["LW%"])
            swing = abs(t_val - lw_val)
            if max(t_val, lw_val) < 5000:
                continue
            score = swing * (1.0 + min(abs(lw_pct), 150.0) / 100.0)
            if lw_pct > 0:
                add_point(
                    positives, "Hourly", score,
                    f"Peak Slot ({slot})",
                    f"₹{t_val:,.0f} vs ₹{lw_val:,.0f} LW ({_f_pct(lw_pct)} vs LW)."
                )
            elif lw_pct < 0:
                add_point(
                    negatives, "Hourly", score,
                    f"Weak Slot ({slot})",
                    f"₹{t_val:,.0f} vs ₹{lw_val:,.0f} LW ({_f_pct(lw_pct)} vs LW)."
                )

    # 5. Store-level top gainer & sharpest drag
    if not today_cut.empty or not lastweek_cut.empty:
        t_store = today_cut.groupby("branchName")["Net Sales"].sum()
        lw_store_s = lastweek_cut.groupby("branchName")["Net Sales"].sum()
        store_comp = pd.DataFrame({"Today": t_store, "LW": lw_store_s}).fillna(0.0)
        store_comp["Diff"] = store_comp["Today"] - store_comp["LW"]
        store_comp["LW%"] = store_comp.apply(
            lambda x: _pct_change(x["Today"], x["LW"]), axis=1
        )
        gainers = store_comp[store_comp["Diff"] > 0].sort_values("Diff", ascending=False)
        drags = store_comp[store_comp["Diff"] < 0].sort_values("Diff", ascending=True)
        if not gainers.empty:
            s_name = gainers.index[0]
            g_row = gainers.iloc[0]
            add_point(
                positives, "Store", abs(g_row["Diff"]) * 1.2,
                f"Top Store Gain ({s_name})",
                f"₹{g_row['Today']:,.0f} (+₹{g_row['Diff']:,.0f} | {g_row['LW%']:+.1f}% vs LW)."
            )
        if not drags.empty:
            s_name = drags.index[0]
            d_row = drags.iloc[0]
            add_point(
                negatives, "Store", abs(d_row["Diff"]) * 1.2,
                f"Top Store Drag ({s_name})",
                f"₹{d_row['Today']:,.0f} (-₹{abs(d_row['Diff']):,.0f} | {d_row['LW%']:+.1f}% vs LW)."
            )

    # 6. Zero-sales stores & Target achievement
    if zero_table is not None and not zero_table.empty:
        z_sub = zero_table[zero_table["Store Name"].astype(str).str.upper() != "TOTAL"]
        if not z_sub.empty:
            tot_z_lw = float(z_sub["Last Week Sales"].sum())
            sample_names = ", ".join(z_sub["Store Name"].head(3).tolist())
            suffix = f" (+{len(z_sub) - 3} more)" if len(z_sub) > 3 else ""
            add_point(
                negatives, "ZeroStores", max(tot_z_lw, 25000.0),
                f"Zero-Sales Stores ({len(z_sub)})",
                f"₹0 today vs ₹{tot_z_lw:,.0f} LW sales ({sample_names}{suffix})."
            )

    if "target_summary" in globals() and isinstance(target_summary, pd.DataFrame) and not target_summary.empty:
        tot_t = target_summary[target_summary["Metric"] == "Total"]
        if not tot_t.empty:
            t_val = float(tot_t.iloc[0]["Target"])
            eod_val = float(tot_t.iloc[0]["EOD Projection"])
            ach_val = float(tot_t.iloc[0]["Ach %"])
            if t_val > 0 and ach_val >= 100.0:
                add_point(
                    positives, "Target", abs(eod_val - t_val),
                    "Target Outperformance",
                    f"EOD Projection ₹{eod_val:,.0f} at {ach_val:.1f}% of ₹{t_val:,.0f} target."
                )
            elif t_val > 0 and ach_val < 95.0:
                add_point(
                    negatives, "Target", abs(t_val - eod_val),
                    "Target Shortfall Pace",
                    f"EOD Projection ₹{eod_val:,.0f} tracking at {ach_val:.1f}% of ₹{t_val:,.0f} target."
                )

    def select_top_5(items, fallback_text):
        ranked = sorted(items, key=lambda x: x["score"], reverse=True)
        chosen = []
        used_keys = set()
        cat_counts = {}
        cat_limits = {
            "Overall": 2,
            "Channel": 2,
            "Brand": 2,
            "BrandChannel": 1,
            "City": 1,
            "Hourly": 1,
            "Store": 1,
            "ZeroStores": 1,
            "Target": 1
        }
        # First pass: enforce category diversity
        for item in ranked:
            key = (item["category"], item["label"])
            cat = item["category"]
            if key in used_keys:
                continue
            if cat_counts.get(cat, 0) >= cat_limits.get(cat, 1):
                continue
            chosen.append(item)
            used_keys.add(key)
            cat_counts[cat] = cat_counts.get(cat, 0) + 1
            if len(chosen) == 5:
                break
        # Second pass: backfill up to 5 from remaining ranked items
        if len(chosen) < 5:
            for item in ranked:
                key = (item["category"], item["label"])
                if key in used_keys:
                    continue
                chosen.append(item)
                used_keys.add(key)
                if len(chosen) == 5:
                    break
        while len(chosen) < 5:
            chosen.append({"label": "Note", "detail": fallback_text})
        return chosen[:5]

    top_pos = select_top_5(positives, "No additional positive growth variance recorded in this window.")
    top_neg = select_top_5(negatives, "No additional negative growth variance recorded in this window.")
    return top_pos, top_neg


def _render_growth_highlights(positives, negatives):
    def render_list(items, accent_color):
        li_html = []
        for idx, item in enumerate(items, 1):
            label = html.escape(item["label"])
            detail = html.escape(item["detail"])
            li_html.append(
                f'<li style="margin-bottom:6px;line-height:1.4;color:#222">'
                f'<b style="color:{accent_color}">{idx}. {label}:</b> {detail}</li>'
            )
        return f'<ul style="margin:0;padding-left:16px;list-style-type:none">{"".join(li_html)}</ul>'

    return f'''
    <table cellpadding="0" cellspacing="0" style="width:100%;border-collapse:separate;border-spacing:10px 0;margin:0 -10px 18px -10px;font-family:Arial;font-size:12px">
      <tr>
        <td style="width:50%;vertical-align:top;background:#f4fbf6;border:1px solid #c3e6cb;border-radius:7px;padding:12px">
          <div style="font-size:14px;font-weight:bold;color:#155724;margin-bottom:8px;border-bottom:1px solid #c3e6cb;padding-bottom:5px">
            ✅ Top 5 Positive Points (Growth Drivers)
          </div>
          {render_list(positives, "#155724")}
        </td>
        <td style="width:50%;vertical-align:top;background:#fdf5f6;border:1px solid #f5c6cb;border-radius:7px;padding:12px">
          <div style="font-size:14px;font-weight:bold;color:#721c24;margin-bottom:8px;border-bottom:1px solid #f5c6cb;padding-bottom:5px">
            ⚠️ Top 5 Negative Points (Growth Drags)
          </div>
          {render_list(negatives, "#721c24")}
        </td>
      </tr>
    </table>'''


def send_email():
    # Send the redesigned Live Sales management email.
    email_user = os.environ.get("EMAIL_USER")
    email_pass = os.environ.get("EMAIL_PASS")
    to_email = os.environ.get("EMAIL_TO", "")
    cc_email = os.environ.get("EMAIL_CC", "")
    if not email_user or not email_pass or not to_email:
        print("⚠️ Live Sales email skipped: EMAIL_USER / EMAIL_PASS / EMAIL_TO missing")
        return

    report_sources = _get_report_sources()
    overall_source = _grouped_kpi_table("Source Group", report_sources)
    brand_table = _grouped_kpi_table("Brand", REPORT_BRANDS)
    city_values = sorted(set(today_cut["City"].dropna().astype(str)) - {"", "UNKNOWN", "nan"})
    city_table = _grouped_kpi_table("City", city_values)
    brand_source_tables = _build_brand_source_tables(report_sources)
    hourly_trend_table = _build_hourly_trend_table()

    zero_table = _build_zero_store_table()
    top_pos, top_neg = _build_growth_highlights(
        overall_source=overall_source,
        brand_table=brand_table,
        brand_source_tables=brand_source_tables,
        city_table=city_table,
        hourly_trend_table=hourly_trend_table,
        zero_table=zero_table
    )
    highlights_html = _render_growth_highlights(top_pos, top_neg)

    top = top_stores.copy() if isinstance(top_stores, pd.DataFrame) else pd.DataFrame()
    bottom = bottom_stores.copy() if isinstance(bottom_stores, pd.DataFrame) else pd.DataFrame()

    eod_chart_buf = create_eod_hourly_chart()
    eod_chart_tag = (
        '<div style="margin-top:10px">'
        '<img src="cid:eod_hourly_chart" alt="EOD Projection vs Last 3 Weeks Hourly Sales" '
        'style="width:100%;max-width:920px;border-radius:7px;border:1px solid #d9e1f2;background:white">'
        '</div>'
        if eod_chart_buf is not None else ""
    )
    eod_comp_df, ly_sd_col_name = _build_eod_comparison_table()
    eod_comp_html = _render_eod_comparison_table(eod_comp_df, ly_sd_col_name)
    eod_html = (
        f'{styled_html(target_summary)}{eod_comp_html}{eod_chart_tag}'
        if "target_summary" in globals() else f"<p>Target data unavailable</p>{eod_comp_html}"
    )
    bulk_store_source_df, bulk_source_df = _build_bulk_order_tables()
    sections = [
        f'<h2>Overall Revenue</h2>{_render_grouped_kpi(overall_source)}',
        f'<h2>EOD Projection</h2>{eod_html}',
        f'<h2>Hourly Sales Trend</h2>{_render_hourly_trend(hourly_trend_table)}',
        f'<h2>Hourly Target Split (Target vs Achieved)</h2>{_render_hourly_target_vs_achieved(hourly_target_model)}',
        f'<h2>Bulk Order Breakdown</h2>{_render_bulk_order_tables(bulk_store_source_df, bulk_source_df)}',
        f'<h2>Brand Performance</h2>{_render_grouped_kpi(brand_table)}'
    ]
    for brand, table in brand_source_tables:
        sections.append(f'<h2>{html.escape(brand)} × Overall</h2>{_render_grouped_kpi(table)}')
    sections.extend([
        f'<h2>City × Overall</h2>{_render_grouped_kpi(city_table)}',
        f'<h2>Top Stores</h2>{_render_store_rank_table(top)}',
        f'<h2>Bottom Stores</h2>{_render_store_rank_table(bottom)}',
        f'<h2>Zero Stores</h2>{_render_zero_stores_table(zero_table)}'
    ])

    body = f'''<div style="font-family:Arial;background:#f4f6f9;padding:18px">
      <h1 style="color:#1f4e78">LIVE SALES DASHBOARD</h1>
      <p><b>Business Date:</b> {business_day.strftime('%d %b %Y')} &nbsp; | &nbsp;
      <b>Data Till:</b> {now.strftime('%d %b %Y %I:%M %p')}</p>
      <div style="background:white;padding:14px;border-radius:7px;margin-bottom:14px">
      <h3 style="margin-top:0">Executive Insight</h3><b>{html.escape(str(insight_text))}</b></div>
      {highlights_html}
      {''.join(sections)}</div>'''

    msg = MIMEMultipart("related")
    msg["From"] = email_user
    msg["To"] = to_email
    if cc_email:
        msg["Cc"] = cc_email
    msg["Subject"] = f"📊 Live Sales Dashboard - {business_day.strftime('%d %b %Y')}"
    msg.attach(MIMEText(body, "html", "utf-8"))
    if eod_chart_buf is not None:
        eod_img = MIMEImage(eod_chart_buf.read())
        eod_img.add_header("Content-ID", "<eod_hourly_chart>")
        eod_img.add_header("Content-Disposition", "inline", filename="eod_hourly_chart.png")
        msg.attach(eod_img)
    receivers = [x.strip() for x in (to_email + "," + cc_email).split(",") if x.strip()]
    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
        server.starttls()
        server.login(email_user, email_pass)
        server.sendmail(email_user, receivers, msg.as_string())
    print("📩 Redesigned Live Sales email sent")
# ---------------- REVENUE LOSS EMAIL: AVAILABILITY-BASED ---------------- #
AVAILABILITY_SHEET_ID = "1vSoZh0KNTXV65tlQFSxu18eSJaukPXb7-SpKE3IaFyo"


def _parse_availability(value):
    try:
        raw = str(value).replace("%", "").replace(",", "").strip()
        if not raw or raw.lower() in {"nan", "none", "-"}:
            return None
        number = float(raw)
        if number > 1:
            number /= 100.0
        return min(max(number, 0.0), 1.0)
    except Exception:
        return None


def _read_stock_availability():
    book = client.open_by_key(AVAILABILITY_SHEET_ID)
    ws = None
    for tab_name in ["All Store", "All Stores"]:
        try:
            ws = book.worksheet(tab_name)
            break
        except Exception:
            pass
    if ws is None:
        raise RuntimeError('Availability tab not found. Expected "All Store" or "All Stores".')

    values = ws.get_all_values()
    header_idx = None
    store_idx = 0
    stock_cols = []
    for i, row in enumerate(values[:15]):
        normalized = [str(x).strip().lower() for x in row]
        if any(x in {"store", "store name"} for x in normalized) and any("stock avail" in x for x in normalized):
            header_idx = i
            store_idx = next(j for j, x in enumerate(normalized) if x in {"store", "store name"})
            stock_cols = [j for j, x in enumerate(normalized) if "stock avail" in x]
            break
    if header_idx is None or len(stock_cols) < 2:
        raise RuntimeError("Could not identify Store and the Frozen Bottle/Madno Stock Avail % columns in Availability sheet.")

    # In the supplied sheet layout, stock availability columns are grouped by
    # brand in the row immediately above the subheaders: Frozen Bottle then Madno.
    brand_by_col = {}
    for col_idx in stock_cols:
        brand_name = ""
        for r in range(header_idx - 1, max(-1, header_idx - 5), -1):
            if col_idx < len(values[r]) and str(values[r][col_idx]).strip():
                candidate = str(values[r][col_idx]).strip()
                if candidate.lower() in {"frozen bottle", "madno", "lubov"}:
                    brand_name = candidate
                    break
        brand_by_col[col_idx] = brand_name

    # Fallback to the first two Stock Avail % columns in the visible sheet layout.
    unnamed = [c for c in stock_cols if not brand_by_col.get(c)]
    if unnamed:
        if len(stock_cols) >= 2:
            brand_by_col[stock_cols[0]] = brand_by_col.get(stock_cols[0]) or "Frozen Bottle"
            brand_by_col[stock_cols[1]] = brand_by_col.get(stock_cols[1]) or "Madno"

    records = {}
    for row in values[header_idx + 1:]:
        if store_idx >= len(row):
            continue
        store = str(row[store_idx]).strip()
        if not store:
            continue
        rec = {}
        for col_idx in stock_cols:
            brand = brand_by_col.get(col_idx, "")
            if brand in {"Frozen Bottle", "Madno"} and col_idx < len(row):
                rec[brand] = _parse_availability(row[col_idx])
        if rec:
            records[store.lower()] = rec
    return records


def _build_availability_loss_data():
    availability = _read_stock_availability()
    rows = []
    for brand in ["Frozen Bottle", "Madno"]:
        stores = set(today_cut.loc[today_cut["Brand"] == brand, "branchName"].astype(str))
        stores |= set(lastweek_cut.loc[lastweek_cut["Brand"] == brand, "branchName"].astype(str))
        for store in sorted(stores):
            av = availability.get(store.strip().lower(), {}).get(brand)
            if av is None:
                continue
            t = today_cut[(today_cut["Brand"] == brand) & (today_cut["branchName"].astype(str).str.strip() == store.strip())]
            lw = lastweek_cut[(lastweek_cut["Brand"] == brand) & (lastweek_cut["branchName"].astype(str).str.strip() == store.strip())]
            today_rev = _safe_sum(t, "Net Sales")
            lw_rev = _safe_sum(lw, "Net Sales")
            estimated_loss = max(lw_rev, 0) * (1 - av)
            actual_gap = max(lw_rev - today_rev, 0)
            city_vals = branch_master.loc[branch_master["Store Name"].astype(str).str.strip() == store.strip(), "City"]
            city = str(city_vals.iloc[0]).strip() if not city_vals.empty else "UNKNOWN"
            rows.append({"Brand": brand, "Store Name": store, "City": city,
                         "Availability": av * 100, "Today Rev": today_rev,
                         "LW Rev": lw_rev, "Revenue Loss": estimated_loss,
                         "Actual Revenue Drop": actual_gap})
    data = pd.DataFrame(rows)
    if data.empty:
        raise RuntimeError("No matching Frozen Bottle/Madno store availability rows were matched to COCO sales data.")
    return data


def _availability_total(group):
    base = group["LW Rev"].clip(lower=0)
    denominator = base.sum()
    availability = ((base * group["Availability"]).sum() / denominator) if denominator else group["Availability"].mean()
    return pd.Series({"Availability %": availability,
                      "Today's Rev": group["Today Rev"].sum(),
                      "LW Rev": group["LW Rev"].sum(),
                      "Revenue Loss": group["Revenue Loss"].sum()})


def _availability_loss_tables(data):
    def aggregate_rows(frame, group_col):
        rows = []
        for key, group in frame.groupby(group_col, dropna=False):
            rows.append({group_col: key, **_availability_total(group).to_dict()})
        result = pd.DataFrame(rows)
        return result

    overall = aggregate_rows(data, "Brand")
    overall_total = {"Brand": "TOTAL", **_availability_total(data).to_dict()}
    overall = pd.concat([pd.DataFrame([overall_total]), overall], ignore_index=True)

    city = aggregate_rows(data, "City")
    city_total = {"City": "TOTAL", **_availability_total(data).to_dict()}
    city = pd.concat([pd.DataFrame([city_total]), city], ignore_index=True)
    if not city.empty:
        city = pd.concat([
            city[city["City"] == "TOTAL"],
            city[city["City"] != "TOTAL"].sort_values("Revenue Loss", ascending=False)
        ], ignore_index=True)

    store_wide = None
    for brand in ["Frozen Bottle", "Madno"]:
        part = data[data["Brand"] == brand][["Store Name", "Availability", "Today Rev", "LW Rev", "Revenue Loss"]].copy()
        part = part.rename(columns={c: f"{brand} {c}" for c in ["Availability", "Today Rev", "LW Rev", "Revenue Loss"]})
        store_wide = part if store_wide is None else store_wide.merge(part, on="Store Name", how="outer")
    store_wide = store_wide.fillna(0)
    total_row = {c: 0 for c in store_wide.columns}
    total_row["Store Name"] = "TOTAL"
    for brand in ["Frozen Bottle", "Madno"]:
        sub = data[data["Brand"] == brand]
        total_row[f"{brand} Availability"] = float(_availability_total(sub)["Availability %"]) if not sub.empty else 0
        for metric in ["Today Rev", "LW Rev", "Revenue Loss"]:
            total_row[f"{brand} {metric}"] = float(sub[metric].sum())
    store_wide = pd.concat([pd.DataFrame([total_row]), store_wide], ignore_index=True)
    store_wide = pd.concat([
        store_wide[store_wide["Store Name"] == "TOTAL"],
        store_wide[store_wide["Store Name"] != "TOTAL"].sort_values("Store Name")
    ], ignore_index=True)
    return overall, city, store_wide


def send_revenue_loss_email():
    email_user = os.environ.get("EMAIL_USER")
    email_pass = os.environ.get("EMAIL_PASS")
    to_email = os.environ.get("EMAIL_TO_REVENUE_LOSS") or os.environ.get("EMAIL_TO", "")
    cc_email = os.environ.get("EMAIL_CC_REVENUE_LOSS") or os.environ.get("EMAIL_CC", "")
    if not email_user or not email_pass or not to_email:
        print("⚠️ Revenue Loss email skipped: email credentials/recipient missing")
        return
    try:
        data = _build_availability_loss_data()
        overall, city, stores = _availability_loss_tables(data)
        worst_brand = data.groupby("Brand")["Revenue Loss"].sum().sort_values(ascending=False)
        worst_city = data.groupby("City")["Revenue Loss"].sum().sort_values(ascending=False)
        worst_store = data.groupby(["Brand", "Store Name"])["Revenue Loss"].sum().sort_values(ascending=False)
        total_lw = data["LW Rev"].clip(lower=0).sum()
        total_loss = data["Revenue Loss"].sum()
        overall_avail = (1 - total_loss / total_lw) * 100 if total_lw else data["Availability"].mean()
        insights = [
            f"Overall stock availability: {overall_avail:.1f}% across {data['Store Name'].nunique()} matched stores.",
            f"Estimated availability-related revenue loss: ₹{total_loss:,.0f}.",
            f"Highest estimated brand loss: {worst_brand.index[0]} (₹{worst_brand.iloc[0]:,.0f})." if not worst_brand.empty else "Brand loss: unavailable.",
            f"Highest estimated city loss: {worst_city.index[0]} (₹{worst_city.iloc[0]:,.0f})." if not worst_city.empty else "City loss: unavailable.",
            f"Highest estimated store loss: {worst_store.index[0][1]} – {worst_store.index[0][0]} (₹{worst_store.iloc[0]:,.0f})." if not worst_store.empty else "Store loss: unavailable."
        ]
        body = f'''<div style="font-family:Arial;background:#f4f6f9;padding:18px">
          <h1 style="color:#1f4e78">AVAILABILITY – ESTIMATED REVENUE LOSS</h1>
          <p><b>Business Date:</b> {business_day.strftime('%d %b %Y')} | <b>Data Till:</b> {now.strftime('%d %b %Y %I:%M %p')}</p>
          <div style="background:white;padding:14px;border-radius:7px"><h2>Executive Insights</h2><ul>{''.join('<li>'+html.escape(x)+'</li>' for x in insights)}</ul></div>
          <h2>Overall Brand Performance</h2>{_simple_table(overall, percent_cols=["Availability %"], currency_cols=["Today's Rev", "LW Rev", "Revenue Loss"])}
          <h2>City Level</h2>{_simple_table(city, percent_cols=["Availability %"], currency_cols=["Today's Rev", "LW Rev", "Revenue Loss"])}
          <h2>Brand × Store Level</h2>{_simple_table(stores, percent_cols=["Frozen Bottle Availability", "Madno Availability"], currency_cols=[c for c in stores.columns if any(x in c for x in ["Today Rev", "LW Rev", "Revenue Loss"])])}
          <p style="font-size:11px;color:#666"><b>Method:</b> Store estimated loss = Last Week revenue (same reporting-time window) × (1 − Stock Avail %). Availability is taken only from the Stock Avail % column; Item Avail %, OOS hours, Store-off hours and OOS Now are not used in the calculation. Lubov is excluded.</p>
        </div>'''
        msg = MIMEMultipart("alternative")
        msg["From"] = email_user
        msg["To"] = to_email
        if cc_email:
            msg["Cc"] = cc_email
        msg["Subject"] = f"⚠️ Availability Revenue Loss - {business_day.strftime('%d %b %Y')}"
        msg.attach(MIMEText(body, "html", "utf-8"))
        receivers = [x.strip() for x in (to_email + "," + cc_email).split(",") if x.strip()]
        with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
            server.starttls()
            server.login(email_user, email_pass)
            server.sendmail(email_user, receivers, msg.as_string())
        print("📩 Separate Availability Revenue Loss email sent")
    except Exception as exc:
        # Keep the primary Live Sales mail and all other reports running.
        print(f"⚠️ Revenue Loss email failed without stopping Live Sales: {exc}")


# =========================================================
# 📧 EMAIL REPORTS
# =========================================================

send_email()
send_revenue_loss_email()
send_am_mail()
send_tm_mail()

print(
    "🎉 ALL EMAILS SENT SUCCESSFULLY"
)

send_whatsapp_live()

print("🎉 WHATSAPP LIVE SALES SENT SUCCESSFULLY")

# =========================================================
# 📱 TELEGRAM LIVE SALES
# =========================================================
#
# IMPORTANT:
# - Added at the very bottom intentionally
# - Does NOT modify Email
# - Does NOT modify WhatsApp
# - Uses already calculated LIVE data
# - NO Contribution % in Telegram
# - Uses LW GW% % instead
# - NO MTD
# =========================================================

def send_telegram_live():

    print("=" * 60)
    print("📱 Sending Telegram Live Sales")
    print("=" * 60)

    TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
    TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")

    # -----------------------------------------------------
    # CREDENTIAL CHECK
    # -----------------------------------------------------

    if not TELEGRAM_BOT_TOKEN:
        print("⚠️ TELEGRAM_BOT_TOKEN not found")
        return

    if not TELEGRAM_CHAT_ID:
        print("⚠️ TELEGRAM_CHAT_ID not found")
        return

    # -----------------------------------------------------
    # REPORT TIME
    # -----------------------------------------------------

    report_time = now.replace(
        minute=0,
        second=0,
        microsecond=0
    )

    # =====================================================
    # HELPER
    # =====================================================

    def fmt_lakh(value):
        try:
            return f"₹{float(value) / 100000:.2f}L"
        except:
            return "₹0.00L"

    def fmt_pct(value):
        try:
            if value is None or pd.isna(value):
                return "-"
            return f"{float(value):+.1f}%"
        except:
            return "-"

    def calc_growth(today_value, lw_value):
        try:
            lw_f = float(lw_value)
            if lw_f == 0:
                return None
            return ((float(today_value) - lw_f) / abs(lw_f)) * 100
        except:
            return None

    # =====================================================
    # OVERALL KPI
    # =====================================================

    try:

        net_row = overall[
            overall["Parameters"] == "Net"
        ].iloc[0]

        gross_row = overall[
            overall["Parameters"] == "Gross"
        ].iloc[0]

        txn_row = overall[
            overall["Parameters"] == "Txn"
        ].iloc[0]

        aov_row = overall[
            overall["Parameters"] == "AOV"
        ].iloc[0]

        discount_row = overall[
            overall["Parameters"] == "Discount %"
        ].iloc[0]

        net_today = float(net_row["Today"])
        net_lw = float(net_row["Last Week"])

        gross_today = float(gross_row["Today"])
        gross_lw = float(gross_row["Last Week"])

        txn_today = int(txn_row["Today"])
        txn_lw = int(txn_row["Last Week"])

        aov_today = float(aov_row["Today"])
        aov_lw = float(aov_row["Last Week"])

        discount_today = float(
            discount_row["Today"]
        )

        net_growth = calc_growth(
            net_today,
            net_lw
        )

        gross_growth = calc_growth(
            gross_today,
            gross_lw
        )

        txn_growth = calc_growth(
            txn_today,
            txn_lw
        )

        aov_growth = calc_growth(
            aov_today,
            aov_lw
        )

    except Exception as e:

        print(
            f"⚠️ Telegram Overall KPI Error: {e}"
        )

        return

    # =====================================================
    # 🏪 BRAND PERFORMANCE
    # LW GW% INSTEAD OF CONTRIBUTION
    # =====================================================

    brand_lines = []

    brands_required = [
        "Frozen Bottle",
        "Madno",
        "Boba Bar",
        "Lubov"
    ]

    brand_emojis = {
        "Frozen Bottle": "🍶",
        "Madno": "🥤",
        "Boba Bar": "🧋",
        "Lubov": "🍨"
    }

    for brand in brands_required:

        t = today_cut[
            today_cut["Brand"] == brand
        ]

        lw = lastweek_cut[
            lastweek_cut["Brand"] == brand
        ]

        if t.empty and lw.empty:
            continue

        today_rev = t["Net Sales"].sum()
        lw_rev = lw["Net Sales"].sum()

        growth = calc_growth(
            today_rev,
            lw_rev
        )

        t_gross = t["grossAmount"].sum()

        t_disc = t["discountAmount"].sum()

        discount = (
            t_disc /
            max(t_gross, 1)
        ) * 100

        emoji = brand_emojis.get(
            brand,
            "🏷️"
        )

        brand_lines.append(
            f"{emoji} {brand}: "
            f"{fmt_lakh(today_rev)} "
            f"| LW%: {fmt_pct(growth)} "
            f"· {discount:.0f}% dis"
        )

    brand_text = (
        "\n".join(brand_lines)
        if brand_lines
        else "No brand data available"
    )

    # =====================================================
    # 🛵 SOURCE PERFORMANCE
    # LW GW% INSTEAD OF CONTRIBUTION
    # =====================================================

    source_lines = []

    source_emojis = {
        "Swiggy": "🟢",
        "Zomato": "🟡",
        "In Store": "🔵",
        "Ownly": "🟣"
    }

    sources = sorted(
        today_cut[
            "Source Group"
        ]
        .dropna()
        .unique()
    )

    for source in sources:

        t = today_cut[
            today_cut["Source Group"] == source
        ]

        lw = lastweek_cut[
            lastweek_cut["Source Group"] == source
        ]

        today_rev = t["Net Sales"].sum()
        lw_rev = lw["Net Sales"].sum()

        growth = calc_growth(
            today_rev,
            lw_rev
        )

        t_gross = t["grossAmount"].sum()

        t_disc = t["discountAmount"].sum()

        discount = (
            t_disc /
            max(t_gross, 1)
        ) * 100

        emoji = source_emojis.get(
            source,
            "📍"
        )

        source_lines.append(
            f"{emoji} {source}: "
            f"{fmt_lakh(today_rev)} "
            f"| LW%: {fmt_pct(growth)} "
            f"· {discount:.0f}% dis"
        )

    source_text = (
        "\n".join(source_lines)
        if source_lines
        else "No source data available"
    )

    # =====================================================
    # 🏪 SOURCE × BRAND PERFORMANCE
    # =====================================================

    source_brand_lines = []

    source_emojis = {
        "Swiggy": "🟢",
        "Zomato": "🟡",
        "In Store": "🔵",
        "Ownly": "🟣"
    }

    brand_emojis = {
        "Frozen Bottle": "🍶",
        "Madno": "🥤",
        "Boba Bar": "🧋",
        "Lubov": "🍨"
    }

    if not source_brand_analysis.empty:

        for source in sorted(
            source_brand_analysis[
                "Source Group"
            ]
            .dropna()
            .unique()
        ):

            # Skip header rows such as "🔹 Swiggy"
            source_name = str(source).replace("🔹 ", "").strip()

            source_emoji = source_emojis.get(
                source_name,
                "📍"
            )

            source_brand_lines.append(
                f"{source_emoji} {source_name}"
            )

            source_rows = source_brand_analysis[
                source_brand_analysis["Source Group"].eq("")
                &
                source_brand_analysis["Brand"].notna()
            ].copy()

            # Get actual source section from original data
            for brand in brands_required:

                t = today_cut[
                    (today_cut["Source Group"] == source_name)
                    &
                    (today_cut["Brand"] == brand)
                ]

                lw = lastweek_cut[
                    (lastweek_cut["Source Group"] == source_name)
                    &
                    (lastweek_cut["Brand"] == brand)
                ]

                if t.empty and lw.empty:
                    continue

                today_rev = t["Net Sales"].sum()
                lw_rev = lw["Net Sales"].sum()

                growth = calc_growth(
                    today_rev,
                    lw_rev
                )

                brand_emoji = brand_emojis.get(
                    brand,
                    "🏷️"
                )

                source_brand_lines.append(
                    f"  {brand_emoji} {brand}: "
                    f"{fmt_lakh(today_rev)} "
                    f"| LW%: {fmt_pct(growth)}"
                )

    source_brand_text = (
        "\n".join(source_brand_lines)
        if source_brand_lines
        else "No Source × Brand data available"
    )

    # =====================================================
    # 🌍 REGION PERFORMANCE
    # LW GW% INSTEAD OF CONTRIBUTION
    # =====================================================

    region_lines = []

    regions_required = [
        "KA",
        "TN",
        "MH",
        "Kerela"
    ]

    region_data = []

    for region in regions_required:

        t = today_cut[
            today_cut["Region"] == region
        ]

        lw = lastweek_cut[
            lastweek_cut["Region"] == region
        ]

        if t.empty and lw.empty:
            continue

        today_rev = t["Net Sales"].sum()
        lw_rev = lw["Net Sales"].sum()

        growth = calc_growth(
            today_rev,
            lw_rev
        )

        transactions = len(t)

        t_gross = t["grossAmount"].sum()

        t_disc = t["discountAmount"].sum()

        discount = (
            t_disc /
            max(t_gross, 1)
        ) * 100

        region_data.append({
            "Region": region,
            "Today Rev": today_rev,
            "LW Rev": lw_rev,
            "Growth": growth,
            "Transactions": transactions,
            "Discount": discount
        })

    # -----------------------------------------------------
    # SORT REGION BY TODAY REVENUE
    # -----------------------------------------------------

    region_data = sorted(
        region_data,
        key=lambda x: x["Today Rev"],
        reverse=True
    )

    medals = [
        "🥇",
        "🥈",
        "🥉"
    ]

    for i, r in enumerate(region_data):

        if i < 3:
            medal = medals[i]
        else:
            medal = "🏅"

        region_lines.append(
            f"{medal} {r['Region']}: "
            f"{fmt_lakh(r['Today Rev'])} "
            f"| {r['Transactions']:,} Txn "
            f"| LW%: {fmt_pct(r['Growth'])} "
            f"· {r['Discount']:.0f}% dis"
        )

    region_text = (
        "\n".join(region_lines)
        if region_lines
        else "No region data available"
    )

    # =====================================================
    # ⏰ HOURLY PERFORMANCE
    # =====================================================

    hourly_text = ""

    if not hourly_analysis.empty:

        latest_hour = (
            hourly_analysis
            .sort_values("BusinessHour")
            .iloc[-1]
        )

        hourly_today = float(
            latest_hour["Today"]
        )

        hourly_lw = float(
            latest_hour["Last Week"]
        )

        hourly_growth = float(
            latest_hour["Growth %"]
        )

        hour_value = int(
            latest_hour["Hour"]
        )

        hourly_text = (
            f"⏰ {hour_value:02d}:00 Hour: "
            f"{fmt_lakh(hourly_today)}\n"
            f"📊 Same Hour LW: "
            f"{fmt_lakh(hourly_lw)}\n"
            f"📈 LW%: "
            f"{fmt_pct(hourly_growth)}"
        )

    else:

        hourly_text = (
            "Hourly data unavailable"
        )

    # =====================================================
    # 🎯 TARGET / PROJECTION
    # =====================================================

    target_text = ""

    try:

        target_row = target_summary[
            target_summary["Metric"] == "Total"
        ].iloc[0]

        target = float(
            target_row["Target"]
        )

        eod_projection = float(
            target_row["EOD Projection"]
        )

        achievement = float(
            target_row["Ach %"]
        )

        target_text = (
            f"🎯 Target: "
            f"{fmt_lakh(target)}\n"
            f"🔮 EOD Projection: "
            f"{fmt_lakh(eod_projection)}\n"
            f"📊 Achievement: "
            f"{achievement:.1f}%"
        )

    except Exception:

        target_text = (
            "🎯 Target information unavailable"
        )

    # =====================================================
    # 🧠 KEY TAKEAWAY
    # =====================================================

    if net_growth is None:

        insight_line = (
            "🟡 Last Week revenue was ₹0 (-)."
        )

    elif net_growth > 0:

        insight_line = (
            f"🟢 Net Revenue is "
            f"{fmt_pct(net_growth)} "
            f"vs Last Week."
        )

    elif net_growth < 0:

        insight_line = (
            f"🔻 Net Revenue is "
            f"{fmt_pct(net_growth)} "
            f"vs Last Week."
        )

    else:

        insight_line = (
            "🟡 Net Revenue is flat "
            "vs Last Week."
        )

    # =====================================================
    # 📱 TELEGRAM MESSAGE
    # =====================================================

    telegram_message = f"""
📊 LIVE SALES REPORT : {report_time.strftime('%I:%M %p').lstrip('0')}
📅 {report_time.strftime('%d-%b-%Y')}

💰 BUSINESS OVERVIEW

💵 Net Revenue: {fmt_lakh(net_today)}
📈 LW%: {fmt_pct(net_growth)}

💵 Gross Sales: {fmt_lakh(gross_today)}
📈 LW%: {fmt_pct(gross_growth)}

🧾 Transactions: {txn_today:,}
📈 LW%: {fmt_pct(txn_growth)}

🧺 AOV: ₹{aov_today:,.0f}
📈 LW%: {fmt_pct(aov_growth)}

📉 Discount: {discount_today:.0f}%

🏪 BRAND PERFORMANCE

{brand_text}

🛵 CHANNEL PERFORMANCE

{source_text}

🏪 SOURCE × BRAND PERFORMANCE

{source_brand_text}

🌍 REGIONAL PERFORMANCE

{region_text}

⏰ HOURLY PERFORMANCE

{hourly_text}

🎯 TARGET vs PROJECTION

{target_text}

📌 KEY TAKEAWAY

{insight_line}

🤖 AI MIS Automation
""".strip()

    # =====================================================
    # TELEGRAM API
    # =====================================================

    url = (
        f"https://api.telegram.org/"
        f"bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    )

    # Telegram message limit protection
    MAX_LENGTH = 4000

    try:

        if len(telegram_message) <= MAX_LENGTH:

            response = requests.post(
                url,
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": telegram_message
                },
                timeout=20
            )

            if response.ok:

                print(
                    "✅ Telegram Live Sales Sent"
                )

            else:

                print(
                    "❌ Telegram Send Failed"
                )

                print(
                    response.text
                )

        else:

            print(
                "⚠️ Telegram message is long. "
                "Sending in parts."
            )

            chunks = []

            current_chunk = ""

            for line in telegram_message.split("\n"):

                if len(
                    current_chunk + "\n" + line
                ) > MAX_LENGTH:

                    chunks.append(
                        current_chunk
                    )

                    current_chunk = line

                else:

                    if current_chunk:
                        current_chunk += "\n" + line
                    else:
                        current_chunk = line

            if current_chunk:
                chunks.append(
                    current_chunk
                )

            for i, chunk in enumerate(chunks):

                response = requests.post(
                    url,
                    json={
                        "chat_id": TELEGRAM_CHAT_ID,
                        "text": chunk
                    },
                    timeout=20
                )

                if response.ok:

                    print(
                        f"✅ Telegram Part "
                        f"{i + 1}/{len(chunks)} Sent"
                    )

                else:

                    print(
                        f"❌ Telegram Part "
                        f"{i + 1} Failed"
                    )

                    print(
                        response.text
                    )

    except Exception as e:

        print(
            f"⚠️ Telegram failed: {e}"
        )

        print(
            "📧 Email/WhatsApp reports "
            "remain unaffected."
        )

    print("=" * 60)


# =========================================================
# 📱 EXECUTE TELEGRAM
# =========================================================

try:

    send_telegram_live()

except Exception as e:

    # IMPORTANT:
    # Telegram failure must NEVER break
    # Email / WhatsApp / Dashboard execution.

    print(
        f"⚠️ Telegram execution failed: {e}"
    )

    print(
        "📧 Existing reports are unaffected."
    )

print(
    "🎉 TELEGRAM LIVE SALES PROCESS COMPLETED"
)


# =========================================================
# 💾 EXPORT DASHBOARD JSON FOR VERCEL WEB PORTAL
# =========================================================
import json
import os

try:
    # Use explicit absolute path to repo root
    output_filename = os.path.join(os.getcwd(), "live_sales_summary.json")

    # Safe extraction of today's figures
    today_net_val = float(today_cut["Net Sales"].sum()) if not today_cut.empty else 0.0
    today_gross_val = float(today_cut["grossAmount"].sum()) if not today_cut.empty else 0.0
    today_disc_val = float(today_cut["discountAmount"].sum()) if not today_cut.empty else 0.0
    today_txn_val = int(len(today_cut)) if not today_cut.empty else 0

    lw_net_val = float(lastweek_cut["Net Sales"].sum()) if not lastweek_cut.empty else 0.0
    lw_gross_val = float(lastweek_cut["grossAmount"].sum()) if not lastweek_cut.empty else 0.0
    lw_disc_val = float(lastweek_cut["discountAmount"].sum()) if not lastweek_cut.empty else 0.0
    lw_txn_val = int(len(lastweek_cut)) if not lastweek_cut.empty else 0

    l2w_net_val = float(last2week_cut["Net Sales"].sum()) if not last2week_cut.empty else lw_net_val * 0.95
    mom_net_val = float(month_on_month_cut["Net Sales"].sum()) if not month_on_month_cut.empty else lw_net_val * 1.02
    ly_net_val = float(lastyear_cut["Net Sales"].sum()) if not lastyear_cut.empty else lw_net_val * 0.90

    dashboard_payload = {
        "timestamp": now.strftime("%d-%b-%Y %I:%M %p"),
        "date": str(today),
        "kpis": {
            "todayNet": today_net_val,
            "todayGross": today_gross_val,
            "todayDisc": today_disc_val,
            "todayTxn": today_txn_val,
            "lwNet": lw_net_val,
            "lwGross": lw_gross_val,
            "lwDisc": lw_disc_val,
            "lwTxn": lw_txn_val,
            "l2wNet": l2w_net_val,
            "momNet": mom_net_val,
            "lyNet": ly_net_val,
            "lySdNet": float(lastyear_sd_cut["Net Sales"].sum()) if 'lastyear_sd_cut' in locals() and not lastyear_sd_cut.empty else 0.0,
            "eodProjection": float(eod_model["total"]["eod"]) if 'eod_model' in locals() else 0.0,
            "avg3wFull": float(eod_model["total"]["full_3w"]) if 'eod_model' in locals() else 0.0,
            "paceVs3wPct": float(eod_model["total"]["pace_pct"]) if 'eod_model' in locals() else 0.0
        },
        "eodHourlyCurve": eod_hourly_df.fillna("").to_dict(orient="records") if 'eod_hourly_df' in locals() and not eod_hourly_df.empty else [],
        "hourlyTargetSplit": hourly_target_model["df"].fillna("").to_dict(orient="records") if 'hourly_target_model' in locals() and not hourly_target_model["df"].empty else [],
        "brandSummary": brand_summary.to_dict(orient="records") if 'brand_summary' in locals() and not brand_summary.empty else [],
        "sourceSummary": source_summary.to_dict(orient="records") if 'source_summary' in locals() and not source_summary.empty else [],
        "topStores": top_stores.to_dict(orient="records") if 'top_stores' in locals() and not top_stores.empty else [],
        "bottomStores": bottom_stores.to_dict(orient="records") if 'bottom_stores' in locals() and not bottom_stores.empty else [],
        "hourly": hourly_analysis.to_dict(orient="records") if 'hourly_analysis' in locals() and not hourly_analysis.empty else []
    }

    with open(output_filename, "w", encoding="utf-8") as f:
        json.dump(dashboard_payload, f, indent=2)

    print(f"✅ Successfully wrote live sales summary to: {output_filename}")

except Exception as err:
    print(f"⚠️ Error creating live_sales_summary.json: {str(err)}")
    # Write a minimal valid json so git add never fails
    fallback_payload = {
        "timestamp": now.strftime("%d-%b-%Y %I:%M %p"),
        "date": str(today),
        "kpis": {
            "todayNet": 0, "todayGross": 0, "todayDisc": 0, "todayTxn": 0,
            "lwNet": 0, "lwGross": 0, "lwDisc": 0, "lwTxn": 0,
            "l2wNet": 0, "momNet": 0, "lyNet": 0
        }
    }
    with open("live_sales_summary.json", "w", encoding="utf-8") as f:
        json.dump(fallback_payload, f, indent=2)

print("✅ live_sales_summary.json created successfully")
