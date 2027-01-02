import os
import json
import time
import jwt
import requests
import pandas as pd
import gspread
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, as_completed
from google.oauth2.service_account import Credentials

IST = ZoneInfo("Asia/Kolkata")
BASE_URL = "https://api.ristaapps.com/v1"
SHEET_ID = "1CVUS-BSBfDIoQI4Yk2GB4_Zp1CIJRF-9YRfpvCih-FM"

API_KEY = os.environ["API_KEY"]
SECRET_KEY = os.environ["SECRET_KEY"]

def get_headers():
    now_ts = int(time.time())
    token = jwt.encode({"iss": API_KEY, "iat": now_ts}, SECRET_KEY, algorithm="HS256")
    return {"x-api-key": API_KEY, "x-api-token": token, "content-type": "application/json"}

def get_google_client():
    creds = Credentials.from_service_account_info(
        json.loads(os.environ["GOOGLE_CREDENTIALS"]),
        scopes=["https://www.googleapis.com/auth/spreadsheets", "https://www.googleapis.com/auth/drive"]
    )
    return gspread.authorize(creds)

def fetch_branches():
    r = requests.get(f"{BASE_URL}/branch/list", headers=get_headers(), timeout=30)
    r.raise_for_status()
    js = r.json()
    rows = js.get("data", []) if isinstance(js, dict) else js
    return [b for b in rows if b.get("status") == "Active"]

def fetch_branch_day(branch_code, day_str):
    all_rows, last_key = [], None
    while True:
        params = {"branch": branch_code, "day": day_str}
        if last_key:
            params["lastKey"] = last_key
        try:
            r = requests.get(f"{BASE_URL}/sales/summary", headers=get_headers(), params=params, timeout=20)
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

def fetch_range_parallel(branches, dates_list):
    frames = []
    tasks = [(b["branchCode"], d) for d in dates_list for b in branches]
    with ThreadPoolExecutor(max_workers=12) as ex:
        futs = [ex.submit(fetch_branch_day, b, d) for b, d in tasks]
        for f in as_completed(futs):
            df = f.result()
            if df is not None and not df.empty:
                frames.append(df)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

def build_ceo_ftd_mtd():
    now_ist = datetime.now(IST)
    # FTD = Yesterday (business day before today's business day)
    today_biz_day = (now_ist - timedelta(days=1)).date() if now_ist.hour < 6 else now_ist.date()
    default_ftd_day = today_biz_day - timedelta(days=1)

    raw_report_date = (os.environ.get("REPORT_DATE") or "").strip()
    if raw_report_date:
        rep_dt = datetime.strptime(raw_report_date, "%Y-%m-%d").date()
    else:
        rep_dt = default_ftd_day

    report_date_str = rep_dt.strftime("%Y-%m-%d")

    # MTD = Month to Till Date (1st of rep_dt's month through rep_dt)
    month_start = rep_dt.replace(day=1)
    mtd_dates = [
        (month_start + timedelta(days=i)).strftime("%Y-%m-%d")
        for i in range((rep_dt - month_start).days + 1)
    ]
    prev_day_str = (rep_dt - timedelta(days=1)).strftime("%Y-%m-%d")
    prev_mtd_end = month_start - timedelta(days=1)
    prev_mtd_start = prev_mtd_end.replace(day=1)
    prev_mtd_dates = [
        (prev_mtd_start + timedelta(days=i)).strftime("%Y-%m-%d")
        for i in range(min(rep_dt.day, prev_mtd_end.day))
    ]

    client = get_google_client()
    sh = client.open_by_key(SHEET_ID)
    help_ws = sh.worksheet("Help Sheet")
    vals = help_ws.get("G:O")
    hdr = vals[0]
    master_df = pd.DataFrame([r + [""] * (len(hdr) - len(r)) for r in vals[1:]], columns=hdr)
    for c in master_df.columns:
        master_df[c] = master_df[c].astype(str).str.strip()

    coco_master = master_df[master_df["Ownership"].str.upper() == "COCO"].copy()
    ownership_map = dict(zip(master_df["Store Name"], master_df["Ownership"].str.upper()))
    city_map = dict(zip(master_df["Store Name"], master_df["City"] if "City" in master_df.columns else ""))

    src_vals = help_ws.get("D:F")
    src_df = pd.DataFrame(src_vals[1:], columns=src_vals[0])
    src_df["Channel"] = src_df["Channel"].astype(str).str.upper().str.strip()
    source_map = dict(zip(src_df["Channel"], src_df["Source Group"].astype(str).str.strip()))

    branches = fetch_branches()
    all_needed_dates = sorted(set(mtd_dates + [prev_day_str] + prev_mtd_dates))
    raw_df = fetch_range_parallel(branches, all_needed_dates)

    if raw_df.empty:
        out = {"ok": False, "selectedDate": report_date_str, "error": "No Rista data returned"}
        with open("ceo_ftd_mtd_dashboard.json", "w", encoding="utf-8") as f:
            json.dump(out, f, indent=2)
        return

    raw_df["branchName"] = raw_df.get("branchName", "").astype(str).str.strip()
    raw_df["status"] = raw_df.get("status", "Closed").astype(str).str.strip()
    raw_df["channel"] = raw_df.get("channel", "Unknown").astype(str).str.upper().str.strip()
    raw_df["netAmount"] = pd.to_numeric(raw_df.get("netAmount", 0), errors="coerce").fillna(0)
    raw_df["chargeAmount"] = pd.to_numeric(raw_df.get("chargeAmount", 0), errors="coerce").fillna(0)
    raw_df["Net_Sales"] = raw_df["netAmount"] + raw_df["chargeAmount"]
    raw_df["Ownership"] = raw_df["branchName"].map(ownership_map).fillna("UNKNOWN")
    raw_df["City"] = raw_df["branchName"].map(city_map).fillna("UNKNOWN")
    raw_df["Channel_Group"] = raw_df["channel"].map(source_map).fillna("Others")
    raw_df["Biz_Date"] = pd.to_datetime(raw_df.get("businessDate", raw_df.get("invoiceDate")), errors="coerce").dt.strftime("%Y-%m-%d")

    coco_closed = raw_df[(raw_df["Ownership"] == "COCO") & (raw_df["status"] == "Closed")].copy()

    ftd_target_total = 0.0
    mtd_target_total = 0.0
    try:
        t_ws = sh.worksheet("Target Sheet")
        t_recs = pd.DataFrame(t_ws.get_all_records())
        if not t_recs.empty and "Date" in t_recs.columns:
            t_recs["Date_Str"] = pd.to_datetime(t_recs["Date"], errors="coerce").dt.strftime("%Y-%m-%d")
            t_recs["Total_Target_Num"] = pd.to_numeric(t_recs.get("Total Target", 0), errors="coerce").fillna(0)
            ftd_target_total = float(t_recs[t_recs["Date_Str"] == report_date_str]["Total_Target_Num"].sum())
            mtd_target_total = float(t_recs[t_recs["Date_Str"].isin(mtd_dates)]["Total_Target_Num"].sum())
    except Exception:
        pass

    def summarize_slice(df_slice, prev_slice, label, target_val):
        sales = float(df_slice["Net_Sales"].sum()) if not df_slice.empty else 0.0
        orders = int(len(df_slice))
        prev_sales = float(prev_slice["Net_Sales"].sum()) if not prev_slice.empty else 0.0
        vs_prev_pct = ((sales - prev_sales) / prev_sales * 100.0) if prev_sales > 0 else (100.0 if sales > 0 else 0.0)
        ach_pct = (sales / target_val * 100.0) if target_val > 0 else 0.0
        aov = (sales / orders) if orders > 0 else 0.0

        off_mask = df_slice["Channel_Group"].str.lower().isin({"offline", "in store", "instore"})
        off_df = df_slice[off_mask]
        on_df = df_slice[~off_mask]

        store_grp = (
            df_slice.groupby(["City", "branchName"], as_index=False)
            .agg(Orders=("Net_Sales", "count"), Sales=("Net_Sales", "sum"))
            .sort_values("Sales", ascending=False)
        ) if not df_slice.empty else pd.DataFrame(columns=["City", "branchName", "Orders", "Sales"])

        top_row = store_grp.iloc[0] if len(store_grp) >= 1 else None
        run_row = store_grp.iloc[1] if len(store_grp) >= 2 else None

        cat_col = "category" if "category" in df_slice.columns else ("Channel_Group" if "Channel_Group" in df_slice.columns else None)
        categories = []
        if cat_col and not df_slice.empty:
            c_grp = df_slice.groupby(cat_col, as_index=False)["Net_Sales"].sum().sort_values("Net_Sales", ascending=False).head(5)
            for _, cr in c_grp.iterrows():
                categories.append({
                    "name": str(cr[cat_col]),
                    "sales": float(cr["Net_Sales"]),
                    "sharePct": (float(cr["Net_Sales"]) / sales * 100.0) if sales > 0 else 0.0
                })

        return {
            "label": label,
            "sales": sales,
            "salesLakhs": sales / 100000.0,
            "target": target_val,
            "targetLakhs": target_val / 100000.0,
            "achPct": ach_pct,
            "vsPrevPct": vs_prev_pct,
            "orders": orders,
            "offlineOrders": int(len(off_df)),
            "offlineSales": float(off_df["Net_Sales"].sum()) if not off_df.empty else 0.0,
            "onlineOrders": int(len(on_df)),
            "onlineSales": float(on_df["Net_Sales"].sum()) if not on_df.empty else 0.0,
            "aov": aov,
            "topStore": {
                "store": str(top_row["branchName"]) if top_row is not None else "—",
                "sales": float(top_row["Sales"]) if top_row is not None else 0.0,
                "orders": int(top_row["Orders"]) if top_row is not None else 0
            },
            "runnerUp": {
                "store": str(run_row["branchName"]) if run_row is not None else "—",
                "sales": float(run_row["Sales"]) if run_row is not None else 0.0
            },
            "categories": categories
        }

    ftd_df = coco_closed[coco_closed["Biz_Date"] == report_date_str]
    prev_ftd_df = coco_closed[coco_closed["Biz_Date"] == prev_day_str]
    mtd_df = coco_closed[coco_closed["Biz_Date"].isin(mtd_dates)]
    prev_mtd_df = coco_closed[coco_closed["Biz_Date"].isin(prev_mtd_dates)]

    ftd_sum = summarize_slice(ftd_df, prev_ftd_df, f"Yesterday ({report_date_str})", ftd_target_total)
    mtd_sum = summarize_slice(mtd_df, prev_mtd_df, f"MTD ({month_start} to {report_date_str})", mtd_target_total)

    f_ch = ftd_df.groupby("Channel_Group", as_index=False).agg(FTD_Orders=("Net_Sales", "count"), FTD_Sales=("Net_Sales", "sum")) if not ftd_df.empty else pd.DataFrame(columns=["Channel_Group", "FTD_Orders", "FTD_Sales"])
    m_ch = mtd_df.groupby("Channel_Group", as_index=False).agg(MTD_Orders=("Net_Sales", "count"), MTD_Sales=("Net_Sales", "sum")) if not mtd_df.empty else pd.DataFrame(columns=["Channel_Group", "MTD_Orders", "MTD_Sales"])
    ch_merged = pd.merge(f_ch, m_ch, on="Channel_Group", how="outer").fillna(0).sort_values("MTD_Sales", ascending=False)

    f_st = ftd_df.groupby(["City", "branchName"], as_index=False).agg(FTD_Orders=("Net_Sales", "count"), FTD_Sales=("Net_Sales", "sum")) if not ftd_df.empty else pd.DataFrame(columns=["City", "branchName", "FTD_Orders", "FTD_Sales"])
    m_st = mtd_df.groupby(["City", "branchName"], as_index=False).agg(MTD_Orders=("Net_Sales", "count"), MTD_Sales=("Net_Sales", "sum")) if not mtd_df.empty else pd.DataFrame(columns=["City", "branchName", "MTD_Orders", "MTD_Sales"])
    st_merged = pd.merge(f_st, m_st, on=["City", "branchName"], how="outer").fillna(0).rename(columns={"branchName": "Store_Name"}).sort_values("FTD_Sales", ascending=False)

    all_coco_names = set(coco_master["Store Name"].unique())
    sold_ftd_names = set(ftd_df["branchName"].unique()) if not ftd_df.empty else set()
    zero_stores_cnt = len(all_coco_names - sold_ftd_names)

    payload = {
        "ok": True,
        "selectedDate": report_date_str,
        "ftdDate": report_date_str,
        "mtdThroughDate": report_date_str,
        "generatedAt": now_ist.strftime("%d-%b-%Y %I:%M %p IST"),
        "logoUrl": os.environ.get("FB_LOGO_URL", ""),
        "activeStoresCount": len(all_coco_names),
        "zeroSalesStoresCount": zero_stores_cnt,
        "ftd": ftd_sum,
        "mtd": mtd_sum,
        "channels": ch_merged.to_dict(orient="records"),
        "allStores": st_merged.to_dict(orient="records")
    }

    with open("ceo_ftd_mtd_dashboard.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

    try:
        ws = sh.worksheet("CEO_FTD_MTD_Summary")
    except Exception:
        ws = sh.add_worksheet(title="CEO_FTD_MTD_Summary", rows="100", cols="10")
    ws.clear()
    ws.update([["Key", "JSON_Payload"], ["CEO_DASHBOARD", json.dumps(payload)]])
    print(f"✅ Exported ceo_ftd_mtd_dashboard.json (FTD={report_date_str}, MTD={month_start}..{report_date_str})")

if __name__ == "__main__":
    build_ceo_ftd_mtd()
