"""
Separate Availability-Based Revenue Loss Email
------------------------------------------------
Reads ONLY Stock Avail % from the availability workbook.
Uses Rista Today and Last Week sales, matched at the same business-hour cutoff.
Estimated loss = Last Week revenue * (1 - Stock Availability %).

Required GitHub Actions secrets:
  API_KEY, SECRET_KEY, GOOGLE_CREDENTIALS,
  EMAIL_USER, EMAIL_PASS
Optional:
  EMAIL_TO_REVENUE_LOSS (falls back to EMAIL_TO)
  EMAIL_CC_REVENUE_LOSS (falls back to EMAIL_CC)

Important:
  - Share the availability spreadsheet with the service-account email in
    GOOGLE_CREDENTIALS (Viewer access is sufficient).
  - City-level rollup requires a "City" column in Sales Dashboard > Help Sheet
    (G:M). If it is absent, the script labels the city table "City (mapping
    required)" and uses the available Region only as a fallback; do not treat
    state/region codes as cities.
"""

import os
import json
import time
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
SALES_MASTER_SHEET_NAME = "Sales Dashboard"
AVAILABILITY_TAB_CANDIDATES = ["All Store", "All Stores"]
BRANDS = ["Frozen Bottle", "Madno"]
SOURCE_SALES_SHEET_ID = "1CVUS-BSBfDIoQI4Yk2GB4_Zp1CIJRF-9YRfpvCih-FM"


def ist_now():
    return datetime.utcnow() + timedelta(hours=5, minutes=30)


def get_api_headers():
    api_key = os.environ["API_KEY"]
    secret = os.environ["SECRET_KEY"]
    token = jwt.encode(
        {"iss": api_key, "iat": int(time.time())},
        secret,
        algorithm="HS256"
    )
    return {
        "x-api-key": api_key,
        "x-api-token": token,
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


def fetch_branch_sales(branch, day, request_headers):
    rows = []
    last_key = None
    while True:
        params = {"branch": branch, "day": day}
        if last_key:
            params["lastKey"] = last_key
        response = requests.get(
            "https://api.ristaapps.com/v1/sales/summary",
            headers=request_headers,
            params=params,
            timeout=30
        )
        response.raise_for_status()
        payload = response.json()
        batch = payload.get("data", []) if isinstance(payload, dict) else []
        if batch:
            rows.extend(batch)
        last_key = payload.get("lastKey") if isinstance(payload, dict) else None
        if not last_key or not batch:
            break
    return rows


def fetch_sales_for_day(branches, day, request_headers):
    all_rows = []
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = [
            pool.submit(fetch_branch_sales, branch, day, request_headers)
            for branch in branches
        ]
        for future in as_completed(futures):
            all_rows.extend(future.result())
    return pd.json_normalize(all_rows) if all_rows else pd.DataFrame()


def prepare_sales(df, data_type):
    if df.empty:
        return df
    if "invoiceDate" not in df.columns:
        raise ValueError("Rista sales response has no invoiceDate column")
    df = df.copy()
    df["invoiceDate"] = pd.to_datetime(df["invoiceDate"], errors="coerce")
    # Rista API timestamps are handled in the same local-business-time manner
    # as the existing rista_live.py script.
    try:
        if df["invoiceDate"].dt.tz is not None:
            df["invoiceDate"] = df["invoiceDate"].dt.tz_localize(None)
    except (AttributeError, TypeError):
        pass
    df["Hour"] = df["invoiceDate"].dt.hour
    df["Date"] = df["invoiceDate"].apply(
        lambda x: (x - pd.Timedelta(days=1)).date()
        if pd.notna(x) and x.hour < 5
        else (x.date() if pd.notna(x) else pd.NaT)
    )
    for col in ["netAmount", "chargeAmount", "grossAmount", "discountAmount"]:
        if col not in df.columns:
            df[col] = 0
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
    if "status" not in df.columns:
        df["status"] = ""
    if "branchName" not in df.columns:
        df["branchName"] = ""
    if "channel" not in df.columns:
        df["channel"] = ""
    df["Net Sales"] = (df["netAmount"] + df["chargeAmount"]).where(
        df["status"].astype(str).str.lower().eq("closed"), 0
    )
    df["Data_Type"] = data_type
    return df


def read_master_maps(client):
    ws = client.open(SALES_MASTER_SHEET_NAME).worksheet("Help Sheet")
    branch_values = ws.get("G:M")
    if not branch_values or len(branch_values) < 2:
        raise ValueError("Help Sheet G:M store master is empty")
    branch_master = pd.DataFrame(branch_values[1:], columns=branch_values[0])
    branch_master.columns = [str(c).strip() for c in branch_master.columns]
    for col in branch_master.columns:
        branch_master[col] = branch_master[col].fillna("").astype(str).str.strip()

    required = {"Store Name", "Ownership", "Region"}
    missing = required - set(branch_master.columns)
    if missing:
        raise ValueError(f"Help Sheet G:M missing columns: {sorted(missing)}")

    source_values = ws.get("D:F")
    source_master = pd.DataFrame(source_values[1:], columns=source_values[0])
    source_master.columns = [str(c).strip() for c in source_master.columns]
    for col in source_master.columns:
        source_master[col] = source_master[col].fillna("").astype(str).str.strip()

    source_master["Channel"] = source_master["Channel"].str.upper()
    branch_master["Store Name"] = branch_master["Store Name"].str.strip()
    store_type = dict(zip(branch_master["Store Name"], branch_master["Ownership"]))
    region_map = dict(zip(branch_master["Store Name"], branch_master["Region"]))
    city_col = next((c for c in branch_master.columns if c.lower() == "city"), None)
    city_map = (
        dict(zip(branch_master["Store Name"], branch_master[city_col]))
        if city_col else {}
    )
    source_map = dict(zip(source_master["Channel"].str.upper(), source_master["Source Group"]))
    brand_map = dict(zip(source_master["Channel"].str.upper(), source_master["Brand"]))
    return store_type, region_map, city_map, source_map, brand_map, bool(city_col)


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


def read_stock_availability(client):
    spreadsheet = client.open_by_key(AVAILABILITY_SHEET_ID)
    ws = None
    for tab in AVAILABILITY_TAB_CANDIDATES:
        try:
            ws = spreadsheet.worksheet(tab)
            break
        except gspread.WorksheetNotFound:
            continue
    if ws is None:
        raise ValueError(
            "Availability tab not found. Expected 'All Store' or 'All Stores'."
        )

    values = ws.get_all_values()
    if len(values) < 6:
        raise ValueError("Availability tab does not contain expected header/data rows")

    # The supplied workbook screenshot has brand group headings on row 4,
    # metric headings on row 5, and store data from row 6.
    brand_row = values[3]
    metric_row = values[4]
    width = max(len(brand_row), len(metric_row))
    brand_row = brand_row + [""] * (width - len(brand_row))
    metric_row = metric_row + [""] * (width - len(metric_row))

    current_brand = ""
    col_brand = {}
    for idx in range(width):
        cell = str(brand_row[idx]).strip()
        if cell:
            current_brand = cell
        col_brand[idx] = current_brand

    store_col = 0
    stock_cols = {}
    for idx, header in enumerate(metric_row):
        h = " ".join(str(header).lower().replace("%", "%").split())
        if "stock avail" in h:
            brand = col_brand.get(idx, "")
            normalized = brand.strip().lower()
            if normalized in {"frozen bottle", "madno"}:
                stock_cols[brand.strip()] = idx

    if not stock_cols:
        raise ValueError(
            "Could not locate Stock Avail % columns under Frozen Bottle and Madno. "
            "Check the merged brand header row and metric header row."
        )

    rows = []
    for row in values[5:]:
        row = row + [""] * (width - len(row))
        store = str(row[store_col]).strip()
        if not store or store.lower() in {"store", "total"}:
            continue
        item = {"Store Name": store}
        for brand in BRANDS:
            idx = next(
                (i for b, i in stock_cols.items() if b.lower() == brand.lower()),
                None
            )
            item[brand] = parse_percent(row[idx]) if idx is not None else None
        rows.append(item)

    availability = pd.DataFrame(rows)
    if availability.empty:
        raise ValueError("No store availability rows found in the All Store tab")
    availability["Store Key"] = availability["Store Name"].str.strip().str.casefold()
    availability = availability.drop_duplicates("Store Key", keep="last")
    return availability


def make_sales_frame(client, now):
    request_headers = get_api_headers()
    branch_response = requests.get(
        "https://api.ristaapps.com/v1/branch/list",
        headers=request_headers,
        timeout=30
    )
    branch_response.raise_for_status()
    branch_payload = branch_response.json()
    branch_list = branch_payload.get("data", []) if isinstance(branch_payload, dict) else branch_payload
    branches = [
        b["branchCode"] for b in branch_list
        if b.get("status") == "Active" and b.get("branchCode")
    ]
    if not branches:
        raise ValueError("Rista returned no active branches")

    business_day = get_business_day(now)
    today_str = business_day.strftime("%Y-%m-%d")
    lw_day = (business_day - timedelta(days=7)).strftime("%Y-%m-%d")
    today_raw = fetch_sales_for_day(branches, today_str, request_headers)
    lw_raw = fetch_sales_for_day(branches, lw_day, request_headers)
    today_df = prepare_sales(today_raw, "Today")
    lw_df = prepare_sales(lw_raw, "Last Week")
    return today_df, lw_df


def business_hour_cut(df, now):
    if df.empty:
        return df.copy()
    df = df.copy()
    df["BusinessHour"] = df["Hour"].apply(lambda h: h if h >= 8 else h + 24)
    current_hour = now.hour
    cutoff_hour = current_hour + 24 if current_hour < 8 else current_hour - 1
    return df[
        (df["BusinessHour"] >= 8) &
        (df["BusinessHour"] <= cutoff_hour)
    ].copy()


def build_loss_dataset(today_df, lw_df, maps, availability, now):
    store_type, region_map, city_map, source_map, brand_map, has_city = maps

    for df in (today_df, lw_df):
        df["channel"] = df["channel"].astype(str).str.strip().str.upper()
        df["Store Type"] = df["branchName"].astype(str).str.strip().map(store_type).fillna("UNKNOWN")
        df["Brand"] = df["channel"].map(brand_map).fillna("Unknown")
        df["Region"] = df["branchName"].astype(str).str.strip().map(region_map).fillna("UNKNOWN")
        df["City"] = (
            df["branchName"].astype(str).str.strip().map(city_map).fillna("Unmapped")
            if has_city else "City mapping required"
        )

    today_df = today_df[
        (today_df["Store Type"].str.upper() == "COCO") &
        (today_df["status"].astype(str).str.lower() == "closed") &
        (today_df["Brand"].isin(BRANDS))
    ].copy()
    lw_df = lw_df[
        (lw_df["Store Type"].str.upper() == "COCO") &
        (lw_df["status"].astype(str).str.lower() == "closed") &
        (lw_df["Brand"].isin(BRANDS))
    ].copy()

    today_df = business_hour_cut(today_df, now)
    lw_df = business_hour_cut(lw_df, now)

    key = ["branchName", "Brand"]
    today_agg = today_df.groupby(key, dropna=False).agg(
        **{"Today's Rev": ("Net Sales", "sum")}
    ).reset_index()
    lw_agg = lw_df.groupby(key, dropna=False).agg(
        **{"LW Rev": ("Net Sales", "sum")}
    ).reset_index()

    store_brand = today_agg.merge(lw_agg, on=key, how="outer").fillna(0)
    store_brand["Store Key"] = store_brand["branchName"].astype(str).str.strip().str.casefold()
    store_brand = store_brand.merge(
        availability[["Store Key"] + BRANDS],
        on="Store Key",
        how="left"
    )
    store_brand["Availability %"] = store_brand.apply(
        lambda r: r.get(r["Brand"]) if pd.notna(r.get(r["Brand"])) else None,
        axis=1
    )
    store_brand["Revenue Loss"] = store_brand.apply(
        lambda r: (
            max(float(r["LW Rev"]), 0) * (1 - float(r["Availability %"]))
            if pd.notna(r["Availability %"]) else None
        ),
        axis=1
    )
    city_lookup = dict(zip(today_df["branchName"], today_df["City"]))
    region_lookup = dict(zip(today_df["branchName"], today_df["Region"]))
    store_brand["City"] = store_brand["branchName"].map(city_lookup).fillna(
        store_brand["branchName"].map(city_map).fillna("Unmapped") if has_city else "City mapping required"
    )
    store_brand["Region"] = store_brand["branchName"].map(region_lookup).fillna(
        store_brand["branchName"].map(region_map).fillna("UNKNOWN")
    )
    return store_brand, has_city


def aggregate_report(df, group_cols, label_col):
    if df.empty:
        return pd.DataFrame(columns=[
            label_col, "Availability %", "Today's Rev", "LW Rev", "Revenue Loss"
        ])
    valid = df[df["Availability %"].notna()].copy()
    grouped = df.groupby(group_cols, dropna=False)
    rows = []
    for key, part in grouped:
        if not isinstance(key, tuple):
            key = (key,)
        label = " / ".join(str(x) for x in key)
        valid_part = part[part["Availability %"].notna()]
        lw_valid = valid_part["LW Rev"].clip(lower=0).sum()
        weighted_avail = (
            (valid_part["LW Rev"].clip(lower=0) * valid_part["Availability %"]).sum()
            / lw_valid
            if lw_valid > 0 else (
                valid_part["Availability %"].mean() if not valid_part.empty else None
            )
        )
        loss = valid_part["Revenue Loss"].sum(min_count=1)
        rows.append({
            label_col: label,
            "Availability %": weighted_avail,
            "Today's Rev": part["Today's Rev"].sum(),
            "LW Rev": part["LW Rev"].sum(),
            "Revenue Loss": loss
        })
    result = pd.DataFrame(rows)
    total_valid = df[df["Availability %"].notna()]
    lw_valid = total_valid["LW Rev"].clip(lower=0).sum()
    total_avail = (
        (total_valid["LW Rev"].clip(lower=0) * total_valid["Availability %"]).sum() / lw_valid
        if lw_valid > 0 else (
            total_valid["Availability %"].mean() if not total_valid.empty else None
        )
    )
    total_row = pd.DataFrame([{
        label_col: "TOTAL",
        "Availability %": total_avail,
        "Today's Rev": df["Today's Rev"].sum(),
        "LW Rev": df["LW Rev"].sum(),
        "Revenue Loss": total_valid["Revenue Loss"].sum(min_count=1)
    }])
    return pd.concat([result, total_row], ignore_index=True)


def build_store_wide(df):
    rows = []
    stores = sorted(df["branchName"].dropna().unique())
    for store in stores:
        row = {"Store Name": store}
        for brand in BRANDS:
            part = df[(df["branchName"] == store) & (df["Brand"] == brand)]
            if part.empty:
                values = {"Availability %": None, "Today's Rev": 0, "LW Rev": 0, "Revenue Loss": None}
            else:
                r = part.iloc[0]
                values = {
                    "Availability %": r["Availability %"],
                    "Today's Rev": r["Today's Rev"],
                    "LW Rev": r["LW Rev"],
                    "Revenue Loss": r["Revenue Loss"]
                }
            for metric, value in values.items():
                row[f"{brand} {metric}"] = value
        rows.append(row)

    result = pd.DataFrame(rows)
    total = {"Store Name": "TOTAL"}
    for brand in BRANDS:
        part = df[df["Brand"] == brand]
        valid = part[part["Availability %"].notna()]
        lw_valid = valid["LW Rev"].clip(lower=0).sum()
        avail = (
            (valid["LW Rev"].clip(lower=0) * valid["Availability %"]).sum() / lw_valid
            if lw_valid > 0 else (valid["Availability %"].mean() if not valid.empty else None)
        )
        total[f"{brand} Availability %"] = avail
        total[f"{brand} Today's Rev"] = part["Today's Rev"].sum()
        total[f"{brand} LW Rev"] = part["LW Rev"].sum()
        total[f"{brand} Revenue Loss"] = valid["Revenue Loss"].sum(min_count=1)
    return pd.concat([result, pd.DataFrame([total])], ignore_index=True)


def format_money(v):
    return "" if pd.isna(v) else f"₹{float(v):,.0f}"


def format_pct(v):
    return "N/A" if pd.isna(v) else f"{float(v) * 100:.1f}%"


def html_table(df, percentage_cols=None, money_cols=None):
    percentage_cols = set(percentage_cols or [])
    money_cols = set(money_cols or [])
    show = df.copy()
    for col in show.columns:
        if col in percentage_cols or col.endswith("Availability %"):
            show[col] = show[col].apply(format_pct)
        elif col in money_cols or col.endswith("Today's Rev") or col.endswith("LW Rev") or col.endswith("Revenue Loss"):
            show[col] = show[col].apply(format_money)
    return show.to_html(index=False, escape=True, border=0, na_rep="N/A").replace(
        '<table border="0" class="dataframe">',
        '<table style="border-collapse:collapse;font-family:Arial;font-size:12px;background:#fff;">'
    ).replace(
        "<th>",
        '<th style="background:#1f4e78;color:#fff;padding:8px;border:1px solid #d9d9d9;text-align:center;">'
    ).replace(
        "<td>",
        '<td style="padding:7px;border:1px solid #e5e5e5;white-space:nowrap;">'
    )


def create_insights(brand_df, city_df, store_df, has_city):
    usable_brand = brand_df[brand_df["Brand"] != "TOTAL"].copy()
    usable_brand["LossSort"] = pd.to_numeric(usable_brand["Revenue Loss"], errors="coerce").fillna(0)
    worst_brand = usable_brand.sort_values("LossSort", ascending=False).head(1)
    brand_text = (
        f"{worst_brand.iloc[0]['Brand']} has the highest estimated loss "
        f"({format_money(worst_brand.iloc[0]['Revenue Loss'])})."
        if not worst_brand.empty else "Brand loss insight unavailable."
    )

    if has_city:
        c = city_df[city_df["City"] != "TOTAL"].copy()
        c["LossSort"] = pd.to_numeric(c["Revenue Loss"], errors="coerce").fillna(0)
        worst_city = c.sort_values("LossSort", ascending=False).head(1)
        city_text = (
            f"{worst_city.iloc[0]['City']} has the highest estimated loss "
            f"({format_money(worst_city.iloc[0]['Revenue Loss'])})."
            if not worst_city.empty else "City loss insight unavailable."
        )
    else:
        city_text = (
            "City ranking is not available: add a City column to Help Sheet G:M. "
            "The report will not mislabel state/region codes as cities."
        )

    s = store_df.copy()
    s["LossSort"] = pd.to_numeric(s["Revenue Loss"], errors="coerce").fillna(0)
    worst_store = s.sort_values("LossSort", ascending=False).head(1)
    store_text = (
        f"{worst_store.iloc[0]['branchName']} ({worst_store.iloc[0]['Brand']}) "
        f"has the highest estimated loss ({format_money(worst_store.iloc[0]['Revenue Loss'])})."
        if not worst_store.empty else "Store loss insight unavailable."
    )
    return brand_text, city_text, store_text


def send_report(brand_table, city_table, store_table, store_df, has_city, now):
    user = os.environ["EMAIL_USER"]
    password = os.environ["EMAIL_PASS"]
    to_email = os.getenv("EMAIL_TO_REVENUE_LOSS") or os.getenv("EMAIL_TO", "")
    cc_email = os.getenv("EMAIL_CC_REVENUE_LOSS") or os.getenv("EMAIL_CC", "")
    if not to_email.strip():
        raise ValueError("Set EMAIL_TO_REVENUE_LOSS or EMAIL_TO for the separate Revenue Loss email")

    brand_total = brand_table[brand_table["Brand"] == "TOTAL"].iloc[0]
    total_avail = brand_total["Availability %"]
    total_loss = brand_total["Revenue Loss"]
    brand_insight, city_insight, store_insight = create_insights(
        brand_table, city_table, store_df, has_city
    )
    city_heading = "City Level" if has_city else "Region Level (add City column to Help Sheet for city view)"

    body = f"""
    <div style="font-family:Arial;background:#f4f6f9;padding:20px;color:#222">
      <h1 style="color:#1f4e78">📉 Availability & Estimated Revenue Loss</h1>
      <p>Business date: <b>{get_business_day(now).strftime('%d %b %Y')}</b>
      | Data till: <b>{now.strftime('%I:%M %p')}</b></p>
      <div style="background:#fff;padding:16px;border-radius:8px;margin-bottom:18px">
        <h2>Executive Insights</h2>
        <p><b>Overall Stock Availability:</b> {format_pct(total_avail)}</p>
        <p><b>Total Estimated Revenue Loss:</b> {format_money(total_loss)}</p>
        <ul>
          <li>{brand_insight}</li>
          <li>{city_insight}</li>
          <li>{store_insight}</li>
        </ul>
        <p style="font-size:11px;color:#666">
          Estimated loss is an availability-based estimate, not a verified causal loss:
          Last Week revenue × (1 − Stock Avail %). Only Stock Avail % is used from the
          availability workbook; Item Avail %, OOS hours, Store-off hours and OOS Now
          are intentionally excluded.
        </p>
      </div>
      <h2>1. Overall Brand Performance</h2>
      {html_table(brand_table, percentage_cols=['Availability %'],
                  money_cols=["Today's Rev","LW Rev","Revenue Loss"])}
      <br/>
      <h2>2. {city_heading}</h2>
      {html_table(city_table, percentage_cols=['Availability %'],
                  money_cols=["Today's Rev","LW Rev","Revenue Loss"])}
      <br/>
      <h2>3. Brand × Store Performance</h2>
      <p><b>Frozen Bottle and Madno</b></p>
      {html_table(store_table)}
      <p style="font-size:11px;color:#666">
        Availability is weighted by Last Week revenue where available. Revenue values
        compare Today and Last Week at the same reporting-hour cutoff. Lubov is excluded.
      </p>
    </div>
    """

    msg = MIMEMultipart("alternative")
    msg["From"] = user
    msg["To"] = to_email
    if cc_email:
        msg["Cc"] = cc_email
    msg["Subject"] = f"📉 Availability Revenue Loss - {get_business_day(now).strftime('%d %b %Y')}"
    msg.attach(MIMEText(body, "html", "utf-8"))

    recipients = [x.strip() for x in (to_email + "," + cc_email).split(",") if x.strip()]
    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
        server.starttls()
        server.login(user, password)
        server.sendmail(user, recipients, msg.as_string())
    log.info("Separate Revenue Loss email sent to %s", ", ".join(recipients))


def run_revenue_loss_report():
    now = ist_now()
    client = get_gspread_client()
    maps = read_master_maps(client)
    availability = read_stock_availability(client)
    today_df, lw_df = make_sales_frame(client, now)
    if today_df.empty:
        raise RuntimeError("No Rista sales returned for today; Revenue Loss email not sent")
    store_df, has_city = build_loss_dataset(today_df, lw_df, maps, availability, now)

    brand_table = aggregate_report(store_df, ["Brand"], "Brand")
    city_col = "City" if has_city else "Region"
    city_label = "City" if has_city else "Region"
    city_table = aggregate_report(store_df, [city_col], city_label)
    store_table = build_store_wide(store_df)

    # Preserve underlying numeric values for insight and table formatters.
    log.info(
        "Revenue loss rows=%s; availability coverage=%s/%s stores",
        len(store_df),
        store_df["Availability %"].notna().sum(),
        store_df["branchName"].nunique()
    )
    send_report(brand_table, city_table, store_table, store_df, has_city, now)


if __name__ == "__main__":
    run_revenue_loss_report()
