import os
import json
import time
import uuid
import logging
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

import jwt
import requests
import gspread
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload
from playwright.sync_api import sync_playwright

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("whatsapp_sales_cards")

IST = timezone(timedelta(hours=5, minutes=30))
CARDS_FOLDER_ID = os.environ.get("CARDS_FOLDER_ID", "1abonIWKPePlDd_DYyuw-9yUKJiSUSG18").strip()
SALES_MASTER_SHEET_ID = "1CVUS-BSBfDIoQI4Yk2GB4_Zp1CIJRF-9YRfpvCih-FM"
BRANDS = {"Frozen Bottle", "Madno"}


def fmt_lacs(val: float) -> str:
    return f"₹{val / 100_000:.2f} L"


def fmt_inr(val: float) -> str:
    return f"₹{val:,.0f}"


def rista_headers() -> dict:
    api_key = os.environ["API_KEY"]
    secret = os.environ["SECRET_KEY"]
    jti = str(uuid.uuid4())
    token = jwt.encode(
        {"iss": api_key, "iat": int(time.time()), "jti": jti},
        secret,
        algorithm="HS256",
    )
    return {
        "x-api-key": api_key,
        "x-api-token": token,
        "x-message-id": jti,
        "content-type": "application/json",
    }


def api_get_retry(url: str, params: dict = None, timeout: int = 45) -> dict:
    for attempt in range(3):
        try:
            resp = requests.get(url, headers=rista_headers(), params=params, timeout=timeout)
            resp.raise_for_status()
            return resp.json() or {}
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(1.5 * (attempt + 1))
    return {}


def get_google_creds():
    info = json.loads(os.environ["GOOGLE_CREDENTIALS"])
    log.info("Service account: %s", info.get("client_email", "unknown"))
    return Credentials.from_service_account_info(
        info,
        scopes=[
            "https://www.googleapis.com/auth/spreadsheets.readonly",
            "https://www.googleapis.com/auth/drive",
        ],
    )


def load_coco_branches(creds) -> dict:
    """Returns {branchCode: Store Name} for all active COCO outlets."""
    gc = gspread.authorize(creds)
    ws = gc.open_by_key(SALES_MASTER_SHEET_ID).worksheet("Help Sheet")
    vals = ws.get("G:N")
    headers = [str(c).strip() for c in vals[0]]
    idx_store = headers.index("Store Name")
    idx_own = headers.index("Ownership")
    idx_code = headers.index("branchCode") if "branchCode" in headers else -1

    coco_names = {}
    sheet_codes = {}
    for row in vals[1:]:
        if len(row) <= max(idx_store, idx_own):
            continue
        store = str(row[idx_store]).strip()
        own = str(row[idx_own]).strip().upper()
        if store and own == "COCO":
            coco_names[store.lower()] = store
            if idx_code >= 0 and len(row) > idx_code and str(row[idx_code]).strip():
                sheet_codes[str(row[idx_code]).strip()] = store

    branch_payload = api_get_retry("https://api.ristaapps.com/v1/branch/list", timeout=30)
    b_list = branch_payload if isinstance(branch_payload, list) else (branch_payload.get("data") or [])
    matched = {}
    for b in b_list:
        if b.get("status") != "Active":
            continue
        code = str(b.get("branchCode") or "").strip()
        b_name = str(b.get("branchName") or "").strip()
        if not code:
            continue
        if code in sheet_codes:
            matched[code] = sheet_codes[code]
        elif b_name.lower() in coco_names:
            matched[code] = coco_names[b_name.lower()]

    log.info("Matched %s active COCO branches", len(matched))
    return matched


def fetch_sales_branch_day(branch_code: str, day_str: str) -> list:
    rows = []
    last_key = None
    seen = set()
    while True:
        params = {"branch": branch_code, "day": day_str}
        if last_key:
            params["lastKey"] = last_key
        payload = api_get_retry("https://api.ristaapps.com/v1/sales/page", params=params, timeout=45)
        batch = payload.get("data") or []
        rows.extend(batch)
        last_key = payload.get("lastKey")
        if not last_key or last_key in seen or not batch:
            break
        seen.add(last_key)
    return rows


def fetch_all_invoices_for_dates(coco_branches: dict, date_strings: list) -> list:
    tasks = [(code, d) for d in date_strings for code in coco_branches.keys()]
    all_invoices = []
    with ThreadPoolExecutor(max_workers=14) as pool:
        futures = [pool.submit(fetch_sales_branch_day, code, d) for code, d in tasks]
        for fut in as_completed(futures):
            all_invoices.extend(fut.result())
    return all_invoices


def build_summary(invoices: list, coco_branches: dict, mode_label: str, date_range_text: str) -> dict:
    net_rev = 0.0
    orders = 0
    instore_orders = 0
    online_orders = 0
    store_rev = {}
    store_orders = {}
    cat_rev = {}

    for inv in invoices:
        if str(inv.get("status") or "").strip().lower() != "closed":
            continue
        b_code = str(inv.get("branchCode") or "").strip()
        store = coco_branches.get(b_code, str(inv.get("branchName") or b_code).strip())

        ch = str(inv.get("channel") or "").strip().upper()
        if "B2B" in ch or "LUBOV" in ch or "BOBA" in ch:
            continue

        orders += 1
        if "INSTORE" in ch or "DINE" in ch or "POS" in ch or "TAKEAWAY" in ch:
            instore_orders += 1
        else:
            online_orders += 1

        inv_net = 0.0
        for it in inv.get("items") or []:
            item_rev = float(it.get("netAmount") or 0.0) + float(it.get("charges") or 0.0)
            inv_net += item_rev
            cat = str(it.get("categoryName") or "Other").strip() or "Other"
            cat_rev[cat] = cat_rev.get(cat, 0.0) + item_rev

        if inv_net == 0.0:
            inv_net = float(inv.get("netAmount") or 0.0) + float(inv.get("charges") or inv.get("totalCharges") or 0.0)

        net_rev += inv_net
        store_rev[store] = store_rev.get(store, 0.0) + inv_net
        store_orders[store] = store_orders.get(store, 0) + 1

    top_stores = sorted(store_rev.items(), key=lambda x: x[1], reverse=True)
    top_store = top_stores[0] if top_stores else ("N/A", 0.0)
    runner_up = top_stores[1] if len(top_stores) > 1 else ("N/A", 0.0)

    cat_total = sum(cat_rev.values()) or 1.0
    top_cats = [
        (k, v, round(v * 100.0 / cat_total))
        for k, v in sorted(cat_rev.items(), key=lambda x: x[1], reverse=True)[:4]
    ]
    while len(top_cats) < 4:
        top_cats.append(("Other", 0.0, 0))

    aov = (net_rev / orders) if orders else 0.0

    return {
        "mode": mode_label,
        "date_range": date_range_text,
        "active_stores": len(store_rev),
        "total_coco": len(coco_branches),
        "net_rev_lacs": fmt_lacs(net_rev),
        "net_rev_inr": fmt_inr(net_rev),
        "orders": f"{orders:,}",
        "instore_orders": f"{instore_orders:,}",
        "online_orders": f"{online_orders:,}",
        "aov": fmt_inr(aov),
        "top_store_name": top_store[0],
        "top_store_rev": fmt_lacs(top_store[1]),
        "top_store_orders": f"{store_orders.get(top_store[0], 0):,}",
        "runner_up_name": runner_up[0],
        "runner_up_rev": fmt_lacs(runner_up[1]),
        "top_cats": top_cats,
    }


def render_card_html(data: dict, generated_ist: str) -> str:
    cat_items_html = "".join(
        f"<li>&#9654; {name} : <b>{fmt_lacs(val)}</b> ({pct}%)</li>"
        for name, val, pct in data["top_cats"]
    )
    return f"""<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<style>
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{
    width: 720px;
    background: #140b05;
    font-family: 'Segoe UI', Arial, sans-serif;
    color: #fff;
    padding: 18px;
  }}
  .poster {{
    border: 4px solid #f5b700;
    border-radius: 22px;
    background: radial-gradient(circle at top, #3b1908 0%, #170a04 70%);
    padding: 20px;
  }}
  .header {{
    text-align: center;
    padding-bottom: 16px;
    border-bottom: 2px solid rgba(245,183,0,0.45);
    margin-bottom: 16px;
  }}
  .brand-badge {{
    display: inline-block;
    background: #d90429;
    color: #fff;
    font-weight: 800;
    font-size: 13px;
    letter-spacing: 1.5px;
    padding: 5px 14px;
    border-radius: 999px;
    text-transform: uppercase;
  }}
  .title {{
    font-size: 42px;
    font-weight: 900;
    color: #ffd166;
    text-transform: uppercase;
    margin-top: 10px;
    letter-spacing: 1px;
  }}
  .subtitle {{
    font-size: 18px;
    color: #ffedd5;
    margin-top: 4px;
  }}
  .row-card {{
    display: flex;
    align-items: stretch;
    border-radius: 16px;
    overflow: hidden;
    margin-bottom: 12px;
    border: 2px solid #f5b700;
    background: #fff;
    color: #111827;
  }}
  .row-left {{
    width: 215px;
    background: linear-gradient(180deg, #1d3557 0%, #0f172a 100%);
    color: #ffd166;
    padding: 14px;
    display: flex;
    flex-direction: column;
    justify-content: center;
    text-align: center;
    font-weight: 800;
    font-size: 17px;
  }}
  .row-right {{
    flex: 1;
    padding: 14px 18px;
    font-size: 16px;
    line-height: 1.55;
  }}
  .row-right ul {{ list-style: none; }}
  .highlight {{
    background: #ffd166;
    color: #111827;
    padding: 1px 7px;
    border-radius: 6px;
    font-weight: 900;
  }}
  .footer {{
    text-align: center;
    font-size: 13px;
    color: #fde68a;
    margin-top: 10px;
    letter-spacing: 0.6px;
  }}
</style>
</head>
<body>
  <div class="poster">
    <div class="header">
      <span class="brand-badge">FROZEN BOTTLE &bull; {data["mode"]} COCO REPORT</span>
      <div class="title">Sales Dashboard</div>
      <div class="subtitle">{data["date_range"]} &bull; {data["active_stores"]}/{data["total_coco"]} Active COCO Stores</div>
    </div>

    <div class="row-card">
      <div class="row-left">Net Revenue<br>({data["mode"]})</div>
      <div class="row-right">
        <ul>
          <li>&bull; Net Revenue : <span class="highlight">{data["net_rev_lacs"]}</span> ({data["net_rev_inr"]})</li>
          <li>&bull; KPI Standard : Net Amount + Charges</li>
        </ul>
      </div>
    </div>

    <div class="row-card">
      <div class="row-left">Total Orders<br>/ Bills</div>
      <div class="row-right">
        <ul>
          <li>&bull; Total Orders : <b>{data["orders"]}</b></li>
          <li>&bull; In-Store : <b>{data["instore_orders"]}</b> &nbsp;|&nbsp; Online : <b>{data["online_orders"]}</b></li>
          <li>&bull; Avg Order Value (AOV) : <b>{data["aov"]}</b></li>
        </ul>
      </div>
    </div>

    <div class="row-card">
      <div class="row-left">Top Performing<br>Store</div>
      <div class="row-right">
        <ul>
          <li>&bull; Store : <b>{data["top_store_name"]}</b></li>
          <li>&bull; Net Revenue : <b>{data["top_store_rev"]}</b> &nbsp;|&nbsp; Orders : <b>{data["top_store_orders"]}</b></li>
          <li>&#9654; Runner-up : {data["runner_up_name"]} ({data["runner_up_rev"]})</li>
        </ul>
      </div>
    </div>

    <div class="row-card">
      <div class="row-left">Category<br>Revenue</div>
      <div class="row-right">
        <ul>{cat_items_html}</ul>
      </div>
    </div>

    <div class="footer">UPDATED {generated_ist} &bull; NET REVENUE IN LACS &bull; WHATSAPP SUMMARY</div>
  </div>
</body>
</html>
"""


def render_png(html_str: str, out_path: str):
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 720, "height": 1200}, device_scale_factor=2)
        page.set_content(html_str, wait_until="load")
        page.locator(".poster").screenshot(path=out_path)
        browser.close()


def sync_pngs_to_drive(creds, folder_id: str, png_paths: list):
    """Deletes all old PNG files in the target Drive folder and uploads the new PNGs."""
    drive = build("drive", "v3", credentials=creds)

    # 1. List and delete existing PNG files in the folder
    query = f"'{folder_id}' in parents and mimeType = 'image/png' and trashed = false"
    existing = drive.files().list(
        q=query,
        fields="files(id, name)",
        supportsAllDrives=True,
        includeItemsFromAllDrives=True,
    ).execute().get("files", [])

    for f in existing:
        try:
            drive.files().delete(fileId=f["id"], supportsAllDrives=True).execute()
            log.info("Deleted old PNG from Drive: %s", f["name"])
        except Exception as err:
            # Fallback to trashing if permanent delete is restricted on a shared folder
            drive.files().update(fileId=f["id"], body={"trashed": True}, supportsAllDrives=True).execute()
            log.info("Trashed old PNG from Drive (%s): %s", err, f["name"])

    # 2. Upload new FTD & MTD PNGs
    for path in png_paths:
        filename = os.path.basename(path)
        file_meta = {"name": filename, "parents": [folder_id]}
        media = MediaFileUpload(path, mimetype="image/png", resumable=False)
        created = drive.files().create(
            body=file_meta,
            media_body=media,
            fields="id, name, webViewLink",
            supportsAllDrives=True,
        ).execute()
        log.info("Uploaded new PNG to Drive: %s", created.get("name"))


def main():
    now_ist = datetime.now(IST)
    yesterday = (now_ist - timedelta(days=1)).date()
    month_start = yesterday.replace(day=1)

    creds = get_google_creds()
    coco_branches = load_coco_branches(creds)

    ftd_str = yesterday.strftime("%Y-%m-%d")
    mtd_dates = []
    cur = month_start
    while cur <= yesterday:
        mtd_dates.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)

    log.info("Fetching MTD invoices (%s to %s) across %s COCO stores...", mtd_dates[0], mtd_dates[-1], len(coco_branches))
    mtd_invoices = fetch_all_invoices_for_dates(coco_branches, mtd_dates)
    ftd_invoices = [inv for inv in mtd_invoices if str(inv.get("businessDate") or inv.get("invoiceDate") or "").startswith(ftd_str)]
    if not ftd_invoices:
        ftd_invoices = fetch_all_invoices_for_dates(coco_branches, [ftd_str])

    ftd_data = build_summary(
        ftd_invoices,
        coco_branches,
        "FTD",
        f"Yesterday ({yesterday.strftime('%d %b %Y')})",
    )
    mtd_data = build_summary(
        mtd_invoices,
        coco_branches,
        "MTD",
        f"{month_start.strftime('%d %b')} – {yesterday.strftime('%d %b %Y')}",
    )

    gen_str = now_ist.strftime("%d %b %Y, %I:%M %p IST")
    os.makedirs("out", exist_ok=True)
    ftd_path = "out/ftd_sales_card.png"
    mtd_path = "out/mtd_sales_card.png"

    render_png(render_card_html(ftd_data, gen_str), ftd_path)
    render_png(render_card_html(mtd_data, gen_str), mtd_path)

    if CARDS_FOLDER_ID:
        sync_pngs_to_drive(creds, CARDS_FOLDER_ID, [ftd_path, mtd_path])


if __name__ == "__main__":
    main()
