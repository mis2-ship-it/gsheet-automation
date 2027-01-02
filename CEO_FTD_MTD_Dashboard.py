import os
import json
import time
import uuid
import base64
from datetime import datetime, timedelta, timezone

import jwt
import requests
from playwright.sync_api import sync_playwright

IST = timezone(timedelta(hours=5, minutes=30))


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


def fetch_sales_day(branch_code: str, day_str: str) -> list:
    rows = []
    last_key = None
    while True:
        params = {"branch": branch_code, "day": day_str}
        if last_key:
            params["lastKey"] = last_key
        resp = requests.get(
            "https://api.ristaapps.com/v1/sales/page",
            headers=rista_headers(),
            params=params,
            timeout=45,
        )
        resp.raise_for_status()
        payload = resp.json() or {}
        batch = payload.get("data") or []
        rows.extend(batch)
        last_key = payload.get("lastKey")
        if not last_key or not batch:
            break
    return rows


def build_summary_from_invoices(invoices: list, label: str, date_range_text: str) -> dict:
    net_rev = 0.0
    orders = 0
    instore_orders = 0
    online_orders = 0
    store_rev = {}
    store_orders = {}
    cat_rev = {}

    for inv in invoices:
        if str(inv.get("status", "")).lower() != "closed":
            continue
        orders += 1
        ch = str(inv.get("channel", "")).upper()
        if "INSTORE" in ch or "DINE" in ch or "POS" in ch:
            instore_orders += 1
        else:
            online_orders += 1

        net_amt = float(inv.get("netAmount") or 0.0)
        charges = float(inv.get("charges") or inv.get("totalCharges") or 0.0)
        rev = net_amt + charges
        net_rev += rev

        store = str(inv.get("branchName") or inv.get("branchCode") or "Store").strip()
        store_rev[store] = store_rev.get(store, 0.0) + rev
        store_orders[store] = store_orders.get(store, 0) + 1

        for it in inv.get("items") or []:
            cat = str(it.get("categoryName") or "Other").strip()
            item_rev = float(it.get("netAmount") or 0.0) + float(it.get("charges") or 0.0)
            cat_rev[cat] = cat_rev.get(cat, 0.0) + item_rev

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
        "mode": label,
        "date_range": date_range_text,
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


def render_card_html(data: dict) -> str:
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
      <span class="brand-badge">FROZEN BOTTLE &bull; {data["mode"]} SALES UPDATE</span>
      <div class="title">Sales Dashboard</div>
      <div class="subtitle">{data["date_range"]} &bull; Net Revenue Basis</div>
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

    <div class="footer">NET REVENUE IN LACS &bull; AUTO-GENERATED DAILY &bull; EXECUTIVE WHATSAPP CARD</div>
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


def main():
    now_ist = datetime.now(IST)
    yesterday = (now_ist - timedelta(days=1)).date()
    month_start = yesterday.replace(day=1)

    branch_codes_raw = os.environ.get("COCO_BRANCH_CODES", "")
    branch_codes = [c.strip() for c in branch_codes_raw.split(",") if c.strip()]

    ftd_invoices = []
    mtd_invoices = []

    if branch_codes and os.environ.get("API_KEY") and os.environ.get("SECRET_KEY"):
        ftd_str = yesterday.strftime("%Y-%m-%d")
        for code in branch_codes:
            ftd_invoices.extend(fetch_sales_day(code, ftd_str))

        cur = month_start
        while cur <= yesterday:
            d_str = cur.strftime("%Y-%m-%d")
            for code in branch_codes:
                mtd_invoices.extend(fetch_sales_day(code, d_str))
            cur += timedelta(days=1)

    ftd_data = build_summary_from_invoices(
        ftd_invoices,
        "FTD",
        f"Yesterday ({yesterday.strftime('%d %b %Y')})",
    )
    mtd_data = build_summary_from_invoices(
        mtd_invoices,
        "MTD",
        f"{month_start.strftime('%d %b')} – {yesterday.strftime('%d %b %Y')}",
    )

    os.makedirs("out", exist_ok=True)
    render_png(render_card_html(ftd_data), "out/ftd_sales_card.png")
    render_png(render_card_html(mtd_data), "out/mtd_sales_card.png")

    with open("out/cards_manifest.json", "w", encoding="utf-8") as f:
        json.dump(
            {
                "generated_at_ist": now_ist.strftime("%d %b %Y %I:%M %p IST"),
                "ftd": ftd_data,
                "mtd": mtd_data,
            },
            f,
            indent=2,
        )


if __name__ == "__main__":
    main()
