import os
import io
import re
import json
import time
import email
import calendar
import zipfile
import imaplib
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path

import requests
import pandas as pd
import gspread
from google.oauth2.service_account import Credentials
from bs4 import BeautifulSoup
from playwright.sync_api import sync_playwright

# --- CONFIGURATION ---
IST = ZoneInfo("Asia/Kolkata")
IS_GITHUB = os.getenv("GITHUB_ACTIONS", "").lower() == "true"
FORCE_BACKFILL = os.getenv("FORCE_BACKFILL", "").lower() == "true"

ZOMATO_EMAIL = "mis2@frozenbottle.in"
APP_PASSWORD_FILE = Path(r"D:\Python Projects\Gmail verification code.txt")
LOCAL_SA_FILE = Path(r"D:\Python Projects\credentials.json")

BASE_DIR = Path(__file__).resolve().parent
PROFILE_DIR = str(BASE_DIR / "zomato_chrome_profile")
TMP_DOWNLOAD_DIR = BASE_DIR / "_tmp_zomato_retention"
OUTPUT_DATA_DIR = BASE_DIR / "data" / "Zomato customer Retention"

ORDER_HISTORY_URL = "https://www.zomato.com/partners/o2-business/order-history"
START_YEAR = 2026
START_MONTH = 1  # Jan 2026
MAX_DAYS_PER_DOWNLOAD = 10  # Zomato Order History limit per export

# COCO RID Mapping Google Sheet (Live RID List -> RID_Mapping)
RID_SHEET_ID = "179JtVxWo1jEBwy0DXtV6uf22WQV-z6DiZ6qvTqxeh64"
RID_SHEET_GID = 483594257
RID_CSV_URL = f"https://docs.google.com/spreadsheets/d/{RID_SHEET_ID}/gviz/tq?tqx=out:csv&gid={RID_SHEET_GID}"

FINAL_COLUMNS = [
    "Order ID",
    "Date",
    "Restaurant ID",
    "Customer ID",
    "Brand Name",
    "City",
    "Item Name",
    "Rating",
]

MONTH_FULL_NAMES = [
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
]
MONTH_ABBR_NAMES = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
]
ANY_MONTH_RE = re.compile(
    r"\b(?:" + "|".join(MONTH_FULL_NAMES + MONTH_ABBR_NAMES) + r")\b",
    re.IGNORECASE,
)


def load_gmail_app_password() -> str:
    """Reads GMAIL_APP_PASSWORD from GitHub Secret or local file."""
    env_pw = os.getenv("GMAIL_APP_PASSWORD", "").strip()
    if env_pw:
        return re.sub(r"\s+", "", env_pw)

    if not APP_PASSWORD_FILE.exists():
        raise FileNotFoundError(f"Set GMAIL_APP_PASSWORD secret or create {APP_PASSWORD_FILE}")

    raw = APP_PASSWORD_FILE.read_text(encoding="utf-8-sig").strip()
    match = re.search(r"\b([a-zA-Z]{4}\s*[a-zA-Z]{4}\s*[a-zA-Z]{4}\s*[a-zA-Z]{4})\b", raw)
    if match:
        return re.sub(r"\s+", "", match.group(1))
    return re.sub(r"\s+", "", raw)


def normalize_rid(val) -> str:
    """Normalizes numeric Zomato RIDs (e.g., 18525810.0 -> '18525810')."""
    if pd.isna(val):
        return ""
    s = str(val).strip()
    if s.endswith(".0"):
        s = s[:-2]
    digits = re.sub(r"\D", "", s)
    return digits if digits else s


def get_service_account_info() -> dict | None:
    """Loads Google Service Account JSON from GitHub Secrets or local file."""
    for env_key in (
        "GOOGLE_CREDENTIALS",
        "GOOGLE_SERVICE_ACCOUNT_JSON",
        "GCP_SA_KEY",
        "SERVICE_ACCOUNT_JSON",
    ):
        raw = os.getenv(env_key, "").strip()
        if raw:
            return json.loads(raw)

    if LOCAL_SA_FILE.exists():
        return json.loads(LOCAL_SA_FILE.read_text(encoding="utf-8"))

    return None


def fetch_coco_rid_mapping() -> dict[str, dict[str, str]]:
    """Fetches RID_Mapping via Service Account (or public CSV fallback) for Store Type == COCO."""
    print("Fetching COCO RID Mapping from Google Sheets...")
    map_df = None
    sa_info = get_service_account_info()

    if sa_info:
        scopes = [
            "https://www.googleapis.com/auth/spreadsheets.readonly",
            "https://www.googleapis.com/auth/drive.readonly",
        ]
        creds = Credentials.from_service_account_info(sa_info, scopes=scopes)
        gc = gspread.authorize(creds)
        sh = gc.open_by_key(RID_SHEET_ID)
        ws = next((w for w in sh.worksheets() if w.id == RID_SHEET_GID), sh.worksheet("RID_Mapping"))
        records = ws.get_all_values()
        if not records or len(records) < 2:
            raise ValueError("RID_Mapping worksheet returned no rows.")
        map_df = pd.DataFrame(records[1:], columns=[str(c).strip() for c in records[0]])
        print(f"Authenticated via Service Account ({sa_info.get('client_email', 'SA')}) -> '{ws.title}'")
    else:
        resp = requests.get(RID_CSV_URL, timeout=30)
        resp.raise_for_status()
        map_df = pd.read_csv(io.StringIO(resp.text))
        map_df.columns = [str(c).strip() for c in map_df.columns]

    required = {"Z_RID", "Brand Name", "Store Type"}
    if not required.issubset(set(map_df.columns)):
        raise ValueError(f"Missing expected columns in RID_Mapping. Found: {list(map_df.columns)}")

    coco_df = map_df[map_df["Store Type"].astype(str).str.strip().str.upper() == "COCO"].copy()
    coco_df["clean_z_rid"] = coco_df["Z_RID"].apply(normalize_rid)
    coco_df = coco_df[coco_df["clean_z_rid"] != ""]

    has_city_col = "City" in coco_df.columns
    rid_lookup: dict[str, dict[str, str]] = {}

    for _, row in coco_df.iterrows():
        z_rid = row["clean_z_rid"]
        brand = str(row["Brand Name"]).strip() if pd.notna(row["Brand Name"]) else ""
        city = str(row["City"]).strip() if (has_city_col and pd.notna(row["City"])) else ""
        if z_rid and brand:
            rid_lookup[z_rid] = {"brand": brand, "city": city}

    print(
        f"Loaded {len(rid_lookup)} active COCO Zomato RIDs across "
        f"{len({v['brand'] for v in rid_lookup.values()})} brands."
    )
    return rid_lookup


# --- GMAIL IMAP OTP HELPERS ---
def connect_imap() -> imaplib.IMAP4_SSL:
    mail = imaplib.IMAP4_SSL("imap.gmail.com")
    mail.login(ZOMATO_EMAIL, load_gmail_app_password())
    return mail


def get_zomato_email_uids(mail: imaplib.IMAP4_SSL) -> list[bytes]:
    mail.select("INBOX")
    status, data = mail.uid("search", None, '(FROM "zomato")')
    if status != "OK" or not data or not data[0]:
        return []
    return data[0].split()


def extract_otp_from_message(msg: email.message.Message) -> str | None:
    html_body, plain_body = "", ""
    if msg.is_multipart():
        for part in msg.walk():
            ctype = part.get_content_type()
            if ctype == "text/html":
                html_body = part.get_payload(decode=True).decode(errors="ignore")
            elif ctype == "text/plain":
                plain_body = part.get_payload(decode=True).decode(errors="ignore")
    else:
        payload = msg.get_payload(decode=True).decode(errors="ignore")
        if msg.get_content_type() == "text/html":
            html_body = payload
        else:
            plain_body = payload

    combined = plain_body + (" " + BeautifulSoup(html_body, "html.parser").get_text(" ") if html_body else "")
    normalized = re.sub(r"\s+", " ", combined).strip()

    for pattern in (
        r"following OTP\s*[:\-]?\s*([A-Z0-9]{6})\b",
        r"Code Requested\s+([A-Z0-9](?:\s+[A-Z0-9]){5})\b",
        r"\bOTP\b[^A-Z0-9]{0,20}([A-Z0-9]{6})\b",
    ):
        m = re.search(pattern, normalized)
        if m:
            return re.sub(r"\s+", "", m.group(1))
    return None


def wait_for_new_zomato_otp(existing_uids: set[bytes], timeout_sec: int = 90) -> str | None:
    mail = connect_imap()
    deadline = time.time() + timeout_sec
    try:
        while time.time() < deadline:
            for uid in reversed([u for u in get_zomato_email_uids(mail) if u not in existing_uids]):
                _, msg_data = mail.uid("fetch", uid, "(RFC822)")
                if msg_data and msg_data[0]:
                    otp = extract_otp_from_message(email.message_from_bytes(msg_data[0][1]))
                    if otp:
                        return otp
            time.sleep(4)
    finally:
        try:
            mail.logout()
        except Exception:
            pass
    return None


# --- PLAYWRIGHT BROWSER & LOGIN HELPERS ---
def launch_browser(p):
    use_headless = IS_GITHUB and not os.getenv("DISPLAY")
    common_args = {
        "user_data_dir": PROFILE_DIR,
        "headless": use_headless,
        "accept_downloads": True,
        "viewport": {"width": 1440, "height": 900},
        "locale": "en-IN",
        "timezone_id": "Asia/Kolkata",
        "user_agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        ),
        "args": [
            "--no-sandbox",
            "--disable-dev-shm-usage",
            "--disable-blink-features=AutomationControlled",
        ],
    }
    if IS_GITHUB:
        return p.chromium.launch_persistent_context(**common_args)

    for channel in ("chrome", "msedge", None):
        try:
            if channel:
                return p.chromium.launch_persistent_context(channel=channel, **common_args)
            return p.chromium.launch_persistent_context(**common_args)
        except Exception:
            continue
    raise RuntimeError("Could not launch browser.")


def find_visible(page, text: str, exact: bool = False):
    for frame in page.frames:
        try:
            loc = frame.get_by_text(text, exact=exact).locator("visible=true")
            if loc.count() > 0:
                return frame, loc.first
        except Exception:
            continue
    return None, None


def robust_click(locator, label: str = ""):
    try:
        locator.scroll_into_view_if_needed(timeout=3000)
    except Exception:
        pass
    try:
        locator.click(timeout=4000)
    except Exception:
        try:
            locator.click(force=True, timeout=4000)
        except Exception:
            locator.dispatch_event("click")
    if label:
        print(f"Clicked '{label}'")


def enter_otp_into_modal(auth_frame, page, otp: str):
    try:
        otp_boxes = auth_frame.locator("input:visible")
        if otp_boxes.count() >= 6:
            otp_boxes.nth(0).click()
        page.keyboard.type(otp, delay=120)
        time.sleep(2.5)

        _, still_on_otp = find_visible(page, "OTP Verification", exact=False)
        if still_on_otp is not None:
            if otp_boxes.count() >= 6:
                for idx, char in enumerate(otp):
                    current_val = (otp_boxes.nth(idx).input_value() or "").strip()
                    if current_val != char:
                        otp_boxes.nth(idx).fill(char)
            verify_btn = auth_frame.locator('button:has-text("Verify"):visible, button:has-text("Submit"):visible')
            if verify_btn.count() > 0:
                robust_click(verify_btn.first, "Verify OTP")
    except Exception as e:
        if "detached" in str(e).lower():
            print("OTP accepted — login frame redirected.")
            return
        raise


def ensure_logged_in(page, target_text: str, timeout_sec: int = 240):
    deadline = time.time() + timeout_sec
    otp_requested = False
    otp_submitted = False
    login_clicked = False
    pre_otp_uids: set[bytes] = set()

    while time.time() < deadline:
        frame, target_loc = find_visible(page, target_text, exact=False)
        if target_loc is not None:
            return frame, target_loc

        _, role_prompt = find_visible(page, "I only take business decisions", exact=False)
        if role_prompt is not None:
            _, cont_btn = find_visible(page, "Continue", exact=True)
            if cont_btn is not None:
                robust_click(cont_btn, "Continue (I only take business decisions)")
                time.sleep(3)
                continue

        otp_frame, otp_header = find_visible(page, "OTP Verification", exact=False)
        if otp_header is not None and not otp_submitted:
            print("OTP Verification screen detected. Polling Gmail for new OTP...")
            otp = wait_for_new_zomato_otp(pre_otp_uids, timeout_sec=90)
            if not otp:
                raise TimeoutError("Timed out waiting for Zomato OTP email in Gmail.")
            print(f"Fetched OTP: {otp}")
            enter_otp_into_modal(otp_frame, page, otp)
            otp_submitted = True
            time.sleep(3)
            continue

        _, email_switch = find_visible(page, "Continue with Email", exact=False)
        if email_switch is not None:
            robust_click(email_switch, "Continue with Email")
            time.sleep(1.5)
            continue

        auth_frame, send_otp = find_visible(page, "Send One Time Password", exact=False)
        _, phone_prompt = find_visible(page, "Enter mobile number", exact=False)
        if send_otp is not None and phone_prompt is None and not otp_requested:
            email_input = auth_frame.locator('input[type="email"]:visible, input[type="text"]:visible').first
            if email_input.count() > 0:
                mail = connect_imap()
                pre_otp_uids = set(get_zomato_email_uids(mail))
                mail.logout()

                email_input.click()
                email_input.fill("")
                email_input.type(ZOMATO_EMAIL, delay=35)
                time.sleep(0.5)
                robust_click(send_otp, "Send One Time Password")
                otp_requested = True
                time.sleep(3)
                continue

        if "login" in page.url and not login_clicked:
            login_btns = page.locator(
                'button:has-text("Login"):visible, a:has-text("Login"):visible, [role="button"]:has-text("Login"):visible'
            )
            if login_btns.count() > 0:
                robust_click(login_btns.first, "Login (landing page)")
                login_clicked = True
                time.sleep(2)
                continue

        time.sleep(1.5)

    raise TimeoutError(f"Timed out waiting for '{target_text}' to load.")


# --- 10-DAY CHUNKED ORDER HISTORY DOWNLOAD ---
def build_month_chunks(yesterday: datetime) -> list[dict]:
    """Splits Jan 2026..yesterday into monthly groups of <= 10-day inclusive chunks."""
    plan = []
    y, m = START_YEAR, START_MONTH
    while (y, m) <= (yesterday.year, yesterday.month):
        month_start = datetime(y, m, 1, tzinfo=IST)
        last_day = calendar.monthrange(y, m)[1]
        end_day = yesterday.day if (y == yesterday.year and m == yesterday.month) else last_day
        month_end = datetime(y, m, end_day, tzinfo=IST)

        chunks = []
        cur = month_start
        while cur <= month_end:
            c_end = min(cur + timedelta(days=MAX_DAYS_PER_DOWNLOAD - 1), month_end)
            chunks.append(
                {
                    "chunk_id": f"{cur.strftime('%Y-%m-%d')}_{c_end.strftime('%Y-%m-%d')}",
                    "start_dt": cur,
                    "end_dt": c_end,
                }
            )
            cur = c_end + timedelta(days=1)

        plan.append(
            {
                "month_key": f"{y:04d}_{m:02d}",
                "month_start": month_start,
                "month_end": month_end,
                "chunks": chunks,
            }
        )

        if m == 12:
            y += 1
            m = 1
        else:
            m += 1

    return plan


def open_order_history_calendar(target_frame, page, f_box: dict) -> bool:
    """Opens the Order History date picker next to 'Filter' and confirms day '15' is visible."""
    def is_calendar_open() -> bool:
        for scope in (target_frame, page):
            cells = scope.get_by_text(re.compile(r"^\s*15\s*$")).locator("visible=true")
            for i in range(cells.count()):
                b = cells.nth(i).bounding_box()
                if b and b["y"] > f_box["y"] + 25 and 0 < b["width"] < 65 and 0 < b["height"] < 65:
                    return True
        return False

    if is_calendar_open():
        return True

    date_btn = target_frame.get_by_text(
        re.compile(r"\bto\s+\d+(?:st|nd|rd|th)?\s+[A-Za-z]+", re.IGNORECASE)
    ).locator("visible=true")
    if date_btn.count() > 0:
        robust_click(date_btn.first)
        time.sleep(1.2)
        if is_calendar_open():
            return True

    # Fallback: click the button box positioned immediately left of 'Filter'
    page.mouse.click(f_box["x"] - 95, f_box["y"] + f_box["height"] / 2)
    time.sleep(1.2)
    return is_calendar_open()


def get_visible_calendar_month_headers(target_frame, page, f_box: dict) -> list[dict]:
    """Returns visible month header boxes inside the open calendar popover (below Filter bar)."""
    headers = []
    for scope in (target_frame, page):
        locs = scope.get_by_text(ANY_MONTH_RE).locator("visible=true")
        for i in range(locs.count()):
            el = locs.nth(i)
            txt = (el.inner_text() or "").strip()
            # Exclude the toolbar button itself ('24th to 25th Dec')
            if "to " in txt.lower():
                continue
            b = el.bounding_box()
            if b and b["y"] > f_box["y"] + 20 and b["width"] < 260:
                headers.append(
                    {
                        "text": txt,
                        "cx": b["x"] + b["width"] / 2,
                        "cy": b["y"] + b["height"] / 2,
                        "x": b["x"],
                        "y": b["y"],
                    }
                )
        if headers:
            break

    headers.sort(key=lambda h: h["cx"])
    return headers


def navigate_calendar_to_month(
    target_frame, page, f_box: dict, target_dt: datetime, logged_headers: set[str]
) -> float | None:
    """Steps backward in Zomato's calendar until target_dt's month appears. Returns its center X."""
    month_full = target_dt.strftime("%B")
    month_abbr = target_dt.strftime("%b")
    target_re = re.compile(rf"\b(?:{month_full}|{month_abbr})\b", re.IGNORECASE)

    last_signature = ""
    unchanged_clicks = 0

    for step in range(16):
        headers = get_visible_calendar_month_headers(target_frame, page, f_box)
        sig = " | ".join(h["text"] for h in headers)
        if sig and sig not in logged_headers:
            print(f"Calendar visible month header(s): {sig}")
            logged_headers.add(sig)

        for h in headers:
            if target_re.search(h["text"]):
                return h["cx"]

        if not headers:
            return None

        if sig == last_signature:
            unchanged_clicks += 1
            if unchanged_clicks >= 2:
                # Reached the earliest month Zomato allows on the calendar
                return None
        else:
            last_signature = sig
            unchanged_clicks = 0

        # Click the '<' previous-month chevron on the same horizontal row to the left of the leftmost header
        leftmost = headers[0]
        clicked_prev = False

        for scope in (target_frame, page):
            # Look for any small clickable icon/button/svg on the header row to the left of leftmost header
            candidates = scope.locator("button:visible, [role='button']:visible, svg:visible, i:visible, span:visible, div:visible")
            best_icon = None
            best_dist = 9999.0
            for i in range(candidates.count()):
                b = candidates.nth(i).bounding_box()
                if (
                    b
                    and 6 <= b["width"] <= 44
                    and 6 <= b["height"] <= 44
                    and abs((b["y"] + b["height"] / 2) - leftmost["cy"]) < 18
                    and (leftmost["x"] - 90) <= (b["x"] + b["width"] / 2) < leftmost["x"]
                ):
                    dist = leftmost["x"] - (b["x"] + b["width"] / 2)
                    if dist < best_dist:
                        best_dist = dist
                        best_icon = candidates.nth(i)
            if best_icon is not None:
                try:
                    best_icon.click(force=True, timeout=2000)
                    clicked_prev = True
                    break
                except Exception:
                    pass

        if not clicked_prev:
            # Coordinate fallback 28px to the left of the leftmost month header
            page.mouse.click(max(10, leftmost["x"] - 28), leftmost["cy"])

        time.sleep(0.8)

    return None


def select_chunk_range_on_order_history(
    target_frame, page, start_dt: datetime, end_dt: datetime, logged_headers: set[str]
) -> bool:
    """Selects a <= 10-day range inside a single month on the Order History calendar."""
    filter_btn = target_frame.get_by_text("Filter", exact=True).locator("visible=true").first
    f_box = filter_btn.bounding_box()
    if not f_box:
        raise RuntimeError("Could not find 'Filter' button on Order History page.")

    if not open_order_history_calendar(target_frame, page, f_box):
        print(f"Could not open calendar popover for {start_dt.strftime('%b %Y')} — skipping.")
        return False

    month_x = navigate_calendar_to_month(target_frame, page, f_box, start_dt, logged_headers)
    if month_x is None:
        print(f"Month {start_dt.strftime('%b %Y')} not selectable in Zomato calendar — skipping.")
        page.keyboard.press("Escape")
        time.sleep(0.4)
        return False

    def click_day_in_target_month(day_num: int, is_start: bool) -> bool:
        day_locs = target_frame.get_by_text(re.compile(rf"^\s*{day_num}\s*$")).locator("visible=true")
        if day_locs.count() == 0:
            day_locs = page.get_by_text(re.compile(rf"^\s*{day_num}\s*$")).locator("visible=true")

        cells = []
        for i in range(day_locs.count()):
            cell = day_locs.nth(i)
            b = cell.bounding_box()
            if (
                b
                and b["y"] > f_box["y"] + 45
                and 0 < b["width"] < 65
                and 0 < b["height"] < 65
                and abs((b["x"] + b["width"] / 2) - month_x) < 175
            ):
                cells.append((b["y"], b["x"], cell))

        if not cells:
            return False

        cells.sort(key=lambda item: (item[0], item[1]))
        chosen = cells[0][2] if (is_start and day_num <= 7) else cells[-1][2]
        chosen.click()
        return True

    if not click_day_in_target_month(start_dt.day, is_start=True):
        page.keyboard.press("Escape")
        return False
    time.sleep(0.5)

    if not click_day_in_target_month(end_dt.day, is_start=False):
        page.keyboard.press("Escape")
        return False
    time.sleep(0.7)

    apply_btn = target_frame.get_by_text("Apply", exact=True).locator("visible=true")
    if apply_btn.count() == 0:
        apply_btn = page.get_by_text("Apply", exact=True).locator("visible=true")
    if apply_btn.count() > 0:
        apply_btn.first.click()

    time.sleep(1.8)
    return True


def click_order_history_menu_item(target_frame, page, btn_box: dict) -> bool:
    exact_re = re.compile(r"^\s*Order history\s*$", re.IGNORECASE)
    for scope in (target_frame, page):
        matches = scope.get_by_text(exact_re).locator("visible=true")
        for i in range(matches.count()):
            item = matches.nth(i)
            m_box = item.bounding_box()
            if (
                m_box
                and m_box["y"] > btn_box["y"] + 15
                and m_box["y"] < btn_box["y"] + 220
                and abs(m_box["x"] - btn_box["x"]) < 150
            ):
                robust_click(item, "Order history")
                return True
    return False


def download_chunk_archive(
    context, page, target_frame, dl_data_btn, chunk_id: str, start_dt: datetime, end_dt: datetime, logged_headers: set[str]
) -> tuple[Path | None, bool]:
    """
    Downloads raw Order History ZIP/CSV for a <= 10-day chunk.
    Returns (archive_path, month_is_selectable).
    """
    if not select_chunk_range_on_order_history(target_frame, page, start_dt, end_dt, logged_headers):
        return None, False

    btn_box = dl_data_btn.bounding_box()
    if not btn_box:
        return None, True

    captured_downloads = []

    def on_download(dl):
        captured_downloads.append(dl)

    context.on("download", on_download)
    try:
        robust_click(dl_data_btn, "Download data")
        time.sleep(1.2)

        if not click_order_history_menu_item(target_frame, page, btn_box):
            return None, True

        dl_now_re = re.compile(r"^\s*Download\s+now\s*$", re.IGNORECASE)
        clicked_dl_now = False
        modal_deadline = time.time() + 12

        while time.time() < modal_deadline and not captured_downloads:
            for scope in (target_frame, page):
                dl_now = scope.get_by_text(dl_now_re).locator("visible=true")
                if dl_now.count() > 0:
                    robust_click(dl_now.first, "Download now")
                    clicked_dl_now = True
                    break
            if clicked_dl_now:
                break
            page.wait_for_timeout(500)

        if not clicked_dl_now and not captured_downloads:
            print(f"No download available for {chunk_id} (0 orders / outside retention window).")
            return None, True

        dl_deadline = time.time() + 120
        while time.time() < dl_deadline and not captured_downloads:
            page.wait_for_timeout(500)

        if not captured_downloads:
            print(f"Timed out downloading {chunk_id} — skipping.")
            return None, True

        download = captured_downloads[0]
        save_path = TMP_DOWNLOAD_DIR / f"{chunk_id}_{download.suggested_filename}"
        download.save_as(save_path)
        print(f"Downloaded chunk {chunk_id} -> {save_path.name}")
        return save_path, True
    finally:
        context.remove_listener("download", on_download)


# --- TRANSFORM, COCO FILTER & SPLIT ITEMS ---
def clean_text(val) -> str:
    if pd.isna(val):
        return ""
    return re.sub(r"[\x00-\x1F\x7F]", "", str(val)).strip()


def resolve_column(df: pd.DataFrame, candidates: list[str]) -> str:
    cols_lower = {c.lower().strip(): c for c in df.columns}
    for cand in candidates:
        if cand.lower() in cols_lower:
            return cols_lower[cand.lower()]
    raise KeyError(f"Could not find any of {candidates} in CSV columns: {list(df.columns)}")


def read_archive_to_df(archive_path: Path) -> pd.DataFrame:
    if archive_path.suffix.lower() == ".zip":
        extract_dir = archive_path.parent / f"{archive_path.stem}_extracted"
        extract_dir.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(archive_path, "r") as zf:
            zf.extractall(extract_dir)
        csv_files = sorted(extract_dir.rglob("*.csv"))
        if not csv_files:
            return pd.DataFrame()
        return pd.concat([pd.read_csv(f, low_memory=False) for f in csv_files], ignore_index=True)
    return pd.read_csv(archive_path, low_memory=False)


def process_archive_to_coco_records(
    archive_path: Path, rid_lookup: dict[str, dict[str, str]]
) -> list[list]:
    """Filters COCO stores, maps Brand Name & City, keeps all orders, and splits Item Name."""
    df = read_archive_to_df(archive_path)
    if df.empty:
        return []

    order_col = resolve_column(df, ["Order ID", "order_id"])
    date_col = resolve_column(df, ["Order Placed At", "Order Date", "Date"])
    res_col = resolve_column(df, ["Restaurant ID", "Res ID", "Outlet ID"])
    cust_col = resolve_column(df, ["Customer ID", "User ID", "Customer Hash"])
    items_col = resolve_column(df, ["Items in order", "Items", "Item Name"])

    city_col = next((c for c in ("City", "city", "Outlet City") if c in df.columns), None)
    rating_col = next((c for c in ("Rating", "rating", "Order Rating") if c in df.columns), None)

    df["_clean_rid"] = df[res_col].apply(normalize_rid)
    df = df[df["_clean_rid"].isin(rid_lookup)].copy()
    if df.empty:
        return []

    parsed_dates = pd.to_datetime(df[date_col], format="%I:%M %p, %B %d %Y", errors="coerce")
    if parsed_dates.isna().all() and df[date_col].notna().any():
        parsed_dates = pd.to_datetime(df[date_col], errors="coerce")
    df["_fmt_date"] = parsed_dates.dt.strftime("%d-%m-%Y").fillna("")

    compact_rows: list[list] = []

    for _, row in df.iterrows():
        z_rid = row["_clean_rid"]
        meta = rid_lookup[z_rid]

        order_id = clean_text(row[order_col])
        date_str = clean_text(row["_fmt_date"])
        cust_id = clean_text(row[cust_col])
        brand_name = meta["brand"]
        city = meta["city"] or (clean_text(row[city_col]) if city_col else "")

        rating_val = None
        if rating_col and pd.notna(row[rating_col]):
            try:
                r_num = float(row[rating_col])
                if r_num >= 1:
                    rating_val = round(r_num, 1)
            except (ValueError, TypeError):
                pass

        items_text = clean_text(row[items_col])
        if not items_text or items_text.lower() == "nan":
            continue

        items_list = re.split(r",\s*(?=\d+\s*x)", items_text)
        extracted_any = False
        for item in items_list:
            item = item.strip()
            match = re.match(r"(\d+)\s*x\s*(.+)", item)
            if match:
                item_name = clean_text(match.group(2))
                compact_rows.append(
                    [order_id, date_str, z_rid, cust_id, brand_name, city, item_name, rating_val]
                )
                extracted_any = True

        if not extracted_any and items_text:
            compact_rows.append(
                [order_id, date_str, z_rid, cust_id, brand_name, city, items_text, rating_val]
            )

    return compact_rows


def merge_dedup_rows(existing_rows: list[list], new_rows: list[list]) -> list[list]:
    """Replaces orders present in new_rows cleanly while preserving prior non-overlapping orders."""
    new_order_ids = {r[0] for r in new_rows if r[0]}
    merged = [r for r in existing_rows if r[0] not in new_order_ids]
    merged.extend(new_rows)
    return merged


def write_manifest():
    """Writes manifest.json listing all available monthly files for the Google Apps Script Web App."""
    month_files = sorted(OUTPUT_DATA_DIR.glob("20??_??.json"))
    months_meta = []
    total_rows = 0
    unique_orders = set()
    unique_customers = set()

    for mf in month_files:
        payload = json.loads(mf.read_text(encoding="utf-8"))
        rows = payload.get("rows", [])
        m_orders = {r[0] for r in rows if r[0]}
        m_custs = {r[3] for r in rows if r[3]}
        unique_orders.update(m_orders)
        unique_customers.update(m_custs)
        total_rows += len(rows)
        months_meta.append(
            {
                "month": mf.stem,
                "file": mf.name,
                "item_rows": len(rows),
                "unique_orders": len(m_orders),
                "unique_customers": len(m_custs),
            }
        )

    manifest = {
        "updated_at_ist": datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST"),
        "columns": FINAL_COLUMNS,
        "total_item_rows": total_rows,
        "total_coco_orders": len(unique_orders),
        "total_unique_customers": len(unique_customers),
        "months": months_meta,
    }
    manifest_path = OUTPUT_DATA_DIR / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"Updated manifest -> {manifest_path} ({len(months_meta)} months, {len(unique_orders):,} COCO orders)")


def main():
    TMP_DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_DATA_DIR.mkdir(parents=True, exist_ok=True)

    now_ist = datetime.now(IST)
    yesterday = now_ist - timedelta(days=1)
    current_month_key = f"{yesterday.year:04d}_{yesterday.month:02d}"

    prev_month_dt = yesterday.replace(day=1) - timedelta(days=1)
    prev_month_key = f"{prev_month_dt.year:04d}_{prev_month_dt.month:02d}"

    rid_lookup = fetch_coco_rid_mapping()
    month_plan = build_month_chunks(yesterday)

    work_queue = []
    for m_info in month_plan:
        m_key = m_info["month_key"]
        out_file = OUTPUT_DATA_DIR / f"{m_key}.json"
        existing_payload = json.loads(out_file.read_text(encoding="utf-8")) if out_file.exists() else {}
        completed_chunks = set(existing_payload.get("completed_chunks", []))

        is_active_month = m_key == current_month_key or (yesterday.day <= 3 and m_key == prev_month_key)

        if not FORCE_BACKFILL and out_file.exists() and not is_active_month:
            print(f"Skipping {m_key} (already archived at {out_file.name})")
            continue

        pending_chunks = []
        for ch in m_info["chunks"]:
            c_days = (ch["end_dt"] - ch["start_dt"]).days + 1
            is_full_10d = c_days == MAX_DAYS_PER_DOWNLOAD
            if FORCE_BACKFILL or not is_full_10d or ch["chunk_id"] not in completed_chunks:
                pending_chunks.append(ch)

        if pending_chunks:
            work_queue.append((m_info, existing_payload, pending_chunks))

    if not work_queue:
        write_manifest()
        return

    with sync_playwright() as p:
        context = launch_browser(p)
        page = context.pages[0] if context.pages else context.new_page()

        try:
            page.goto(ORDER_HISTORY_URL, wait_until="domcontentloaded")
            target_frame, dl_data_btn = ensure_logged_in(page, "Download data", timeout_sec=240)
            time.sleep(2)

            logged_headers: set[str] = set()

            for m_info, existing_payload, pending_chunks in work_queue:
                m_key = m_info["month_key"]
                out_file = OUTPUT_DATA_DIR / f"{m_key}.json"
                rows = existing_payload.get("rows", []) if not FORCE_BACKFILL else []
                completed_chunks = set(existing_payload.get("completed_chunks", [])) if not FORCE_BACKFILL else set()
                fetched_any_for_month = False

                print(f"\n=== Processing {m_key} ({len(pending_chunks)} chunk(s) <= 10 days) ===")
                for ch in pending_chunks:
                    c_id = ch["chunk_id"]
                    s_dt, e_dt = ch["start_dt"], ch["end_dt"]
                    print(f"Fetching chunk {c_id} ({(e_dt - s_dt).days + 1} days)...")

                    archive_path, month_selectable = download_chunk_archive(
                        context, page, target_frame, dl_data_btn, c_id, s_dt, e_dt, logged_headers
                    )
                    if not month_selectable:
                        # Skip remaining chunks of this month immediately if month isn't in Zomato calendar
                        break
                    if archive_path is None:
                        continue

                    chunk_rows = process_archive_to_coco_records(archive_path, rid_lookup)
                    rows = merge_dedup_rows(rows, chunk_rows)
                    fetched_any_for_month = True

                    if (e_dt - s_dt).days + 1 == MAX_DAYS_PER_DOWNLOAD:
                        completed_chunks.add(c_id)

                if rows or fetched_any_for_month:
                    payload = {
                        "month": m_key,
                        "start_date": m_info["month_start"].strftime("%d-%m-%Y"),
                        "end_date": m_info["month_end"].strftime("%d-%m-%Y"),
                        "completed_chunks": sorted(completed_chunks),
                        "columns": FINAL_COLUMNS,
                        "rows": rows,
                    }
                    out_file.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
                    print(f"Saved {len(rows):,} total COCO split-item rows -> {out_file}")
                else:
                    print(f"No available COCO data for {m_key} on portal — skipped.")

            write_manifest()
        except Exception:
            print(f"Failed at URL: {page.url}")
            debug_img = TMP_DOWNLOAD_DIR / "debug_retention.png"
            page.screenshot(path=str(debug_img), full_page=True)
            print(f"Saved error screenshot to {debug_img}")
            raise
        finally:
            context.close()


if __name__ == "__main__":
    main()
