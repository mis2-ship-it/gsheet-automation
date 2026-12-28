import os
import re
import time
import json
import email
import base64
import imaplib
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path

from bs4 import BeautifulSoup
import gspread
from google.oauth2.service_account import Credentials
from playwright.sync_api import sync_playwright

# --- CONFIGURATION (Aligned with zomato_order_history_daily.py) ---
IST = ZoneInfo("Asia/Kolkata")
IS_GITHUB = os.getenv("GITHUB_ACTIONS", "").lower() == "true"

ZOMATO_EMAIL = "mis2@frozenbottle.in"
APP_PASSWORD_FILE = Path(r"D:\Python Projects\Gmail verification code.txt")

BASE_DIR = Path(__file__).resolve().parent
PROFILE_DIR = str(BASE_DIR / "zomato_chrome_profile")
TODAY_IST = datetime.now(IST)
DEBUG_DIR = BASE_DIR / "Zomato_Reports" / TODAY_IST.strftime("%Y-%m-%d")

TRACK_OFFERS_URL = "https://www.zomato.com/partners/o2-business/offers/trackOffers"

SOURCE_SHEET_ID = "1CTRZMzHaHfnS7gLp4wxHqVZbrFDB7XfuYXwWA-tz4Bk"
TARGET_SHEET_ID = "1j3aB1NHjBSfj9IKH5b8kFx9h2Uaa3EZVHx_akoADwu8"
TARGET_GID = 1330558076


# --- CREDENTIALS & GMAIL IMAP OTP ---
def load_gmail_app_password() -> str:
    """Reads GMAIL_APP_PASSWORD from GitHub Secret or local text file."""
    env_pw = os.getenv("GMAIL_APP_PASSWORD", "").strip()
    if env_pw:
        return re.sub(r"\s+", "", env_pw)

    if not APP_PASSWORD_FILE.exists():
        raise FileNotFoundError(
            f"Set GMAIL_APP_PASSWORD secret or create {APP_PASSWORD_FILE}"
        )

    raw = APP_PASSWORD_FILE.read_text(encoding="utf-8-sig").strip()
    match = re.search(r"\b([a-zA-Z]{4}\s*[a-zA-Z]{4}\s*[a-zA-Z]{4}\s*[a-zA-Z]{4})\b", raw)
    if match:
        return re.sub(r"\s+", "", match.group(1))
    return re.sub(r"\s+", "", raw)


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


def parse_credential_payload(raw_val: str) -> dict | None:
    """Parses raw JSON, Base64-encoded JSON, or a file path into a dict."""
    val = raw_val.strip()
    if not val:
        return None
    if os.path.isfile(val):
        val = Path(val).read_text(encoding="utf-8-sig").strip()
    try:
        return json.loads(val)
    except Exception:
        pass
    try:
        decoded = base64.b64decode(val).decode("utf-8")
        return json.loads(decoded)
    except Exception:
        return None


def get_gspread_client():
    scopes = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive.readonly",
    ]

    # 1. Check existing GitHub Secrets (GOOGLE_CREDENTIALS / GOOGLE_CREDS / GCP_SERVICE_ACCOUNT_JSON)
    for secret_name in ("GOOGLE_CREDENTIALS", "GOOGLE_CREDS", "GCP_SERVICE_ACCOUNT_JSON"):
        env_val = os.getenv(secret_name, "").strip()
        if not env_val:
            continue
        info = parse_credential_payload(env_val)
        if isinstance(info, dict) and info.get("type") == "service_account":
            print(f"Using Google Service Account from {secret_name}")
            return gspread.authorize(Credentials.from_service_account_info(info, scopes=scopes))

    # 2. Local fallback for Windows PC
    for folder in (BASE_DIR, BASE_DIR / "Google oauth json"):
        if not folder.is_dir():
            continue
        for path in sorted(folder.glob("*.json")):
            if path.name.lower().endswith("token.json"):
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except Exception:
                continue
            if isinstance(data, dict) and data.get("type") == "service_account":
                print(f"Using local Service Account: {path.name}")
                return gspread.authorize(Credentials.from_service_account_info(data, scopes=scopes))
            if isinstance(data, dict) and ("installed" in data or "web" in data):
                token_path = path.parent / "zomato_offer_token.json"
                print(f"Using local OAuth JSON: {path.name}")
                return gspread.oauth(
                    credentials_filename=str(path),
                    authorized_user_filename=str(token_path),
                    scopes=scopes,
                )

    raise FileNotFoundError(
        "Set GOOGLE_CREDENTIALS / GOOGLE_CREDS secret or provide local Google credentials JSON."
    )


# --- BROWSER & LOGIN (Aligned with zomato_order_history_daily.py) ---
def launch_browser(p):
    """Launches Chromium with persistent session storage (uses Xvfb display in GitHub Actions)."""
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


def ensure_logged_in(page, target_texts: list[str], timeout_sec: int = 240):
    deadline = time.time() + timeout_sec
    otp_requested = False
    otp_submitted = False
    login_clicked = False
    pre_otp_uids: set[bytes] = set()

    while time.time() < deadline:
        for txt in target_texts:
            frame, target_loc = find_visible(page, txt, exact=False)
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

    raise TimeoutError(f"Timed out waiting for {target_texts} to load.")


# --- LOAD MASTER + OUTLET MASTER MAPPING ---
def load_mapped_rids(gc) -> list[dict]:
    src_wb = gc.open_by_key(SOURCE_SHEET_ID)
    master_ws = next(ws for ws in src_wb.worksheets() if ws.title.strip().lower() == "master")
    outlet_ws = next(ws for ws in src_wb.worksheets() if ws.title.strip().lower() == "outlet master")

    outlet_map = {}
    for r in outlet_ws.get_all_records():
        cr = {str(k).strip().lower(): v for k, v in r.items()}
        key = str(cr.get("store name", "")).strip().lower()
        if key:
            outlet_map[key] = cr

    brand_specs = [
        ("Frozen Bottle", "z fb rid", "z fb link"),
        ("Madno", "z madno rid", "z madno link"),
        ("Boba Bar", "z bb rid", "z bb link"),
    ]

    mapped = []
    for r in master_ws.get_all_records():
        cm = {str(k).strip().lower(): v for k, v in r.items()}
        store = str(cm.get("store name", "")).strip()
        if not store:
            continue
        om = outlet_map.get(store.lower(), {})
        for brand, rid_col, link_col in brand_specs:
            rid = re.sub(r"\D", "", str(cm.get(rid_col, "")).strip())
            link = str(cm.get(link_col, "")).strip()
            if not rid:
                continue
            mapped.append({
                "srNo": cm.get("sr. no.", ""),
                "brand": brand,
                "storeName": store,
                "storeType": om.get("store type", "Unknown"),
                "outletModel": om.get("outlet model", ""),
                "region": cm.get("region") or om.get("region", ""),
                "shName": om.get("sh name", ""),
                "shEmail": om.get("sh email id", ""),
                "amName": om.get("am name") or "Unassigned",
                "amEmail": om.get("am email id", ""),
                "storeEmail": om.get("email id", ""),
                "openTime": om.get("opening time", ""),
                "closeTime": om.get("closing time", ""),
                "lat": cm.get("latitude", ""),
                "lng": cm.get("longitude", ""),
                "rid": rid,
                "zomatoUrl": link,
            })
    return mapped


# --- TRACK OFFERS NAVIGATION & FULL OFFER EXTRACTION ---
def scroll_all_frames_top(page):
    for frame in page.frames:
        try:
            frame.evaluate("window.scrollTo(0, 0)")
        except Exception:
            pass


def ensure_on_track_offers(page, timeout_sec: float = 8.0):
    if "offers" not in page.url.lower():
        _, offers_nav = find_visible(page, "Offers", exact=True)
        if offers_nav is not None:
            robust_click(offers_nav, "Offers (sidebar)")
            time.sleep(1.2)

    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        if "trackoffers" in page.url.lower():
            return
        _, track_tab = find_visible(page, "Track offers", exact=True)
        if track_tab is None:
            _, track_tab = find_visible(page, "Track offers", exact=False)
        if track_tab is not None:
            robust_click(track_tab)
            time.sleep(0.8)
            if "trackoffers" in page.url.lower():
                return
        time.sleep(0.3)


def find_right_dropdown_input(page):
    for frame in page.frames:
        try:
            inputs = frame.locator("input:visible")
            for i in range(inputs.count()):
                b = inputs.nth(i).bounding_box()
                if b and b["x"] > 700 and 35 <= b["y"] <= 380 and b["width"] >= 120:
                    return frame, inputs.nth(i)
        except Exception:
            continue
    return None, None


def open_outlet_dropdown(page):
    ensure_on_track_offers(page, timeout_sec=6.0)
    scroll_all_frames_top(page)
    time.sleep(0.2)

    frame, inp = find_right_dropdown_input(page)
    if inp is not None:
        return frame, inp

    deadline = time.time() + 10.0
    while time.time() < deadline:
        _, ravi_loc = find_visible(page, "Ravi", exact=False)
        if ravi_loc is not None:
            rb = ravi_loc.bounding_box()
            if rb and rb["x"] > 1000 and rb["y"] < 100:
                page.mouse.click(rb["x"] + rb["width"] / 2, rb["y"] + rb["height"] + 34)
                time.sleep(0.45)
                frame, inp = find_right_dropdown_input(page)
                if inp is not None:
                    return frame, inp

        for fr in page.frames:
            try:
                coords = fr.evaluate(
                    """() => {
                        const hits = [];
                        const els = document.querySelectorAll('div, button, span, p');
                        for (const el of els) {
                            const r = el.getBoundingClientRect();
                            if (r.width < 110 || r.width > 480 || r.height < 22 || r.height > 75) continue;
                            if (r.left < 720 || r.top < 35 || r.top > 220) continue;
                            const txt = (el.innerText || '').trim();
                            if (!txt || txt.includes('Ravi') || txt.includes('Verify')) continue;
                            const hasLabel = /frozen bottle|madno|boba bar|res id|select/i.test(txt);
                            const hasSvg = el.querySelector('svg') !== null;
                            if (hasLabel || hasSvg) {
                                hits.push({
                                    x: r.left + r.width / 2,
                                    y: r.top + r.height / 2,
                                    area: r.width * r.height,
                                    hasLabel: hasLabel
                                });
                            }
                        }
                        hits.sort((a, b) => (b.hasLabel - a.hasLabel) || (a.area - b.area));
                        return hits.slice(0, 3);
                    }"""
                )
                for h in coords:
                    page.mouse.click(h["x"], h["y"])
                    time.sleep(0.4)
                    frame, inp = find_right_dropdown_input(page)
                    if inp is not None:
                        return frame, inp
            except Exception:
                continue

        time.sleep(0.4)

    raise RuntimeError(f"Could not open top-right outlet search dropdown at URL: {page.url}")


def select_rid_from_dropdown(page, rid: str) -> bool:
    last4 = rid[-4:]
    _, search_input = open_outlet_dropdown(page)

    search_input.click()
    page.keyboard.press("Control+A")
    page.keyboard.press("Backspace")
    search_input.type(last4, delay=45)

    deadline = time.time() + 4.5
    target_re = re.compile(rf"Res\s*ID\s*:\s*{re.escape(rid)}\b", re.IGNORECASE)

    while time.time() < deadline:
        for fr in page.frames:
            try:
                matches = fr.get_by_text(target_re).locator("visible=true")
                for i in range(matches.count()):
                    m = matches.nth(i)
                    b = m.bounding_box()
                    if b and b["x"] > 700 and b["y"] > 80:
                        robust_click(m)
                        time.sleep(0.8)
                        _, still_open = find_right_dropdown_input(page)
                        if still_open is not None:
                            page.keyboard.press("Escape")
                            time.sleep(0.3)
                        return True
            except Exception:
                continue
        time.sleep(0.25)

    page.keyboard.press("Escape")
    return False


def detect_active_tab_state(page) -> tuple[object, int, dict | None]:
    for fr in page.frames:
        try:
            info = fr.evaluate(
                """() => {
                    const els = document.querySelectorAll('div, button, span, p');
                    for (const el of els) {
                        const r = el.getBoundingClientRect();
                        if (r.width === 0 || r.height === 0) continue;
                        const txt = (el.innerText || '').trim();
                        const m = txt.match(/^Active(?:\\s*\\(\\s*(\\d+)\\s*\\))?$/i);
                        if (!m) continue;

                        let p = el.parentElement;
                        let isFilterBar = false;
                        for (let depth = 0; depth < 4 && p; depth++, p = p.parentElement) {
                            const pt = p.innerText || '';
                            if (pt.includes('Scheduled') || pt.includes('Inactive')) {
                                isFilterBar = true;
                                break;
                            }
                        }
                        if (isFilterBar) {
                            return {
                                count: m[1] !== undefined ? parseInt(m[1], 10) : 0,
                                x: r.left + r.width / 2,
                                y: r.top + r.height / 2
                            };
                        }
                    }
                    return null;
                }"""
            )
            if info is not None:
                return fr, info["count"], {"x": info["x"], "y": info["y"]}
        except Exception:
            continue
    return None, -1, None


def wait_until_offers_visible(page, rid: str, max_reloads: int = 6):
    for attempt in range(max_reloads + 1):
        ensure_on_track_offers(page, timeout_sec=6.0)

        deadline = time.time() + 4.0
        while time.time() < deadline:
            for fr in page.frames:
                try:
                    fr.evaluate("window.scrollTo(0, 440)")
                except Exception:
                    pass
            fr, count, coords = detect_active_tab_state(page)
            if coords is not None:
                return fr, count, coords
            time.sleep(0.35)

        if attempt == max_reloads:
            break

        print(f"  [Refreshing Track offers for RID {rid} ({attempt + 1}/{max_reloads})...]")
        page.reload(wait_until="domcontentloaded")
        time.sleep(2.5)
        ensure_on_track_offers(page, timeout_sec=6.0)
        select_rid_from_dropdown(page, rid)

    return None, -1, None


def normalize_offer_label(title: str, mov_line: str = "", seg_line: str = "") -> str:
    clean_title = re.sub(r"\s+", " ", title).strip()
    extras = []
    if mov_line:
        mov_val = re.sub(r"^Minimum order value\s*:\s*", "", mov_line, flags=re.I).strip()
        if mov_val:
            extras.append(f"MOV {mov_val}")
    if seg_line:
        seg_val = re.sub(r"^Offer applicable for\s*:\s*", "", seg_line, flags=re.I).strip()
        sl = seg_val.lower()
        if "new" in sl:
            extras.append("New Users")
        elif "repeat" in sl:
            extras.append("Repeat Users")
        elif "gold" in sl:
            extras.append("Gold")
        elif "all users" in sl:
            extras.append("All Users")
        elif seg_val:
            extras.append(seg_val[:28])
    return f"{clean_title} ({' | '.join(extras)})" if extras else clean_title


def extract_offers_from_xhr(captured_jsons: list) -> list[dict]:
    found = {}

    def walk(node):
        if isinstance(node, dict):
            status = str(node.get("status") or node.get("campaign_status") or node.get("state") or "").strip().upper()
            if status in ("INACTIVE", "EXPIRED", "PAUSED", "ENDED", "SCHEDULED", "REJECTED"):
                return

            title = str(
                node.get("title") or node.get("offer_text") or node.get("discount_text")
                or node.get("campaign_title") or ""
            ).strip()
            code = str(
                node.get("promo_code") or node.get("promoCode") or node.get("voucher_code")
                or node.get("coupon_code") or node.get("code") or ""
            ).strip().upper()
            seg = str(node.get("user_segment") or node.get("applicable_for") or node.get("segment_text") or "").strip()
            mov = str(node.get("min_order_value") or node.get("mov") or "").strip()
            start_dt = str(node.get("start_date") or node.get("startDate") or "").strip()
            end_dt = str(node.get("end_date") or node.get("endDate") or "").strip()

            if title and (status == "ACTIVE" or "campaign_id" in node or "offer_id" in node or code):
                if re.search(r"(\d+%|flat|off|₹|bogo|buy\s*1|free)", f"{title} {code}", re.I):
                    head = f"{code}: {title}" if code and code not in title.upper() else title
                    mov_str = (
                        f"Minimum order value: ₹{mov}"
                        if mov and not str(mov).startswith("₹")
                        else (f"Minimum order value: {mov}" if mov else "")
                    )
                    seg_str = f"Offer applicable for: {seg}" if seg else ""
                    label = normalize_offer_label(head, mov_str, seg_str)
                    detail = " | ".join([
                        p for p in [
                            head,
                            f"Users: {seg}" if seg else "",
                            f"MOV: {mov}" if mov else "",
                            f"{start_dt} to {end_dt}".strip(" to") if (start_dt or end_dt) else "",
                        ]
                        if p
                    ])
                    found[(label, start_dt, end_dt)] = {"label": label, "detail": detail}

            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    for payload in captured_jsons:
        walk(payload)
    return list(found.values())


def get_all_active_offers_for_rid(page, rid: str, captured_jsons: list) -> tuple[int, list[dict], bool]:
    target_frame, active_count, coords = wait_until_offers_visible(page, rid, max_reloads=6)
    if coords is None:
        return 0, [], False

    if active_count == 0:
        return 0, [], True

    captured_jsons.clear()
    page.mouse.click(coords["x"], coords["y"])
    time.sleep(1.0)

    xhr_offers = extract_offers_from_xhr(captured_jsons)
    if len(xhr_offers) >= active_count:
        return active_count, xhr_offers, True

    scan_frames = [target_frame] if target_frame is not None else list(page.frames)
    cards_by_key = {}
    stagnant_scrolls = 0
    prev_count = 0

    max_scrolls = max(active_count * 2, 20)
    for step in range(max_scrolls):
        scroll_y = 480 + step * 420
        at_bottom = False

        for fr in scan_frames:
            try:
                more_btns = fr.get_by_text(re.compile(r"^\s*(?:View|Show|Load)\s+more\s*$", re.I)).locator("visible=true")
                if more_btns.count() > 0:
                    robust_click(more_btns.first)
                    time.sleep(0.6)

                raw_blocks = fr.evaluate(
                    """() => {
                        const results = [];
                        const seen = new Set();
                        const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_ELEMENT);
                        let node;
                        while ((node = walker.nextNode())) {
                            const txt = (node.innerText || '').trim();
                            if (!txt || txt.length > 1500) continue;
                            if (txt.includes('Start date')) {
                                const childHasSame = Array.from(node.children).some(ch => (ch.innerText || '').includes('Start date'));
                                if (!childHasSame && !seen.has(txt)) {
                                    seen.add(txt);
                                    results.push(txt);
                                }
                            }
                        }
                        return results;
                    }"""
                )

                for block in raw_blocks:
                    lines = [ln.strip() for ln in block.splitlines() if ln.strip()]
                    if not lines:
                        continue
                    if any(ln.lower() in ("inactive", "scheduled", "expired") for ln in lines[:5]):
                        continue

                    title = lines[0]
                    if title.lower().startswith(("performance updated", "offer campaigns", "active", "scheduled", "inactive")):
                        continue

                    date_line = next((l for l in lines if "Start date" in l), "")
                    seg_line = next((l for l in lines if "Offer applicable for:" in l), "")
                    mov_line = next((l for l in lines if "Minimum order value:" in l), "")
                    share_line = next((l for l in lines if "Offer sharing:" in l), "")

                    label = normalize_offer_label(title, mov_line, seg_line)
                    detail = " | ".join([
                        p for p in [
                            title,
                            seg_line.replace("Offer applicable for:", "Users:").strip() if seg_line else "",
                            mov_line.replace("Minimum order value:", "MOV:").strip() if mov_line else "",
                            date_line,
                            share_line.replace("Offer sharing:", "Funding:").strip() if share_line else "",
                        ]
                        if p
                    ])

                    cards_by_key[(title, date_line, seg_line, mov_line)] = {
                        "label": label,
                        "detail": detail,
                    }

                at_bottom = fr.evaluate("(window.innerHeight + window.scrollY) >= (document.body.scrollHeight - 40)")
                fr.evaluate(f"window.scrollTo(0, {scroll_y})")
            except Exception:
                continue

        if len(cards_by_key) >= active_count:
            break

        if at_bottom and len(cards_by_key) == prev_count:
            stagnant_scrolls += 1
            if stagnant_scrolls >= 3:
                break
        elif len(cards_by_key) == prev_count:
            stagnant_scrolls += 1
            if stagnant_scrolls >= 6:
                break
        else:
            stagnant_scrolls = 0
            prev_count = len(cards_by_key)

        time.sleep(0.2)

    dom_offers = list(cards_by_key.values())
    best_offers = xhr_offers if len(xhr_offers) > len(dom_offers) else dom_offers
    final_count = active_count if active_count > 0 else len(best_offers)
    return final_count, best_offers, True


# --- GOOGLE SHEETS WRITERS (OFFER-PER-COLUMN + BRAND NOT-LIVE TABS) ---
def get_or_create_worksheet(wb, title: str, rows: int, cols: int, preferred_gid: int | None = None):
    if preferred_gid is not None:
        by_id = next((ws for ws in wb.worksheets() if ws.id == preferred_gid), None)
        if by_id is not None:
            return by_id
    try:
        return wb.worksheet(title)
    except gspread.WorksheetNotFound:
        return wb.add_worksheet(title=title, rows=max(rows + 20, 100), cols=max(cols + 10, 26))


def safe_update_sheet(ws, rows_data: list[list]):
    for attempt in range(4):
        try:
            ws.clear()
            if ws.col_count < len(rows_data[0]):
                ws.resize(rows=max(len(rows_data) + 30, 100), cols=len(rows_data[0]) + 5)
            ws.update(range_name="A1", values=rows_data, value_input_option="USER_ENTERED")
            return
        except Exception as e:
            if attempt == 3:
                raise
            print(f"Retrying sheet update on '{ws.title}' after transient error: {e}")
            time.sleep(5 * (attempt + 1))


def style_status_matrix(wb, ws, num_rows: int, num_cols: int, fixed_cols_count: int):
    if num_rows < 1 or num_cols < 1:
        return
    sheet_id = ws.id
    requests = [
        {
            "updateSheetProperties": {
                "properties": {"sheetId": sheet_id, "gridProperties": {"frozenRowCount": 1}},
                "fields": "gridProperties.frozenRowCount",
            }
        },
        {
            "repeatCell": {
                "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1, "startColumnIndex": 0, "endColumnIndex": num_cols},
                "cell": {
                    "userEnteredFormat": {
                        "backgroundColor": {"red": 0.12, "green": 0.16, "blue": 0.23},
                        "textFormat": {"bold": True, "foregroundColor": {"red": 1, "green": 1, "blue": 1}},
                        "wrapStrategy": "WRAP",
                    }
                },
                "fields": "userEnteredFormat(backgroundColor,textFormat,wrapStrategy)",
            }
        },
    ]

    if num_rows > 1 and num_cols > fixed_cols_count:
        offer_range = {
            "sheetId": sheet_id,
            "startRowIndex": 1,
            "endRowIndex": num_rows,
            "startColumnIndex": fixed_cols_count,
            "endColumnIndex": num_cols,
        }
        requests.extend([
            {
                "addConditionalFormatRule": {
                    "rule": {
                        "ranges": [offer_range],
                        "booleanRule": {
                            "condition": {"type": "TEXT_EQ", "values": [{"userEnteredValue": "LIVE"}]},
                            "format": {
                                "backgroundColor": {"red": 0.86, "green": 0.99, "blue": 0.91},
                                "textFormat": {"bold": True, "foregroundColor": {"red": 0.09, "green": 0.4, "blue": 0.2}},
                            },
                        },
                    },
                    "index": 0,
                }
            },
            {
                "addConditionalFormatRule": {
                    "rule": {
                        "ranges": [offer_range],
                        "booleanRule": {
                            "condition": {"type": "TEXT_EQ", "values": [{"userEnteredValue": "NOT LIVE"}]},
                            "format": {
                                "backgroundColor": {"red": 0.99, "green": 0.89, "blue": 0.89},
                                "textFormat": {"bold": True, "foregroundColor": {"red": 0.6, "green": 0.11, "blue": 0.11}},
                            },
                        },
                    },
                    "index": 1,
                }
            },
        ])

    try:
        wb.batch_update({"requests": requests})
    except Exception as e:
        print(f"Formatting warning on '{ws.title}': {e}")


def write_all_tabs(gc, results: list[dict], checked_at: str):
    tgt_wb = gc.open_by_key(TARGET_SHEET_ID)

    offer_freq = {}
    for x in results:
        for lbl in x["offerLabels"]:
            offer_freq[lbl] = offer_freq.get(lbl, 0) + 1
    all_offer_cols = sorted(offer_freq.keys(), key=lambda k: (-offer_freq[k], k.lower()))

    # 1. Main Offer-Per-Column Matrix (written to gid=1330558076 and Offer_Live_Status)
    fixed_headers = [
        "Last Checked (IST)", "Brand", "Store Type", "Outlet Model", "Region",
        "SH Name", "AM Name", "Store Name", "Zomato RID", "Zomato Order URL",
        "Offer Status", "Total Active Offers", "Active Offers Summary",
    ]
    main_headers = fixed_headers + all_offer_cols
    main_rows = [main_headers]

    for x in results:
        active_set = set(x["offerLabels"])
        summary_str = ", ".join(x["offerLabels"]) if x["offerLabels"] else x["note"]
        offer_cells = [("LIVE" if col in active_set else "NOT LIVE") for col in all_offer_cols]
        main_rows.append([
            checked_at, x["brand"], x["storeType"], x["outletModel"], x["region"],
            x["shName"], x["amName"], x["storeName"], x["rid"], x["zomatoUrl"],
            x["status"], x["total"], summary_str,
        ] + offer_cells)

    primary_ws = get_or_create_worksheet(
        tgt_wb, "Offer_Live_Status", len(main_rows), len(main_headers), preferred_gid=TARGET_GID
    )
    safe_update_sheet(primary_ws, main_rows)
    style_status_matrix(tgt_wb, primary_ws, len(main_rows), len(main_headers), len(fixed_headers))

    if primary_ws.title != "Offer_Live_Status":
        compat_ws = get_or_create_worksheet(tgt_wb, "Offer_Live_Status", len(main_rows), len(main_headers))
        safe_update_sheet(compat_ws, main_rows)

    # 2. Separate Brand-Wise Tabs highlighting RIDs NOT LIVE on specific brand offers
    brand_tabs = [
        ("Frozen Bottle", "FB_Not_Live"),
        ("Madno", "Madno_Not_Live"),
        ("Boba Bar", "BB_Not_Live"),
    ]

    for brand_name, tab_title in brand_tabs:
        b_rows_data = [x for x in results if x["brand"] == brand_name]
        if not b_rows_data:
            continue

        b_freq = {}
        for x in b_rows_data:
            for lbl in x["offerLabels"]:
                b_freq[lbl] = b_freq.get(lbl, 0) + 1

        brand_offer_cols = sorted(b_freq.keys(), key=lambda k: (-b_freq[k], k.lower()))
        standard_brand_offers = [c for c in brand_offer_cols if b_freq[c] >= 2] or brand_offer_cols

        b_fixed_headers = [
            "Last Checked (IST)", "Brand", "Store Type", "Region", "SH Name", "AM Name",
            "Store Name", "Zomato RID", "Portal Status", "Total Active Offers",
            "Not Live Count (Brand Std)", "Not Live on Brand Standard Offers (Highlight to Zomato)",
            "Not Live on Any Brand Offer",
        ]
        b_headers = b_fixed_headers + brand_offer_cols
        b_sheet_rows = [b_headers]

        for x in b_rows_data:
            active_set = set(x["offerLabels"])
            missing_std = [c for c in standard_brand_offers if c not in active_set]
            missing_all = [c for c in brand_offer_cols if c not in active_set]
            offer_cells = [("LIVE" if c in active_set else "NOT LIVE") for c in brand_offer_cols]

            b_sheet_rows.append([
                checked_at, x["brand"], x["storeType"], x["region"], x["shName"], x["amName"],
                x["storeName"], x["rid"], x["status"], x["total"],
                len(missing_std),
                ", ".join(missing_std) if missing_std else "ALL STANDARD OFFERS LIVE",
                ", ".join(missing_all) if missing_all else "ALL BRAND OFFERS LIVE",
            ] + offer_cells)

        b_ws = get_or_create_worksheet(tgt_wb, tab_title, len(b_sheet_rows), len(b_headers))
        safe_update_sheet(b_ws, b_sheet_rows)
        style_status_matrix(tgt_wb, b_ws, len(b_sheet_rows), len(b_headers), len(b_fixed_headers))


def run():
    DEBUG_DIR.mkdir(parents=True, exist_ok=True)
    gc = get_gspread_client()
    mapped = load_mapped_rids(gc)
    print(f"Loaded {len(mapped)} Zomato RIDs from Master sheet.")

    tgt_wb = gc.open_by_key(TARGET_SHEET_ID)
    mapped_rows = [[
        "Sr. No.", "Brand", "Store Name", "Store Type", "Outlet Model", "Region",
        "SH Name", "SH Email ID", "AM Name", "AM Email ID", "Store Email ID",
        "Opening Time", "Closing Time", "Latitude", "Longitude", "Zomato RID", "Zomato Order URL",
    ]] + [
        [
            x["srNo"], x["brand"], x["storeName"], x["storeType"], x["outletModel"], x["region"],
            x["shName"], x["shEmail"], x["amName"], x["amEmail"], x["storeEmail"],
            x["openTime"], x["closeTime"], x["lat"], x["lng"], x["rid"], x["zomatoUrl"],
        ]
        for x in mapped
    ]
    map_ws = get_or_create_worksheet(tgt_wb, "Mapped_Zomato_RIDs", len(mapped_rows), 17)
    safe_update_sheet(map_ws, mapped_rows)

    checked_at = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")
    results = []
    captured_jsons = []

    with sync_playwright() as p:
        context = launch_browser(p)
        page = context.pages[0] if context.pages else context.new_page()

        def on_response(resp):
            if resp.status == 200 and any(k in resp.url.lower() for k in ("offer", "campaign", "promo", "track")):
                try:
                    if "json" in resp.headers.get("content-type", ""):
                        captured_jsons.append(resp.json())
                except Exception:
                    pass

        page.on("response", on_response)

        try:
            page.goto(TRACK_OFFERS_URL, wait_until="domcontentloaded")
            ensure_logged_in(page, ["Track offers", "Offers", "Reporting"], timeout_sec=240)
            time.sleep(1.5)
            ensure_on_track_offers(page, timeout_sec=8.0)

            for idx, item in enumerate(mapped, start=1):
                rid = item["rid"]
                found = select_rid_from_dropdown(page, rid)

                if not found:
                    rec = {
                        **item,
                        "status": "NOT IN PORTAL",
                        "total": 0,
                        "offerLabels": [],
                        "note": f"Res ID {rid} not found in Partner dropdown",
                    }
                    results.append(rec)
                    print(f"[{idx}/{len(mapped)}] {item['brand']} | {item['storeName']} ({rid}) -> NOT IN PORTAL")
                else:
                    total_offers, offers, loaded_ok = get_all_active_offers_for_rid(page, rid, captured_jsons)
                    if not loaded_ok:
                        rec = {
                            **item,
                            "status": "PAGE LOAD ERROR",
                            "total": 0,
                            "offerLabels": [],
                            "note": "Track Offers did not render after 6 reloads",
                        }
                    elif total_offers > 0:
                        labels = list(dict.fromkeys(o["label"] for o in offers))
                        rec = {
                            **item,
                            "status": "LIVE",
                            "total": total_offers,
                            "offerLabels": labels,
                            "note": "",
                        }
                    else:
                        rec = {
                            **item,
                            "status": "NOT LIVE",
                            "total": 0,
                            "offerLabels": [],
                            "note": "Active (0) in Track Offers",
                        }

                    results.append(rec)
                    print(
                        f"[{idx}/{len(mapped)}] {item['brand']} | {item['storeName']} ({rid}) -> "
                        f"{rec['status']} ({rec['total']}) | Extracted: {len(rec['offerLabels'])} unique offers"
                    )

                if idx % 25 == 0:
                    write_all_tabs(gc, results, checked_at)

            write_all_tabs(gc, results, checked_at)
            live_cnt = sum(1 for r in results if r["status"] == "LIVE")
            not_live_cnt = sum(1 for r in results if r["status"] == "NOT LIVE")
            missing_cnt = sum(1 for r in results if r["status"] == "NOT IN PORTAL")
            print(
                f"\nCompleted at {checked_at} IST | Total: {len(results)} | "
                f"LIVE: {live_cnt} | NOT LIVE: {not_live_cnt} | NOT IN PORTAL: {missing_cnt}"
            )

        except Exception:
            snap = DEBUG_DIR / "debug_track_offers.png"
            page.screenshot(path=str(snap), full_page=True)
            print(f"Error occurred at {page.url}. Saved screenshot -> {snap}")
            if results:
                write_all_tabs(gc, results, checked_at)
            raise
        finally:
            context.close()


if __name__ == "__main__":
    run()
