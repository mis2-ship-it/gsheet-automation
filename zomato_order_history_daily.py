import os
import re
import time
import email
import zipfile
import imaplib
import smtplib
from email.message import EmailMessage
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path

import pandas as pd
from bs4 import BeautifulSoup
from playwright.sync_api import sync_playwright

# --- CONFIGURATION ---
IST = ZoneInfo("Asia/Kolkata")
IS_GITHUB = os.getenv("GITHUB_ACTIONS", "").lower() == "true"

SENDER_EMAIL = "mis2@frozenbottle.in"
RECIPIENT_EMAIL = "mis3@frozenbottle.in"
APP_PASSWORD_FILE = Path(r"D:\Python Projects\Gmail verification code.txt")

BASE_DIR = Path(__file__).resolve().parent
PROFILE_DIR = str(BASE_DIR / "zomato_chrome_profile")
TODAY_IST = datetime.now(IST)
DOWNLOAD_DIR = BASE_DIR / "Zomato_Reports" / TODAY_IST.strftime("%Y-%m-%d")

ORDER_HISTORY_URL = "https://www.zomato.com/partners/o2-business/order-history"
LOOKBACK_DAYS = 10  # Last 10 days excluding today (e.g., on 25 Dec -> 15 Dec to 24 Dec)

# Column settings from split_items.py
ITEMS_COLUMN = "Items in order"
RATING_COLUMN = "Rating"
DATE_COLUMN = "Order Placed At"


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
    mail.login(SENDER_EMAIL, load_gmail_app_password())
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
                email_input.type(SENDER_EMAIL, delay=35)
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


def select_last_10_days_excluding_today(target_frame, page) -> tuple[datetime, datetime]:
    """Selects (today - 10 days) through yesterday in IST (10 full days, excluding today)."""
    now_ist = datetime.now(IST)
    end_date = now_ist - timedelta(days=1)
    start_date = now_ist - timedelta(days=LOOKBACK_DAYS)
    print(f"Selecting Order History range (IST): {start_date.strftime('%d %b %Y')} to {end_date.strftime('%d %b %Y')}")

    filter_btn = target_frame.get_by_text("Filter", exact=True).locator("visible=true").first
    f_box = filter_btn.bounding_box()
    if not f_box:
        raise RuntimeError("Could not find 'Filter' button on Order History page.")

    date_btn = target_frame.get_by_text(
        re.compile(r"\bto\s+\d+(?:st|nd|rd|th)?\s+[A-Za-z]+", re.IGNORECASE)
    ).locator("visible=true")
    if date_btn.count() > 0:
        date_btn.first.click()
    else:
        page.mouse.click(f_box["x"] - 95, f_box["y"] + f_box["height"] / 2)
    time.sleep(1.5)

    def click_calendar_day(target_dt: datetime):
        day_num = target_dt.day
        day_locs = target_frame.get_by_text(re.compile(rf"^\s*{day_num}\s*$")).locator("visible=true")
        if day_locs.count() == 0:
            day_locs = page.get_by_text(re.compile(rf"^\s*{day_num}\s*$")).locator("visible=true")

        valid_cells = []
        for i in range(day_locs.count()):
            cell = day_locs.nth(i)
            box = cell.bounding_box()
            if box and box["y"] > f_box["y"] + 25 and 0 < box["width"] < 65 and 0 < box["height"] < 65:
                valid_cells.append((box["x"], box["y"], cell))

        if not valid_cells:
            raise RuntimeError(f"Could not find calendar cell for day {day_num}.")

        xs = sorted(c[0] for c in valid_cells)
        mid_x = (xs[0] + xs[-1]) / 2 if (xs[-1] - xs[0]) > 180 else None

        if mid_x is not None:
            if target_dt.month != now_ist.month:
                month_cells = [c for c in valid_cells if c[0] <= mid_x]
            else:
                month_cells = [c for c in valid_cells if c[0] > mid_x]
            if month_cells:
                valid_cells = month_cells

        valid_cells.sort(key=lambda item: (item[1], item[0]))
        chosen = valid_cells[0][2] if day_num <= 7 else valid_cells[-1][2]
        robust_click(chosen, f"Day {target_dt.strftime('%d %b')}")

    click_calendar_day(start_date)
    time.sleep(0.6)
    click_calendar_day(end_date)
    time.sleep(0.8)

    apply_btn = target_frame.get_by_text("Apply", exact=True).locator("visible=true")
    if apply_btn.count() == 0:
        apply_btn = page.get_by_text("Apply", exact=True).locator("visible=true")
    if apply_btn.count() > 0:
        robust_click(apply_btn.first, "Apply")

    time.sleep(2)
    return start_date, end_date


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
                robust_click(item, "Order history (under Download data)")
                return True
    return False


def download_order_history(context, page) -> tuple[Path, datetime, datetime]:
    page.goto(ORDER_HISTORY_URL, wait_until="domcontentloaded")
    target_frame, dl_data_btn = ensure_logged_in(page, "Download data", timeout_sec=240)
    time.sleep(2)

    start_date, end_date = select_last_10_days_excluding_today(target_frame, page)

    btn_box = dl_data_btn.bounding_box()
    if not btn_box:
        raise RuntimeError("Could not get bounding box for 'Download data' button.")

    captured_downloads = []

    def on_download(dl):
        captured_downloads.append(dl)

    context.on("download", on_download)
    try:
        robust_click(dl_data_btn, "Download data")
        time.sleep(1.2)

        if not click_order_history_menu_item(target_frame, page, btn_box):
            raise RuntimeError("Could not find 'Order history' option under 'Download data'.")

        dl_now_re = re.compile(r"^\s*Download\s+now\s*$", re.IGNORECASE)
        clicked_dl_now = False
        modal_deadline = time.time() + 15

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

        dl_deadline = time.time() + 90
        while time.time() < dl_deadline and not captured_downloads:
            page.wait_for_timeout(500)

        if not captured_downloads:
            raise TimeoutError("Timed out waiting for Order History download after clicking 'Download now'.")

        download = captured_downloads[0]
        date_tag = f"{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}"
        save_path = DOWNLOAD_DIR / f"Zomato_Order_History_{date_tag}_{download.suggested_filename}"
        download.save_as(save_path)
        print(f"Downloaded raw archive -> {save_path}")
        return save_path, start_date, end_date
    finally:
        context.remove_listener("download", on_download)


# --- CONVERSION LOGIC (split_items.py) ---
def clean_text(text):
    if isinstance(text, str):
        return re.sub(r"[\x00-\x1F\x7F]", "", text)
    return text


def load_raw_order_history_df(downloaded_path: Path) -> pd.DataFrame:
    """Extracts CSV file(s) from Zomato's ZIP archive or reads CSV directly."""
    if downloaded_path.suffix.lower() == ".zip":
        extract_dir = downloaded_path.parent / f"{downloaded_path.stem}_extracted"
        extract_dir.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(downloaded_path, "r") as zf:
            zf.extractall(extract_dir)
        csv_files = sorted(extract_dir.rglob("*.csv"))
        if not csv_files:
            raise FileNotFoundError(f"No CSV file found inside {downloaded_path}")
        print(f"Extracted {len(csv_files)} CSV file(s) from ZIP archive...")
        return pd.concat([pd.read_csv(f, low_memory=False) for f in csv_files], ignore_index=True)

    return pd.read_csv(downloaded_path, low_memory=False)


def convert_to_split_output(downloaded_path: Path, start_date: datetime, end_date: datetime) -> tuple[Path, int]:
    """Cleans characters, converts dates, filters Rating >= 1, and splits items into Qty & Item Name."""
    date_tag = f"{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}"
    output_file = DOWNLOAD_DIR / f"Split_Output_{date_tag}.xlsx"

    print("Reading CSV File...")
    df = load_raw_order_history_df(downloaded_path)
    print(f"CSV Loaded Successfully ({len(df):,} total rows)")

    df = df.map(clean_text)

    print("Converting Date Format...")
    parsed_dates = pd.to_datetime(
        df[DATE_COLUMN],
        format="%I:%M %p, %B %d %Y",
        errors="coerce",
    )
    if parsed_dates.isna().all() and df[DATE_COLUMN].notna().any():
        parsed_dates = pd.to_datetime(df[DATE_COLUMN], errors="coerce")

    df["_sort_dt"] = parsed_dates
    df[DATE_COLUMN] = parsed_dates.dt.strftime("%d-%m-%Y")

    print("Filtering Ratings...")
    df[RATING_COLUMN] = pd.to_numeric(df[RATING_COLUMN], errors="coerce")
    df = df[df[RATING_COLUMN] >= 1]
    print(f"Filtered Rating >= 1 ({len(df):,} rated orders)")

    print("Splitting Items...")
    final_rows = []
    for _, row in df.iterrows():
        items_text = str(row[ITEMS_COLUMN]).strip()
        if pd.isna(items_text) or items_text == "nan" or not items_text:
            continue

        items_list = re.split(r",\s*(?=\d+\s*x)", items_text)
        for item in items_list:
            item = item.strip()
            match = re.match(r"(\d+)\s*x\s*(.+)", item)
            if match:
                qty = int(match.group(1).strip())
                item_name = match.group(2).strip()

                new_row = row.copy()
                new_row["Qty"] = qty
                new_row["Item Name"] = item_name
                final_rows.append(new_row)

    print("Creating Final Data...")
    if final_rows:
        final_df = pd.DataFrame(final_rows)
        final_df = final_df.sort_values(by=["_sort_dt"], ascending=False).drop(columns=["_sort_dt"])
        final_df = final_df.map(clean_text)
    else:
        out_cols = [c for c in df.columns if c != "_sort_dt"] + ["Qty", "Item Name"]
        final_df = pd.DataFrame(columns=out_cols)

    print("Saving Output File...")
    final_df.to_excel(output_file, index=False, engine="openpyxl")
    print(f"Output File Created: {output_file} ({len(final_df):,} split rows)")
    return output_file, len(final_df)


def send_report_email(excel_path: Path, row_count: int, start_date: datetime, end_date: datetime):
    """Emails the converted Split_Output Excel file to mis3@frozenbottle.in."""
    app_password = load_gmail_app_password()
    run_ts = datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST")
    period_str = f"{start_date.strftime('%d %b %Y')} to {end_date.strftime('%d %b %Y')}"

    msg = EmailMessage()
    msg["From"] = SENDER_EMAIL
    msg["To"] = RECIPIENT_EMAIL
    msg["Subject"] = f"Zomato Rated Items Split Report (Last 10 Days: {period_str})"
    msg.set_content(
        f"Hi Team,\n\n"
        f"Please find attached the converted Zomato Order History report (Rating >= 1, split by Qty & Item Name):\n"
        f"- Date Range: {period_str}\n"
        f"- Split Line Items: {row_count:,}\n"
        f"- File Name: {excel_path.name}\n"
        f"- Generated At: {run_ts}\n\n"
        f"Regards,\n"
        f"MIS Automation"
    )

    with open(excel_path, "rb") as f:
        msg.add_attachment(
            f.read(),
            maintype="application",
            subtype="vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            filename=excel_path.name,
        )

    with smtplib.SMTP_SSL("smtp.gmail.com", 465) as smtp:
        smtp.login(SENDER_EMAIL, app_password)
        smtp.send_message(msg)

    print(f"Email sent to {RECIPIENT_EMAIL} with converted file: {excel_path.name}")


def main():
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)

    with sync_playwright() as p:
        context = launch_browser(p)
        page = context.pages[0] if context.pages else context.new_page()

        try:
            raw_archive_path, start_date, end_date = download_order_history(context, page)
            converted_excel_path, row_count = convert_to_split_output(
                raw_archive_path, start_date, end_date
            )
            send_report_email(converted_excel_path, row_count, start_date, end_date)
        except Exception:
            print(f"Failed at URL: {page.url}")
            debug_img = DOWNLOAD_DIR / "debug_order_history.png"
            page.screenshot(path=str(debug_img), full_page=True)
            print(f"Saved error screenshot to {debug_img}")
            raise
        finally:
            context.close()


if __name__ == "__main__":
    main()
