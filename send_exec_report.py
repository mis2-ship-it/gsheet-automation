#!/usr/bin/env python3
"""
Mails the MD summary: the report's mail body (HTML, with a plain-text part) and the dashboard as an attachment, so the filters
and metrics work offline. It uses the same mail secrets and Gmail settings as the live dashboard mail.

    python md_report/send_exec_report.py --dir exec-report                          # sends
    python md_report/send_exec_report.py --dir exec-report --dry-run --eml out.eml  # writes the mail to a file, sends nothing

Environment (GitHub secrets, the same ones the live dashboard mail uses):
    EMAIL_USER  the sending Gmail address (also the login)
    EMAIL_PASS  its app password
    EMAIL_CC    optional: copied recipients, comma separated
Recipients: --to (the workflow passes vivek@frozenbottle.in unless md_mail_to is given). Without EMAIL_USER and EMAIL_PASS the
mail is not sent, and the script says what is missing.
"""
import sys
sys.dont_write_bytecode = True   # no __pycache__ folder next to the scripts

import argparse
import json
import os
import smtplib
import ssl
from email.message import EmailMessage
from email.utils import formatdate
from pathlib import Path

SMTP_HOST = "smtp.gmail.com"
SMTP_PORT = 587
DEFAULT_TO = "vivek@frozenbottle.in"
NEEDED = ["exec-mail.txt", "exec-mail.html", "exec-dashboard.html", "report.json"]
ATTACHMENT = "frozen-bottle-dashboard.html"


def split(addresses):
    return [x.strip() for x in (addresses or "").replace(";", ",").split(",") if x.strip()]


def build_message(folder, to, cc, sender):
    report = json.loads((folder / "report.json").read_text(encoding="utf-8"))
    msg = EmailMessage()
    msg["Subject"] = f"Frozen Bottle daily summary: {report['day_label']} and month to date"
    msg["From"] = sender
    msg["To"] = ", ".join(to)
    if cc:
        msg["Cc"] = ", ".join(cc)
    msg["Date"] = formatdate(localtime=True)
    msg.set_content((folder / "exec-mail.txt").read_text(encoding="utf-8"))
    msg.add_alternative((folder / "exec-mail.html").read_text(encoding="utf-8"), subtype="html")
    msg.add_attachment((folder / "exec-dashboard.html").read_bytes(), maintype="text", subtype="html", filename=ATTACHMENT)
    return msg


def send(msg, user, password):
    # Gmail: STARTTLS on port 587, then log in with the app password. send_message delivers to To and Cc.
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=60) as s:
        s.starttls(context=ssl.create_default_context())
        s.login(user, password)
        s.send_message(msg)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default="exec-report")
    ap.add_argument("--to", default=DEFAULT_TO, help="comma-separated recipients")
    ap.add_argument("--dry-run", action="store_true", help="write the mail to --eml instead of sending it")
    ap.add_argument("--eml", default="exec-report-preview.eml")
    a = ap.parse_args(argv)
    folder = Path(a.dir)
    missing = [n for n in NEEDED if not (folder / n).exists()]
    if missing:
        print("Not sent: the report files are missing: " + ", ".join(missing))
        return 1
    to = split(a.to)
    if not to:
        print("Not sent: no recipient given (--to).")
        return 1
    user = os.environ.get("EMAIL_USER", "").strip()
    password = os.environ.get("EMAIL_PASS", "")
    cc = split(os.environ.get("EMAIL_CC"))
    msg = build_message(folder, to, cc, user or "reports@frozenbottle.in")
    if a.dry_run:
        Path(a.eml).write_bytes(msg.as_bytes())
        print(f"Dry run: the mail is in {a.eml}; nothing was sent.")
        return 0
    lack = [name for name, value in (("EMAIL_USER", user), ("EMAIL_PASS", password)) if not value]
    if lack:
        print("Not sent: set " + " and ".join(lack) + " (the same GitHub secrets the live dashboard mail uses).")
        return 2
    send(msg, user, password)
    print(f"Sent to {', '.join(to)}" + (f"; copied to {', '.join(cc)}" if cc else "") + ".")
    return 0


if __name__ == "__main__":
    sys.exit(main())
