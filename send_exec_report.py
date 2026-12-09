#!/usr/bin/env python3
"""
Mails the executive report: the report's mail body (HTML, with a plain-text part) and the dashboard as an attachment, so the
filters and metrics work offline.

    python send_exec_report.py --dir exec-report                       # sends
    python send_exec_report.py --dir exec-report --dry-run --eml out.eml   # writes the mail to a file, sends nothing

Environment (the GitHub secrets of the scheduled job): SMTP_HOST, SMTP_PORT (default 587), SMTP_USER, SMTP_PASSWORD, and MAIL_FROM
(default: SMTP_USER). Without SMTP_HOST, SMTP_USER and SMTP_PASSWORD the mail is not sent, and the script says what is missing.
"""
import sys
sys.dont_write_bytecode = True   # no __pycache__ folder next to the scripts

import argparse
import json
import os
import smtplib
import ssl
import sys
from email.message import EmailMessage
from email.utils import formatdate
from pathlib import Path

DEFAULT_TO = "vivek@frozenbottle.in"
NEEDED = ["exec-mail.txt", "exec-mail.html", "exec-dashboard.html", "report.json"]
ATTACHMENT = "frozen-bottle-dashboard.html"


def build_message(folder, to, sender):
    report = json.loads((folder / "report.json").read_text(encoding="utf-8"))
    msg = EmailMessage()
    msg["Subject"] = f"Frozen Bottle daily summary: {report['day_label']} and month to date"
    msg["From"] = sender
    msg["To"] = ", ".join(to)
    msg["Date"] = formatdate(localtime=True)
    msg.set_content((folder / "exec-mail.txt").read_text(encoding="utf-8"))
    msg.add_alternative((folder / "exec-mail.html").read_text(encoding="utf-8"), subtype="html")
    msg.add_attachment((folder / "exec-dashboard.html").read_bytes(), maintype="text", subtype="html", filename=ATTACHMENT)
    return msg


def send(msg, host, port, user, password):
    with smtplib.SMTP(host, port, timeout=60) as s:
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
    to = [x.strip() for x in a.to.split(",") if x.strip()]
    sender = os.environ.get("MAIL_FROM") or os.environ.get("SMTP_USER") or "reports@frozenbottle.in"
    msg = build_message(folder, to, sender)
    if a.dry_run:
        Path(a.eml).write_bytes(msg.as_bytes())
        print(f"Dry run: the mail is in {a.eml}; nothing was sent.")
        return 0
    lack = [k for k in ("SMTP_HOST", "SMTP_USER", "SMTP_PASSWORD") if not os.environ.get(k)]
    if lack:
        print("Not sent: set " + ", ".join(lack) + " (GitHub secrets for the scheduled job).")
        return 2
    send(msg, os.environ["SMTP_HOST"], int(os.environ.get("SMTP_PORT") or 587), os.environ["SMTP_USER"], os.environ["SMTP_PASSWORD"])
    print(f"Sent to {', '.join(to)}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
