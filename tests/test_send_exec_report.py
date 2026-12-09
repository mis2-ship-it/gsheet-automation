"""The mail: the message's headers, the two body parts and the dashboard attachment; the dry run; the send (with a stand-in for the
mail server, so nothing is sent); and what happens when a setting or a file is missing. Run: python3 tests/test_send_exec_report.py"""
import sys
sys.dont_write_bytecode = True   # no __pycache__ folder next to the scripts
import email
import json
import os
import shutil
import sys
import tempfile
import unittest
from email import policy
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import send_exec_report as S  # noqa: E402


class FakeSMTP:
    calls = []

    def __init__(self, host, port, timeout=None):
        FakeSMTP.calls.append(("connect", host, port))

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def starttls(self, context=None):
        FakeSMTP.calls.append(("starttls",))

    def login(self, user, password):
        FakeSMTP.calls.append(("login", user, password))

    def send_message(self, msg):
        FakeSMTP.calls.append(("send", msg["To"], msg["Subject"]))


class Mail(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.folder = self.tmp / "exec-report"
        self.folder.mkdir()
        (self.folder / "exec-mail.txt").write_text("Net sales ₹13,000\n\nACTIONS\n- check Gamma\n", encoding="utf-8")
        (self.folder / "exec-mail.html").write_text("<html><body><li>Net sales ₹13,000</li></body></html>", encoding="utf-8")
        (self.folder / "exec-dashboard.html").write_text("<html><script>const DATA = {};</script></html>", encoding="utf-8")
        (self.folder / "report.json").write_text(json.dumps({"day_label": "20 Nov 2026"}), encoding="utf-8")
        self.saved = {k: os.environ.get(k) for k in ["SMTP_HOST", "SMTP_PORT", "SMTP_USER", "SMTP_PASSWORD", "MAIL_FROM"]}
        for k in self.saved:
            os.environ.pop(k, None)
        FakeSMTP.calls = []

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
        for k, v in self.saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def test_the_mail_has_its_headers_both_bodies_and_the_dashboard(self):
        eml = self.tmp / "preview.eml"
        rc = S.main(["--dir", str(self.folder), "--dry-run", "--eml", str(eml)])
        self.assertEqual(rc, 0)
        msg = email.message_from_bytes(eml.read_bytes(), policy=policy.default)
        self.assertEqual(msg["To"], "vivek@frozenbottle.in")
        self.assertIn("20 Nov 2026", msg["Subject"])
        self.assertIn("ACTIONS", msg.get_body(preferencelist=("plain",)).get_content())
        self.assertIn("Net sales", msg.get_body(preferencelist=("html",)).get_content())
        names = [p.get_filename() for p in msg.iter_attachments()]
        self.assertEqual(names, [S.ATTACHMENT])

    def test_the_send_logs_in_with_the_secrets_and_sends_to_vivek(self):
        os.environ.update({"SMTP_HOST": "smtp.example.com", "SMTP_USER": "reports@frozenbottle.in", "SMTP_PASSWORD": "secret",
                           "MAIL_FROM": "reports@frozenbottle.in"})
        real = S.smtplib.SMTP
        S.smtplib.SMTP = FakeSMTP
        try:
            rc = S.main(["--dir", str(self.folder)])
        finally:
            S.smtplib.SMTP = real
        self.assertEqual(rc, 0)
        self.assertEqual(FakeSMTP.calls[0], ("connect", "smtp.example.com", 587))
        self.assertIn(("starttls",), FakeSMTP.calls)
        self.assertIn(("login", "reports@frozenbottle.in", "secret"), FakeSMTP.calls)
        sent = [c for c in FakeSMTP.calls if c[0] == "send"]
        self.assertEqual(sent[0][1], "vivek@frozenbottle.in")

    def test_without_the_settings_nothing_is_sent(self):
        real = S.smtplib.SMTP
        S.smtplib.SMTP = FakeSMTP
        try:
            rc = S.main(["--dir", str(self.folder)])
        finally:
            S.smtplib.SMTP = real
        self.assertEqual(rc, 2)
        self.assertEqual(FakeSMTP.calls, [])

    def test_a_missing_report_file_stops_it(self):
        (self.folder / "exec-dashboard.html").unlink()
        self.assertEqual(S.main(["--dir", str(self.folder), "--dry-run", "--eml", str(self.tmp / "x.eml")]), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
