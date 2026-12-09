"""The MD summary mail: the same secrets and Gmail settings as the live dashboard mail (EMAIL_USER, EMAIL_PASS, EMAIL_CC).
Run from md_report: python3 tests/test_send_exec_report.py"""
import json
import os
import pathlib
import sys
import tempfile
import unittest
from email import policy
from email.parser import BytesParser
from unittest import mock

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
import send_exec_report as S  # noqa: E402

MAIL_KEYS = ["EMAIL_USER", "EMAIL_PASS", "EMAIL_CC", "SMTP_HOST", "SMTP_USER", "SMTP_PASSWORD", "MAIL_FROM"]


class FakeSMTP:
    created = []

    def __init__(self, host, port, timeout=None):
        self.host, self.port = host, port
        self.logins, self.sent, self.tls = [], [], False
        FakeSMTP.created.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def starttls(self, context=None):
        self.tls = True

    def login(self, user, password):
        self.logins.append((user, password))

    def send_message(self, msg):
        self.sent.append(msg)


def report_folder(root):
    folder = pathlib.Path(root) / "exec-report"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "report.json").write_text(json.dumps({"day_label": "20 Nov 2026"}), encoding="utf-8")
    (folder / "exec-mail.txt").write_text("Yesterday: net sales up.", encoding="utf-8")
    (folder / "exec-mail.html").write_text("<p>Yesterday: net sales up.</p>", encoding="utf-8")
    (folder / "exec-dashboard.html").write_text("<html>dashboard</html>", encoding="utf-8")
    return folder


class SendExecReport(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.folder = report_folder(self.tmp)
        self.saved = {k: os.environ.pop(k) for k in MAIL_KEYS if k in os.environ}
        FakeSMTP.created = []

    def tearDown(self):
        for k in MAIL_KEYS:
            os.environ.pop(k, None)
        os.environ.update(self.saved)

    def run_main(self, *args):
        with mock.patch("smtplib.SMTP", FakeSMTP):
            return S.main(["--dir", str(self.folder), *args])

    def test_dry_run_writes_the_mail_and_sends_nothing(self):
        eml = pathlib.Path(self.tmp) / "preview.eml"
        self.assertEqual(self.run_main("--dry-run", "--eml", str(eml), "--to", "vivek@frozenbottle.in"), 0)
        msg = BytesParser(policy=policy.default).parsebytes(eml.read_bytes())
        self.assertEqual(msg["To"], "vivek@frozenbottle.in")
        self.assertIn("20 Nov 2026", msg["Subject"])
        self.assertIsNone(msg["Cc"])
        self.assertIn("frozen-bottle-dashboard.html", [p.get_filename() for p in msg.iter_attachments()])
        self.assertEqual(FakeSMTP.created, [])

    def test_sends_with_the_live_mail_secrets_through_gmail(self):
        os.environ.update({"EMAIL_USER": "dashboard@frozenbottle.in", "EMAIL_PASS": "app-pass"})
        self.assertEqual(self.run_main("--to", "vivek@frozenbottle.in"), 0)
        (conn,) = FakeSMTP.created
        self.assertEqual((conn.host, conn.port), ("smtp.gmail.com", 587))
        self.assertTrue(conn.tls)
        self.assertEqual(conn.logins, [("dashboard@frozenbottle.in", "app-pass")])
        (msg,) = conn.sent
        self.assertEqual(msg["From"], "dashboard@frozenbottle.in")
        self.assertEqual(msg["To"], "vivek@frozenbottle.in")
        self.assertIsNone(msg["Cc"])

    def test_email_cc_is_copied_on_the_mail(self):
        os.environ.update({"EMAIL_USER": "dashboard@frozenbottle.in", "EMAIL_PASS": "app-pass",
                           "EMAIL_CC": "ops@frozenbottle.in; finance@frozenbottle.in"})
        self.assertEqual(self.run_main("--to", "vivek@frozenbottle.in"), 0)
        (msg,) = FakeSMTP.created[0].sent
        self.assertEqual(msg["Cc"], "ops@frozenbottle.in, finance@frozenbottle.in")

    def test_missing_secrets_are_named_and_nothing_is_sent(self):
        rc = self.run_main("--to", "vivek@frozenbottle.in")
        self.assertEqual(rc, 2)
        self.assertEqual(FakeSMTP.created, [])

    def test_only_the_password_missing_is_named(self):
        os.environ["EMAIL_USER"] = "dashboard@frozenbottle.in"
        out = []
        with mock.patch("builtins.print", side_effect=lambda *a, **k: out.append(" ".join(map(str, a)))):
            self.assertEqual(self.run_main("--to", "vivek@frozenbottle.in"), 2)
        self.assertIn("EMAIL_PASS", out[0])
        self.assertNotIn("EMAIL_USER", out[0])

    def test_missing_report_files_stop_before_mail(self):
        (self.folder / "exec-mail.html").unlink()
        self.assertEqual(self.run_main("--to", "vivek@frozenbottle.in"), 1)

    def test_no_recipient_stops(self):
        self.assertEqual(self.run_main("--to", " , "), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
