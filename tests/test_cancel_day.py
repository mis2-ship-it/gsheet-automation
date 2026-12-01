"""The day window for the cancellation schedules. Run from the repo root: python tests/test_cancel_day.py"""
import datetime as dt
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import cancel_day as cd  # noqa: E402


def ist(text):
    return dt.datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=cd.IST)


class CancelDayTests(unittest.TestCase):
    def test_live_during_the_day_is_that_day(self):
        self.assertEqual(cd.window("live", ist("2026-12-01 09:00")), ("2026-12-01", "2026-12-01"))

    def test_live_before_5am_is_still_the_day_before(self):
        self.assertEqual(cd.window("live", ist("2026-12-01 02:30")), ("2026-11-30", "2026-11-30"))

    def test_live_late_at_night_is_the_same_business_day(self):
        self.assertEqual(cd.window("live", ist("2026-11-30 23:30")), ("2026-11-30", "2026-11-30"))

    def test_yesterday_at_0630_is_the_closed_day_before(self):
        self.assertEqual(cd.window("yesterday", ist("2026-12-01 06:30")), ("2026-11-30", "2026-11-30"))

    def test_yesterday_before_5am_is_two_days_back(self):
        self.assertEqual(cd.window("yesterday", ist("2026-12-01 04:30")), ("2026-11-29", "2026-11-29"))

    def test_month_boundary(self):
        self.assertEqual(cd.window("yesterday", ist("2027-01-01 06:30")), ("2026-12-31", "2026-12-31"))

    def test_unknown_mode_is_refused(self):
        with self.assertRaises(ValueError):
            cd.window("weekly", ist("2026-12-01 06:30"))

    def test_github_env_gets_the_days(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "env")
            old = os.environ.get("GITHUB_ENV")
            os.environ["GITHUB_ENV"] = path
            try:
                self.assertEqual(cd.main(["--mode", "yesterday", "--now", "2026-12-01 06:30"]), 0)
            finally:
                if old is None:
                    del os.environ["GITHUB_ENV"]
                else:
                    os.environ["GITHUB_ENV"] = old
            with open(path, encoding="utf-8") as f:
                self.assertEqual(f.read(), "FROM_DAY=2026-11-30\nTO_DAY=2026-11-30\n")


if __name__ == "__main__":
    unittest.main()
