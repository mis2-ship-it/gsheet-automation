"""build_daily_target.py: the Target Sheet tab, read by its headers and its dates, with the messy cells a sheet has.
Run from the repo root: python3 tests/test_build_daily_target.py"""
import gzip
import os
import sys
import tempfile
import types
import unittest
from datetime import date, datetime

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
try:
    import build_metrics  # noqa: F401
except Exception:
    sys.modules["build_metrics"] = types.SimpleNamespace(download_sheet=None)
import pandas as pd  # noqa: E402
import build_daily_target as B  # noqa: E402


def make_book(path, tab_rows, tab="Target Sheet", headers=("Date", "Total  Target", "Offline Target", "Online Target")):
    with pd.ExcelWriter(path) as w:
        pd.DataFrame({"x": [1]}).to_excel(w, sheet_name="Raw Data", index=False)
        pd.DataFrame(tab_rows, columns=list(headers)).to_excel(w, sheet_name=tab, index=False)


class DailyTarget(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.book = os.path.join(self.tmp, "book.xlsx")
        make_book(self.book, [
            [datetime(2026, 5, 1), 1996000, 485000, 1511000],
            [datetime(2026, 5, 2), 2218000, 603000, 1615000],
            ["2026-05-03", "2,107,000", 508000, 1599000],          # a text total with commas
            [None, None, None, None],                                 # a blank row: skipped
            ["not a date", 1, 1, 1],                                  # a date that is not a date: counted
            [datetime(2026, 5, 2), 2300000, 600000, 1700000],         # the same day again: the last one is kept
            ["04-05-2026", 1441000, 343000, 1098000],                 # dd-mm-yyyy text
        ])

    def test_days_values_and_report(self):
        df, rep = B.parse_daily(self.book)
        self.assertEqual(list(df["Date"]), ["2026-05-01", "2026-05-02", "2026-05-03", "2026-05-04"])
        self.assertEqual(df.loc[df["Date"] == "2026-05-01", "Total Target"].iloc[0], 1996000)
        self.assertEqual(df.loc[df["Date"] == "2026-05-02", "Total Target"].iloc[0], 2300000, "the last row of a repeated day is kept")
        self.assertEqual(df.loc[df["Date"] == "2026-05-03", "Total Target"].iloc[0], 2107000, "commas in a text number are read")
        self.assertEqual(df.loc[df["Date"] == "2026-05-04", "Online Target"].iloc[0], 1098000)
        self.assertEqual(rep, {"tab": "Target Sheet", "bad_dates": 1, "duplicates": 1})

    def test_tab_matched_loosely(self):
        self.assertEqual(B.find_tab(["Raw Data", "target  sheet", "Summary"], "Target Sheet"), "target  sheet")
        with self.assertRaises(SystemExit):
            B.find_tab(["Raw Data", "Summary"], "Target Sheet")

    def test_missing_column_stops(self):
        path = os.path.join(self.tmp, "short.xlsx")
        make_book(path, [[datetime(2026, 5, 1), 1, 1]], headers=("Date", "Total Target", "Offline Target"))
        with self.assertRaises(SystemExit):
            B.parse_daily(path)

    def test_date_text_forms(self):
        for s in ["2026-05-01", "01-05-2026", "01/05/2026", "01 May 2026", datetime(2026, 5, 1)]:
            self.assertEqual(B.to_day(s), date(2026, 5, 1), s)
        self.assertIsNone(B.to_day("32-13-2026"))
        self.assertIsNone(B.to_day(None))

    def test_numbers(self):
        self.assertEqual(B.to_rupees("₹ 1,996,000"), 1996000)
        self.assertEqual(B.to_rupees(2107000.4), 2107000)
        self.assertIsNone(B.to_rupees("n/a"))
        self.assertIsNone(B.to_rupees(""))

    def test_same_bytes_for_same_data(self):
        df, _ = B.parse_daily(self.book)
        a, b = os.path.join(self.tmp, "a.csv.gz"), os.path.join(self.tmp, "b.csv.gz")
        B.write_daily(df, a)
        B.write_daily(df, b)
        with open(a, "rb") as fa, open(b, "rb") as fb:
            self.assertEqual(fa.read(), fb.read())
        text = gzip.open(a, "rt", encoding="utf-8").read().splitlines()
        self.assertEqual(text[0], "Date,Total Target,Offline Target,Online Target")
        self.assertEqual(text[1], "2026-05-01,1996000,485000,1511000")

    def test_empty_tab_gives_no_days(self):
        path = os.path.join(self.tmp, "empty.xlsx")
        make_book(path, [])
        df, rep = B.parse_daily(path)
        self.assertTrue(df.empty)


if __name__ == "__main__":
    unittest.main(verbosity=2)
