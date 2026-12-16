"""kpt_o2d_historical.py: In Store left out, every other source kept; KPT and O2D as the daily script; the store list;
retries; a day with a failed store is not cached. Run from the repo root: python3 tests/test_kpt_o2d_historical.py"""
import gzip
import os
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import pandas as pd  # noqa: E402
import kpt_o2d_historical as K  # noqa: E402


def item(cat, name):
    return {"categoryName": cat, "shortName": name}


def order(inv, branch, day, channel, placed, ready, delivered, items):
    return {"invoiceNumber": inv, "branchCode": branch, "invoiceDay": day, "Channel": channel,
            "invoiceDate": placed, "orderReadyTimestamp": ready, "modifiedDate": delivered, "items": items}


class Resp:
    def __init__(self, code, data=None):
        self.status_code = code
        self._data = data or {}

    def json(self):
        return self._data


class InStoreAndSources(unittest.TestCase):
    def test_in_store_is_left_out_and_every_other_source_is_kept(self):
        raw = pd.DataFrame([
            order("1", "B1", "2026-04-01", "Swiggy Frozen Bottle", "2026-04-01 12:00", "2026-04-01 12:14", "2026-04-01 12:40", [item("Shakes", "Belgian")]),
            order("2", "B1", "2026-04-01", "Zomato Boba Bar", "2026-04-01 12:00", "2026-04-01 12:15", "2026-04-01 12:50", [item("Shakes", "Mango")]),
            order("3", "B1", "2026-04-01", "In Store Frozen Bottle", "2026-04-01 13:00", "2026-04-01 13:10", "2026-04-01 13:10", [item("Shakes", "Belgian")]),
            order("4", "B1", "2026-04-01", "Ownly Madno", "2026-04-01 14:00", "2026-04-01 14:20", "2026-04-01 14:50", [item("Bakery", "Cookie")]),
            order("5", "B1", "2026-04-01", "Instore Madno", "2026-04-01 15:00", "2026-04-01 15:10", "2026-04-01 15:30", [item("Bakery", "Cookie")]),
            order("6", "B1", "2026-04-01", "Others", "2026-04-01 16:00", "2026-04-01 16:12", "2026-04-01 16:40", [item("Bakery", "Brownie")]),
        ])
        rows, excluded = K.process_day(raw, "2026-04-01")
        self.assertEqual(sorted(rows["invoiceNumber"].tolist()), ["1", "2", "4", "6"])
        self.assertEqual(excluded, 2, "the two In Store orders are counted as left out")

    def test_a_source_column_other_than_channel_is_checked_too(self):
        raw = pd.DataFrame([order("7", "B1", "2026-04-01", "Swiggy", "2026-04-01 12:00", "2026-04-01 12:10", "2026-04-01 12:30", [item("A", "B")])])
        raw["orderSource"] = "Dine In"
        rows, excluded = K.process_day(raw, "2026-04-01")
        self.assertEqual(len(rows), 0)
        self.assertEqual(excluded, 1)


class KptO2dAndItems(unittest.TestCase):
    def test_kpt_and_o2d_minutes_as_the_daily_script(self):
        raw = pd.DataFrame([
            order("1", "B1", "2026-04-01", "Swiggy Frozen Bottle", "2026-04-01 12:00", "2026-04-01 12:14", "2026-04-01 12:40", [item("A", "X")]),
            order("2", "B1", "2026-04-01", "Zomato Frozen Bottle", "2026-04-01 12:00", "2026-04-01 11:55", "2026-04-01 12:20", [item("A", "Y")]),
        ])
        rows, _ = K.process_day(raw, "2026-04-01")
        one = rows[rows["invoiceNumber"] == "1"].iloc[0]
        two = rows[rows["invoiceNumber"] == "2"].iloc[0]
        self.assertAlmostEqual(float(one["KPT (Mins)"]), 14.0)
        self.assertAlmostEqual(float(one["O2D (Mins)"]), 40.0)
        self.assertAlmostEqual(float(two["KPT (Mins)"]), 0.0, msg="ready before placed is clipped at 0, and kept")
        self.assertAlmostEqual(float(two["O2D (Mins)"]), 20.0)

    def test_one_row_per_item(self):
        raw = pd.DataFrame([order("9", "B1", "2026-04-01", "Swiggy Frozen Bottle", "2026-04-01 12:00", "2026-04-01 12:10", "2026-04-01 12:30",
                                  [item("Shakes", "Belgian"), item("Shakes", "Mango"), item("Bakery", "Cookie")])])
        rows, _ = K.process_day(raw, "2026-04-01")
        self.assertEqual(len(rows), 3)
        self.assertEqual(sorted(rows["item_shortName"].tolist()), ["Belgian", "Cookie", "Mango"])
        self.assertTrue((rows["invoiceNumber"] == "9").all())

    def test_rows_of_another_day_are_left_out(self):
        raw = pd.DataFrame([
            order("1", "B1", "2026-04-01", "Swiggy Frozen Bottle", "2026-04-01 12:00", "2026-04-01 12:10", "2026-04-01 12:30", [item("A", "X")]),
            order("2", "B1", "2026-03-31", "Swiggy Frozen Bottle", "2026-03-31 12:00", "2026-03-31 12:10", "2026-03-31 12:30", [item("A", "X")]),
        ])
        rows, _ = K.process_day(raw, "2026-04-01")
        self.assertEqual(rows["invoiceNumber"].tolist(), ["1"])


class StoreList(unittest.TestCase):
    def test_only_coco_stores_with_a_code_are_kept(self):
        rows = [["Branch Code", "Store Name", "Ownership", "Region", "AM Name"],
                ["B1", "Yelahanka", "COCO", "KA", "Reazul"],
                ["B2", "Madno Franchise", "FOFO", "KA", "Akash"],
                ["", "No Code", "COCO", "KA", "Akash"],
                ["B3", "Nagavara", "coco ", "TN", "Reazul"]]
        stores = K.coco_branches(rows)
        self.assertEqual(stores["branchCode"].tolist(), ["B1", "B3"])
        self.assertEqual(list(stores.columns), ["branchCode", "Store Name", "Region", "AM Name"])

    def test_missing_ownership_column_stops(self):
        with self.assertRaises(ValueError):
            K.coco_branches([["Branch Code", "Store Name", "Region", "AM Name"], ["B1", "Y", "KA", "R"]])


class FetchRetries(unittest.TestCase):
    def test_a_503_is_retried_after_a_wait(self):
        calls, waits = [], []

        def get(url, headers=None, params=None, timeout=None):
            calls.append(1)
            if len(calls) == 1:
                return Resp(503)
            return Resp(200, {"data": [{"invoiceNumber": "9", "branchCode": "B1", "invoiceDay": "2026-04-01"}]})

        df = K.fetch_branch_day("B1", "2026-04-01", get=get, make_headers=lambda: {}, sleep=waits.append)
        self.assertEqual(len(calls), 2)
        self.assertEqual(waits, [2])
        self.assertEqual(len(df), 1)

    def test_a_401_is_not_retried(self):
        calls = []

        def get(url, headers=None, params=None, timeout=None):
            calls.append(1)
            return Resp(401)

        with self.assertRaises(K.FetchError):
            K.fetch_branch_day("B1", "2026-04-01", get=get, make_headers=lambda: {}, sleep=lambda s: None)
        self.assertEqual(len(calls), 1)

    def test_a_failed_store_is_reported_and_the_others_are_kept(self):
        def get(url, headers=None, params=None, timeout=None):
            if params["branch"] == "B2":
                return Resp(401)
            return Resp(200, {"data": [{"invoiceNumber": "1", "branchCode": params["branch"], "invoiceDay": "2026-04-01",
                                        "Channel": "Swiggy Frozen Bottle", "invoiceDate": "2026-04-01 12:00",
                                        "orderReadyTimestamp": "2026-04-01 12:10", "modifiedDate": "2026-04-01 12:30", "items": []}]})

        raw, failures = K.fetch_day("2026-04-01", ["B1", "B2"], workers=2, get=get, make_headers=lambda: {}, sleep=lambda s: None)
        self.assertEqual(len(failures), 1)
        self.assertIn("B2", failures[0])
        self.assertEqual(raw["branchCode"].tolist(), ["B1"])


class DayCache(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def test_a_cached_day_is_not_fetched_again(self):
        raw = pd.DataFrame([order("1", "B1", "2026-04-02", "Swiggy Frozen Bottle", "2026-04-02 12:00", "2026-04-02 12:10", "2026-04-02 12:30", [item("A", "X")])])
        rows, _ = K.process_day(raw, "2026-04-02")
        K.write_csv_gz(rows, os.path.join(self.tmp, "2026-04-02.csv.gz"))

        def never(*a, **k):
            raise AssertionError("the API must not be called for a cached day")

        got, failures, cached, _ = K.load_or_fetch_day("2026-04-02", ["B1"], self.tmp, get=never, make_headers=lambda: {}, sleep=lambda s: None)
        self.assertTrue(cached)
        self.assertEqual(failures, [])
        self.assertEqual(got["invoiceNumber"].tolist(), ["1"])

    def test_a_day_with_a_failed_store_is_not_cached(self):
        def get(url, headers=None, params=None, timeout=None):
            return Resp(401)

        rows, failures, cached, _ = K.load_or_fetch_day("2026-04-03", ["B1"], self.tmp, get=get, make_headers=lambda: {}, sleep=lambda s: None)
        self.assertFalse(cached)
        self.assertEqual(len(failures), 1)
        self.assertFalse(os.path.exists(os.path.join(self.tmp, "2026-04-03.csv.gz")), "a failed day must be fetched again next time")

    def test_the_file_is_the_same_bytes_for_the_same_rows(self):
        raw = pd.DataFrame([order("1", "B1", "2026-04-01", "Swiggy Frozen Bottle", "2026-04-01 12:00", "2026-04-01 12:10", "2026-04-01 12:30", [item("A", "X")])])
        rows, _ = K.process_day(raw, "2026-04-01")
        a, b = os.path.join(self.tmp, "a.csv.gz"), os.path.join(self.tmp, "b.csv.gz")
        K.write_csv_gz(rows, a)
        K.write_csv_gz(rows, b)
        with open(a, "rb") as fa, open(b, "rb") as fb:
            self.assertEqual(fa.read(), fb.read())
        self.assertTrue(gzip.open(a, "rt").read().startswith("invoiceDay,branchCode,Channel,invoiceNumber"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
