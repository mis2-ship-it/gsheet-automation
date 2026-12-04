"""The rating feedback builder: the counts and averages of each month, the positive and negative sides, the complaint types,
the samples of what customers said, the platforms left out, and the missing columns. Run: python tests/test_ratings_items.py"""
import gzip
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import build_ratings_items as bri  # noqa: E402

ROWS = [
    # date, platform, rated, rating, comments group, item, category, review
    ["2026-11-03", "Swiggy", "1", "5", "", "Belgian Shake", "Shakes", "Loved it"],
    ["2026-11-04", "Swiggy", "1", "5", "", "Belgian Shake", "Shakes", "Thick and rich"],
    ["2026-11-05", "Zomato", "1", "4", "", "Belgian Shake", "Shakes", "Good"],
    ["2026-11-06", "Zomato", "1", "2", "Quantity Issue", "Belgian Shake", "Shakes", "Less quantity"],
    ["2026-11-07", "Swiggy", "1", "1", "Quantity Issue", "Cookie", "Bakery", "Very small"],
    ["2026-11-08", "Swiggy", "1", "2", "Wrong Item", "Cookie", "Bakery", "Got the wrong flavour"],
    ["2026-11-09", "Swiggy", "1", "3", "", "Cookie", "Bakery", "Okay"],
    ["2026-11-10", "Google", "1", "1", "Quantity Issue", "Cookie", "Bakery", "Google review (left out)"],
    ["2026-11-11", "Swiggy", "0", "", "", "Latte", "Coffee", "no rating given"],
    ["2026-10-05", "Swiggy", "1", "5", "", "Belgian Shake", "Shakes", "October"],
]
COLS = ["Date", "Platform", "Rated Orders", "Avg Rating", "Comments Group", "Item Name", "Category Name", "Review Text"]


class Feedback(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.csv = self.tmp / "ratings.csv"
        pd.DataFrame(ROWS, columns=COLS).to_csv(self.csv, index=False)
        self.data = bri.build(bri.read_ratings(str(self.csv)))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_months_and_the_platforms(self):
        self.assertEqual(list(self.data["months"].keys()), ["2026-10", "2026-11"])
        self.assertEqual(self.data["platforms"], ["Swiggy", "Zomato"])

    def test_the_google_rows_and_the_unrated_rows_are_left_out(self):
        items = {i["name"]: i for i in self.data["months"]["2026-11"]["items"]}
        self.assertNotIn("Latte", items)
        self.assertEqual(items["Cookie"]["rated"], 3)            # the Google row is not counted
        self.assertNotIn("Google review (left out)", items["Cookie"]["negative"] + items["Cookie"]["positive"])

    def test_a_product_counts_its_stars(self):
        b = {i["name"]: i for i in self.data["months"]["2026-11"]["items"]}["Belgian Shake"]
        self.assertEqual((b["rated"], b["pos"], b["neg"]), (4, 3, 1))     # 5, 5, 4 are positive; 2 is negative
        self.assertAlmostEqual(b["avg"], 4.0, places=2)                    # (5+5+4+2)/4
        self.assertEqual(b["category"], "Shakes")
        self.assertIn("Loved it", b["positive"])
        self.assertEqual(b["negative"], ["Less quantity"])

    def test_the_categories_are_sorted_by_rated_orders(self):
        cats = self.data["months"]["2026-11"]["categories"]
        self.assertEqual([c["name"] for c in cats], ["Shakes", "Bakery"])
        self.assertEqual((cats[0]["rated"], cats[0]["pos"], cats[0]["neg"]), (4, 3, 1))
        self.assertEqual((cats[1]["rated"], cats[1]["pos"], cats[1]["neg"]), (3, 0, 2))

    def test_the_complaints_count_the_orders_and_sample_what_customers_said(self):
        comp = {c["name"]: c for c in self.data["months"]["2026-11"]["complaints"]}
        self.assertEqual(comp["Quantity Issue"]["count"], 2)     # the Swiggy and Zomato rows (the Google one is left out)
        self.assertEqual(comp["Wrong Item"]["count"], 1)
        self.assertEqual(self.data["months"]["2026-11"]["complaints"][0]["name"], "Quantity Issue")
        self.assertIn("Very small", comp["Quantity Issue"]["sample"])

    def test_a_missing_column_stops_with_its_name(self):
        bad = self.tmp / "bad.csv"
        pd.DataFrame([["x"]], columns=["Date"]).to_csv(bad, index=False)
        with self.assertRaises(SystemExit) as c:
            bri.read_ratings(str(bad))
        self.assertIn("Platform", str(c.exception))

    def test_the_file_is_written_as_gzip_json(self):
        out = self.tmp / "data" / "ratings_items.json.gz"
        bri.main(["--ratings", str(self.csv), "--out", str(out)])
        with gzip.open(out, "rt", encoding="utf-8") as f:
            d = json.load(f)
        self.assertIn("2026-11", d["months"])


class ZeroNames(unittest.TestCase):
    def test_a_category_named_zero_is_unassigned(self):
        tmp = Path(tempfile.mkdtemp())
        try:
            csv = tmp / "ratings.csv"
            pd.DataFrame([["2026-11-03", "Swiggy", "1", "5", "", "Tiny", "0", "nice"],
                          ["2026-11-04", "Swiggy", "1", "2", "", "Tiny", "", "meh"]], columns=COLS).to_csv(csv, index=False)
            data = bri.build(bri.read_ratings(str(csv)))
            cats = [c["name"] for c in data["months"]["2026-11"]["categories"]]
            self.assertEqual(cats, ["Unassigned"])
            self.assertEqual(data["months"]["2026-11"]["items"][0]["category"], "Unassigned")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
