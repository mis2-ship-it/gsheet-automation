"""sync_ratings.py: customer text repaired from the encoding fault; other text left as it is; dates read as each sheet
writes them. Run from the repo root: python3 tests/test_sync_ratings_text.py"""
import os
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd  # noqa: E402
import sync_ratings as R  # noqa: E402

GOOGLE_HEAD = ["Location Name", "Location ID", "Locality", "City", "State", "area", "Name", "Rating", "Review",
               "Date and Time", "Date", "Month", "Store Name", "Store Type", "Region", "Week"]
SWIGGY_HEAD = ["Date", "Store Name", "Brand Name", "Store Type", "Region", "Orders Count", "Rated  Orders", "Avg. Rating",
               "Comments Group", "Item Name", "Category Name", "Customer Comments"]


class FixText(unittest.TestCase):
    def test_encoding_fault_is_repaired(self):
        self.assertEqual(R.fix_text("Good \u00f0\u0178\u017d\u2030"), "Good \U0001F389")
        self.assertEqual(R.fix_text("Great \u00e2\u20ac\u2122s taste"), "Great \u2019s taste")
        self.assertEqual(R.fix_text("Tasty \u00e2\u20ac\u201d 10/10"), "Tasty \u2014 10/10")

    def test_other_text_is_left_as_it_is(self):
        for s in ["Plain text, no emoji", "Caf\u00e9", "Good \U0001F389", "\u00d6zg\u00fcr", ""]:
            self.assertEqual(R.fix_text(s), s)


class ParseReviews(unittest.TestCase):
    def test_google_row_has_the_right_date_store_and_clean_review(self):
        values = [GOOGLE_HEAD, ["Frozen Bottle", "fb1", "Kakkanad", "Ernakulam", "Kerala", "", "Sreedev R", "1",
                                "The overall experience was quite subpar.", "07-01-2025 2:48", "01-07-2025", "Jul-25",
                                "Kakkanad", "COCO", "Kerela", "WK - 27"],
                  ["Frozen Bottle", "fb2", "Kundalahalli", "Bengaluru", "Karnataka", "", "Sarada Nayak", "5",
                   "Good \u00f0\u0178\u017d\u2030", "07-01-2025 11:2", "01-07-2025", "Jul-25", "AECS Layout", "COCO", "KA", "WK - 27"]]
        out = R.parse_platform("Google", values, 1)
        self.assertEqual(out["Date"].tolist(), ["2025-07-01", "2025-07-01"], "the Date column is day-first")
        self.assertEqual(out["Store Name"].tolist(), ["Kakkanad", "AECS Layout"])
        self.assertEqual(out["Review Text"].tolist(), ["The overall experience was quite subpar.", "Good \U0001F389"])
        self.assertEqual(out["Rated Orders"].tolist(), [1, 1])

    def test_swiggy_row_keeps_its_month_first_date_and_comments(self):
        values = [SWIGGY_HEAD, ["10-11-2026", "Koramangala", "Frozen Bottle", "COCO", "KA", "12", "10", "4.5",
                                "Packaging", "Belgian Shake", "Shakes", "Good, but \u00e2\u20ac\u201c late"]]
        out = R.parse_platform("Swiggy", values, 1)
        self.assertEqual(out["Date"].tolist(), ["2026-10-11"], "Swiggy dates are month-first: 10-11-2026 is 11 October")
        self.assertEqual(out["Item Name"].tolist(), ["Belgian Shake"])
        self.assertEqual(out["Category Name"].tolist(), ["Shakes"])
        self.assertEqual(out["Review Text"].tolist(), ["Good, but \u2013 late"])
        self.assertEqual(out["Rated Orders"].tolist(), [10.0])


if __name__ == "__main__":
    unittest.main(verbosity=2)
