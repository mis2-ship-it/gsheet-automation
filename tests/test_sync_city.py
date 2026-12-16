"""sync_city.py: the city next to each store, read from the Region_Help_Sheet layout (Branch in H, City in I).
Run from the repo root: python3 tests/test_sync_city.py"""
import os
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import sync_city as S  # noqa: E402

HEADER = ["Branch", "Region", "Store Type", "Channel", "Source Group", "Brand", "", "Branch", "City"]


def row(branch, city, region="KA", typ="COCO", channel=""):
    return [branch, region, typ, channel, "", "", "", branch, city]


class CityPairs(unittest.TestCase):
    def test_store_and_city_from_the_city_block(self):
        rows = [HEADER, row("Koramangala", "Bengaluru"), row("Lokhandwala", "Mumbai", "MH"), row("Race Course Road", "Coimbatore", "TN")]
        df, conflicts = S.city_pairs(rows)
        self.assertEqual(df.to_dict("records"), [
            {"Store Name": "Koramangala", "City": "Bengaluru"},
            {"Store Name": "Lokhandwala", "City": "Mumbai"},
            {"Store Name": "Race Course Road", "City": "Coimbatore"}])
        self.assertEqual(conflicts, [])

    def test_blank_rows_are_skipped_and_the_first_city_is_kept(self):
        rows = [HEADER, row("Koramangala", "Bengaluru"), row("Koramangala", "Bengaluru"),
                ["X", "KA", "COCO", "", "", "", "", "", "Chennai"],          # no branch in the city block
                row("Lokhandwala", "Mumbai"), row("Lokhandwala", "Pune")]    # listed twice with two cities
        df, conflicts = S.city_pairs(rows)
        self.assertEqual(df["Store Name"].tolist(), ["Koramangala", "Lokhandwala"])
        self.assertEqual(df.loc[df["Store Name"] == "Lokhandwala", "City"].iloc[0], "Mumbai")
        self.assertEqual(conflicts, ["Lokhandwala"])

    def test_a_sheet_without_a_city_column_stops(self):
        with self.assertRaises(ValueError):
            S.city_pairs([["Branch", "Region"], ["Koramangala", "KA"]])

    def test_an_empty_tab_stops(self):
        with self.assertRaises(ValueError):
            S.city_pairs([])


if __name__ == "__main__":
    unittest.main(verbosity=2)
