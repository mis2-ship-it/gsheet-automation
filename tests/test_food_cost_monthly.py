"""Checks for the monthly food cost: the file names, the Drive listing (with a stub for the Drive calls), the monthly build,
and the sales joined from the history. Run from the folder that holds the scripts: python tests/test_food_cost_monthly.py"""
import gzip
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
import build_food_cost_monthly as bfc  # noqa: E402
import sync_food_cost as sfc  # noqa: E402

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "Oct_26.xlsx"


class Names(unittest.TestCase):
    def test_month_from_the_file_names(self):
        self.assertEqual(sfc.month_of_name("Nov 26.xlsx"), "2026-11")
        self.assertEqual(sfc.month_of_name("June 26.xlsx"), "2026-06")
        self.assertEqual(sfc.month_of_name("Oct_26.xlsx"), "2026-10")
        self.assertIsNone(sfc.month_of_name("Sales Data"))
        self.assertIsNone(sfc.month_of_name("Foo 26.xlsx"))
        self.assertEqual(bfc.month_of_file("food_cost/Sep 26.xlsx"), "2026-09")


class NameForms(unittest.TestCase):
    def test_the_builder_reads_the_name_the_sync_saves(self):
        for month in ["2026-11", "2026-05", "2026-12"]:
            self.assertEqual(bfc.month_of_file(sfc.local_name(month)), month)

    def test_both_name_forms_are_read(self):
        self.assertEqual(bfc.month_of_file("2026-10.xlsx"), "2026-10")
        self.assertEqual(bfc.month_of_file("Oct 26.xlsx"), "2026-10")
        self.assertEqual(bfc.month_of_file("June 26.xlsx"), "2026-06")
        self.assertIsNone(bfc.month_of_file("2026-13.xlsx"))
        self.assertIsNone(bfc.month_of_file("Sales Data"))


class DriveListing(unittest.TestCase):
    def test_all_pages_are_read_and_the_newest_copy_of_a_month_wins(self):
        pages = {None: {"files": [{"id": "1", "name": "Nov 26.xlsx", "modifiedTime": "2026-12-01T10:00:00Z"},
                                  {"id": "9", "name": "Sales Data", "modifiedTime": "2026-12-01T09:00:00Z"}],
                        "nextPageToken": "p2"},
                 "p2": {"files": [{"id": "2", "name": "Nov 26.xlsx", "modifiedTime": "2026-12-02T10:00:00Z"},
                                  {"id": "3", "name": "May 26.xlsx", "modifiedTime": "2026-06-01T10:00:00Z"}]}}
        calls = []

        def get(url, params):
            calls.append(params.get("pageToken"))
            return pages[params.get("pageToken")]

        files = sfc.list_folder(get, "FOLDER")
        self.assertEqual(calls, [None, "p2"])
        picks = sfc.monthly_files(files)
        self.assertEqual([(f["id"], m) for f, m in picks], [("3", "2026-05"), ("2", "2026-11")])


class Build(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.folder = self.tmp / "food_cost"
        self.folder.mkdir()
        shutil.copy(FIXTURE, self.folder / "Oct 26.xlsx")
        (self.folder / "readme.txt").write_text("not a food cost file")
        self.history = self.tmp / "history.csv"
        # Kalyan's October sales in both date formats (5 Oct as ISO, 20 Oct as day first), and a November row that must be left out
        pd.DataFrame({"Branch": ["Kalyan", "Kalyan", "Kalyan", "Vellore"],
                      "Date": ["2026-10-05", "20-10-2026", "2026-11-02", "2026-10-05"],
                      "Net Sales": [300000.0, 325538.23, 100000.0, 50000.0]}).to_csv(self.history, index=False)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_one_month_with_the_sales_of_that_month(self):
        data = bfc.build(str(self.folder), str(self.history), 35.0)
        self.assertEqual(list(data["months"].keys()), ["2026-10"])
        stores = {s["name"].lower(): s for s in data["months"]["2026-10"]["stores"]}
        kalyan = stores["kalyan"]
        self.assertAlmostEqual(kalyan["sales"], 625538.23, places=2)
        self.assertAlmostEqual(kalyan["actual"], 215732.47, places=2)
        self.assertAlmostEqual(kalyan["ideal"], 198719.35, places=2)
        self.assertAlmostEqual(kalyan["variance"], 17013.12, places=2)
        self.assertIsNone(stores.get("ghost"))

    def test_a_store_with_no_sales_in_the_month_has_no_sales(self):
        data = bfc.build(str(self.folder), str(self.history), 35.0)
        stores = {s["name"].lower(): s for s in data["months"]["2026-10"]["stores"]}
        others = [s for k, s in stores.items() if k != "kalyan"]
        self.assertTrue(any(s["sales"] is None for s in others))

    def test_a_file_saved_by_the_sync_is_built(self):
        folder = self.tmp / "synced"
        folder.mkdir()
        shutil.copy(FIXTURE, folder / sfc.local_name("2026-10"))
        data = bfc.build(str(folder), str(self.history), 35.0)
        self.assertEqual(list(data["months"].keys()), ["2026-10"])

    def test_an_empty_folder_writes_nothing_and_says_what_it_found(self):
        empty = self.tmp / "empty"
        empty.mkdir()
        out = self.tmp / "out.json.gz"
        self.assertEqual(bfc.main(["--folder", str(empty), "--history", str(self.history), "--out", str(out)]), 1)
        self.assertFalse(out.exists())

    def test_a_missing_folder_writes_nothing(self):
        out = self.tmp / "out.json.gz"
        self.assertEqual(bfc.main(["--folder", str(self.tmp / "nope"), "--history", str(self.history), "--out", str(out)]), 1)
        self.assertFalse(out.exists())

    def test_the_file_is_written_as_gzip_json(self):
        out = self.tmp / "data" / "food_cost_monthly.json.gz"
        bfc.main(["--folder", str(self.folder), "--history", str(self.history), "--out", str(out)])
        with gzip.open(out, "rt", encoding="utf-8") as f:
            d = json.load(f)
        self.assertEqual(d["base"], 35.0)
        self.assertIn("2026-10", d["months"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
