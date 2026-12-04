"""The file names the food cost reads: the variants that name a month, the ones that do not, and a folder with a renamed
October file built end to end. Run from the package folder: python3 tests/test_food_names.py"""
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from food_names import month_of_file_name as month  # noqa: E402
import build_food_cost_monthly as bfc  # noqa: E402
import sync_food_cost as sfc  # noqa: E402

FIXTURE = ROOT / "tests" / "fixtures" / "Oct_26.xlsx"


class Names(unittest.TestCase):
    def test_the_names_that_name_a_month(self):
        cases = {"Nov 26.xlsx": "2026-11", "Oct_26.xlsx": "2026-10", "Oct-26.xlsx": "2026-10", "Oct 26 (1).xlsx": "2026-10",
                 "OCT 26.XLSX": "2026-10", "October 2026.xlsx": "2026-10", "2026-10.xlsx": "2026-10",
                 "Copy of Nov 26.xlsx": "2026-11", "June 26.xlsx": "2026-06", "food_cost/Sep 26.xlsx": "2026-09",
                 "Mar 2026.xlsx": "2026-03"}
        for name, want in cases.items():
            self.assertEqual(month(name), want, name)

    def test_the_names_that_do_not(self):
        for name in ["Sales Data", "Oct 26.csv", "Oct 2026 notes.xlsx", "2026-13.xlsx", "2026-00.xlsx",
                     "~$Nov 26.xlsx", "readme.txt", "Sales 26.xlsx", ""]:
            self.assertIsNone(month(name), name)

    def test_the_sync_and_the_builder_agree(self):
        for m in ["2026-11", "2026-05", "2026-12"]:
            self.assertEqual(month(sfc.local_name(m)), m)
            self.assertEqual(bfc.month_of_file(sfc.local_name(m)), m)


class FolderEndToEnd(unittest.TestCase):
    def test_a_renamed_october_file_is_built(self):
        tmp = Path(tempfile.mkdtemp())
        try:
            folder = tmp / "food_cost"
            folder.mkdir()
            shutil.copy(FIXTURE, folder / "Oct_26.xlsx")
            shutil.copy(FIXTURE, folder / "Copy of Nov 26.xlsx")
            (folder / "Sales Data").write_text("not a file we read")
            history = tmp / "history.csv"
            pd.DataFrame({"Branch": ["Kalyan"], "Date": ["2026-10-05"], "Net Sales": [625538.23]}).to_csv(history, index=False)
            data = bfc.build(str(folder), str(history), 35.0)
            self.assertEqual(sorted(data["months"].keys()), ["2026-10", "2026-11"])
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
