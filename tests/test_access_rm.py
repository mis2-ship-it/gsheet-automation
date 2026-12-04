"""Region managers: their emails are read from the RM column (any row, store or not), they get all stores whatever their
store rows say, the AM and TM rows are unchanged, and a missing column gives nobody all stores. Run: python tests/test_access_rm.py"""
import csv
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import build_groups as bg  # noqa: E402
import sync_access as sa  # noqa: E402

VALUES = [
    ["Store Name", "AM Name", "AM Mail", "TM Mail", "RM Mail"],
    ["Kalyan", "Ravi", "ravi@frozenbottle.in", "", "Priya@FrozenBottle.in"],
    ["", "", "", "", "rm.south@frozenbottle.in; rm.north@frozenbottle.in"],   # a row with no store still counts
    ["Vellore", "Asha", "", "tm.v@frozenbottle.in", "priya@frozenbottle.in"],  # priya again: counted once
]


class RegionManagers(unittest.TestCase):
    def test_emails_come_from_the_rm_column_of_any_row_lower_cased_and_once(self):
        emails, col = sa.region_managers(VALUES)
        self.assertEqual(emails, ["priya@frozenbottle.in", "rm.north@frozenbottle.in", "rm.south@frozenbottle.in"])
        self.assertEqual(col, "RM Mail")

    def test_the_other_column_name_is_read_too(self):
        values = [["Store Name", "AM Mail", "TM Mail", "Region Manager Mail"], ["Kalyan", "", "", "rm@frozenbottle.in"]]
        self.assertEqual(sa.region_managers(values), (["rm@frozenbottle.in"], "Region Manager Mail"))

    def test_no_rm_column_gives_nobody(self):
        values = [["Store Name", "AM Mail", "TM Mail"], ["Kalyan", "ravi@frozenbottle.in", ""]]
        self.assertEqual(sa.region_managers(values), ([], None))

    def test_region_managers_are_not_store_rows(self):
        out = sa.parse(VALUES)
        self.assertNotIn("priya@frozenbottle.in", set(out["Email"]))
        self.assertIn("ravi@frozenbottle.in", set(out["Email"]))
        self.assertIn("tm.v@frozenbottle.in", set(out["Email"]))


class AccessMap(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_a_region_manager_gets_the_all_stores_token_even_when_listed_for_some_stores(self):
        emails = {"priya@frozenbottle.in": "store-token", "ravi@frozenbottle.in": "ravi-token"}
        given = bg.apply_region_managers(emails, ["priya@frozenbottle.in", "new.rm@frozenbottle.in"], "ALL")
        self.assertEqual(emails["priya@frozenbottle.in"], "ALL")
        self.assertEqual(emails["new.rm@frozenbottle.in"], "ALL")
        self.assertEqual(emails["ravi@frozenbottle.in"], "ravi-token")
        self.assertEqual(sorted(given), ["new.rm@frozenbottle.in", "priya@frozenbottle.in"])

    def test_the_file_is_read_in_lower_case_without_blanks(self):
        path = self.tmp / "region_managers.csv"
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["Email"])
            w.writerows([["Priya@FrozenBottle.in"], [""], ["not an email"], ["rm.north@frozenbottle.in"]])
        self.assertEqual(bg.region_manager_emails(str(path)), ["priya@frozenbottle.in", "rm.north@frozenbottle.in"])

    def test_no_file_or_an_empty_file_gives_nobody(self):
        empty = self.tmp / "empty.csv"
        empty.write_text("", encoding="utf-8")
        self.assertEqual(bg.region_manager_emails(str(self.tmp / "missing.csv")), [])
        self.assertEqual(bg.region_manager_emails(str(empty)), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
