"""The per-login food cost cut in build_groups: all stores (the file as it is), or only one login's stores (by store name),
with the months kept. Run from the repo root: python tests/test_build_groups_food.py"""
import gzip
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import build_groups as bg  # noqa: E402


def write(path, d):
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(d, f)


def read(path):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return json.load(f)


class FoodCostCut(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.src = self.tmp / "food_cost_monthly.json.gz"
        write(self.src, {"base": 35, "built": "t", "months": {
            "2026-10": {"stores": [{"name": "Alpha", "sales": 100000, "actual": 36000},
                                   {"name": "Beta", "sales": 50000, "actual": 20000}]},
            "2026-11": {"stores": [{"name": "Alpha", "sales": 110000, "actual": 40000},
                                   {"name": "Gamma", "sales": 60000, "actual": 15000}]}}})

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_all_stores_gets_the_file_as_it_is(self):
        out = self.tmp / "all" / "food_cost_monthly.json.gz"
        bg.food_cost_for_group(str(self.src), str(out), None)
        self.assertEqual(read(out), read(self.src))

    def test_a_store_login_gets_only_its_stores_in_every_month(self):
        out = self.tmp / "one" / "food_cost_monthly.json.gz"
        bg.food_cost_for_group(str(self.src), str(out), ["Alpha"])
        d = read(out)
        self.assertEqual(sorted(d["months"]), ["2026-10", "2026-11"])
        self.assertEqual([s["name"] for s in d["months"]["2026-10"]["stores"]], ["Alpha"])
        self.assertEqual([s["name"] for s in d["months"]["2026-11"]["stores"]], ["Alpha"])
        self.assertEqual(d["base"], 35)

    def test_a_login_with_no_stores_in_the_file_gets_empty_months(self):
        out = self.tmp / "none" / "food_cost_monthly.json.gz"
        bg.food_cost_for_group(str(self.src), str(out), ["Delta"])
        d = read(out)
        self.assertEqual(d["months"]["2026-11"]["stores"], [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
