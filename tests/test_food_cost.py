"""Checks for food_cost.py. Run from the folder that holds food_cost.py: python tests/test_food_cost.py
The Kalyan check uses Oct_26.xlsx in the same folder (or set COST_FILE); it is skipped if the file is not there."""
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import food_cost as fc  # noqa: E402

COST_FILE = os.environ.get("COST_FILE", str(Path(__file__).resolve().parent.parent / "Oct_26.xlsx"))


def cost_frame(rows):
    df = pd.DataFrame(rows, columns=["Store Name", "Region"] + fc.COST_COLS)
    return df


class Arithmetic(unittest.TestCase):
    def setUp(self):
        self.cost = cost_frame([
            # Store A: two SKU rows that add up to one store
            ["Alpha", "KA", 200, 15, 6, 210, 10],
            ["Alpha", "KA", 100, 5, 4, 140, 40],
            # Store B: above the base (40%)
            ["Beta", "KA", 300, 20, 10, 400, 100],
            # Store C: no sales this month
            ["Gamma", "TN", 50, 0, 0, 55, 5],
        ])
        self.sales = pd.DataFrame({"key": ["alpha", "beta"], "Sales": [1000.0, 1000.0]})

    def test_store_totals_and_percentages(self):
        table = fc.build(self.cost, self.sales)
        a = table[table["Store"] == "Alpha"].iloc[0]
        self.assertEqual(a["Ideal Cost"], 300.0)
        self.assertEqual(a["Actual Cost"], 350.0)
        self.assertEqual(a["Ideal %"], 30.0)
        self.assertEqual(a["Audit %"], 2.0)
        self.assertEqual(a["Shrinkage %"], 1.0)
        self.assertEqual(a["Actual %"], 35.0)
        self.assertEqual(a["Variance %"], 5.0)

    def test_exactly_at_base_is_within_base(self):
        table = fc.build(self.cost, self.sales)
        self.assertEqual(table[table["Store"] == "Alpha"].iloc[0]["Status"], "Within base")

    def test_above_base_is_broken_with_the_excess(self):
        table = fc.build(self.cost, self.sales)
        b = table[table["Store"] == "Beta"].iloc[0]
        self.assertEqual(b["Status"], "Broke base")
        self.assertEqual(b["Actual %"], 40.0)
        self.assertAlmostEqual(b["Above base (pts)"], 5.0)
        self.assertAlmostEqual(b["Cost above base"], 400.0 - 350.0)

    def test_store_without_sales_has_no_percentages(self):
        table = fc.build(self.cost, self.sales)
        g = table[table["Store"] == "Gamma"].iloc[0]
        self.assertEqual(g["Status"], "No sales this month")
        self.assertTrue(pd.isna(g["Actual %"]))
        self.assertTrue(pd.isna(g["Cost above base"]))

    def test_unexplained_gap_is_shown(self):
        table = fc.build(self.cost, self.sales)
        a = table[table["Store"] == "Alpha"].iloc[0]
        self.assertEqual(a["Unexplained (Actual - Ideal - Audit - Shrinkage)"], 350 - 300 - 20 - 10)


class Matching(unittest.TestCase):
    def test_store_names_match_ignoring_case_and_spaces(self):
        cost = cost_frame([["Kalyan", "MH", 100, 0, 0, 100, 0]])
        sales = pd.DataFrame({"key": [fc.store_key("  KALYAN ")], "Sales": [500.0]})
        t = fc.build(cost, sales)
        self.assertEqual(t.iloc[0]["Sales"], 500.0)

    def test_sales_rows_for_one_store_are_added_up(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "sales.csv"
            pd.DataFrame({"Store Name": ["Kalyan", "kalyan "], "Net Sales": [300, 200]}).to_csv(p, index=False)
            s = fc.read_sales_file(p)
            self.assertEqual(float(s.iloc[0]["Sales"]), 500.0)


class Rollups(unittest.TestCase):
    def setUp(self):
        self.cost = cost_frame([
            ["Alpha", "KA", 300, 20, 10, 350, 50],
            ["Beta", "KA", 300, 20, 10, 400, 100],
            ["Gamma", "TN", 50, 0, 0, 55, 5],
        ])
        self.sales = pd.DataFrame({"key": ["alpha", "beta"], "Sales": [1000.0, 1000.0]})

    def test_region_totals_equal_the_stores(self):
        t = fc.build(self.cost, self.sales)
        r = fc.rollup(t, "Region")
        ka = r[r["Region"] == "KA"].iloc[0]
        self.assertEqual(ka["Actual Cost"], 750.0)
        self.assertEqual(ka["Sales"], 2000.0)
        self.assertEqual(ka["Actual %"], 37.5)
        self.assertEqual(int(ka["Stores broke base"]), 1)
        tn = r[r["Region"] == "TN"].iloc[0]
        self.assertEqual(tn["Sales"], 0)
        self.assertTrue(pd.isna(tn["Actual %"]))

    def test_area_managers_come_from_the_store_master(self):
        master = pd.DataFrame({"Store Name": ["Alpha", "Beta", "Gamma"], "Region": ["KA", "KA", "TN"],
                               "AM Name": ["Reazul", "Reazul", "Akash"]})
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "master.csv"
            master.to_csv(p, index=False)
            m = fc.read_store_master(p)
        t = fc.build(self.cost, self.sales, m)
        self.assertEqual(set(t["AM"]), {"Reazul", "Akash"})
        am = fc.rollup(t, "AM")
        reazul = am[am["AM"] == "Reazul"].iloc[0]
        self.assertEqual(reazul["Stores"], 2)
        self.assertEqual(reazul["Actual Cost"], 750.0)


class HistoryReader(unittest.TestCase):
    def test_both_date_formats_count_for_the_month(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "hist.csv"
            pd.DataFrame({
                "Branch": ["Kalyan", "Kalyan", "Kalyan", "Kalyan"],
                "Date": ["2026-10-05", "05-10-2026", "2026-11-01", "01-11-2026"],
                "Net Sales": [100, 200, 400, 800],
            }).to_csv(p, index=False)
            oct_ = fc.read_sales_history(p, "2026-10")
            nov = fc.read_sales_history(p, "2026-11")
        self.assertEqual(float(oct_.iloc[0]["Sales"]), 300.0)   # 5 Oct in both formats
        self.assertEqual(float(nov.iloc[0]["Sales"]), 1200.0)   # 1 Nov in both formats


class Kalyan(unittest.TestCase):
    """The screenshot's Kalyan figures, with the November net sales of the same store."""
    @classmethod
    def setUpClass(cls):
        if not Path(COST_FILE).exists():
            raise unittest.SkipTest(f"cost file not found: {COST_FILE}")
        cls.cost = fc.read_cost(COST_FILE)
        cls.sales = pd.DataFrame({"key": ["kalyan"], "Sales": [605609.98]})

    def test_screenshot_percentages(self):
        t = fc.build(self.cost, self.sales)
        k = t[t["Store"].str.lower() == "kalyan"].iloc[0]
        self.assertAlmostEqual(k["Ideal Cost"], 198719.35, places=2)
        self.assertAlmostEqual(k["Actual Cost"], 215732.47, places=2)
        self.assertEqual(round(k["Ideal %"], 2), 32.81)
        self.assertEqual(round(k["Audit %"], 2), 2.10)
        self.assertEqual(round(k["Shrinkage %"], 2), 0.13)
        self.assertEqual(round(k["Actual %"], 2), 35.62)
        self.assertEqual(round(k["Variance %"], 2), 2.81)
        self.assertEqual(k["Status"], "Broke base")
        self.assertAlmostEqual(k["Cost above base"], 215732.47 - 0.35 * 605609.98, places=1)

    def test_unexplained_gap_for_kalyan(self):
        t = fc.build(self.cost, self.sales)
        k = t[t["Store"].str.lower() == "kalyan"].iloc[0]
        self.assertAlmostEqual(k["Unexplained (Actual - Ideal - Audit - Shrinkage)"], 3533.47, places=1)


class Command(unittest.TestCase):
    def test_end_to_end_writes_the_sheets(self):
        import openpyxl
        with tempfile.TemporaryDirectory() as d:
            cost = Path(d) / "cost.csv"
            sales = Path(d) / "sales.csv"
            out = Path(d) / "out.xlsx"
            cost_frame([["Alpha", "KA", 300, 20, 10, 350, 50], ["Beta", "KA", 300, 20, 10, 400, 100]]).to_csv(cost, index=False)
            pd.DataFrame({"Store Name": ["Alpha", "Beta"], "Net Sales": [1000, 1000]}).to_csv(sales, index=False)
            res = subprocess.run([sys.executable, str(Path(__file__).resolve().parent.parent / "food_cost.py"),
                                  "--cost", str(cost), "--sales", str(sales), "--out", str(out)],
                                 capture_output=True, text=True)
            self.assertEqual(res.returncode, 0, res.stderr)
            names = openpyxl.load_workbook(out).sheetnames
        self.assertEqual(names, ["Stores", "Broke base", "Region", "AM", "Checks"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
