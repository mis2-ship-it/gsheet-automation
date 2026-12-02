"""Checks for the sales date fix in build_site.py. Run from the folder that holds build_site.py; needs the history copy."""
import sys, unittest, warnings
warnings.filterwarnings("ignore")
import pandas as pd
sys.path.insert(0, ".")
import build_site as bs

HIST = "/tmp/hist.csv.gz"


class DateParse(unittest.TestCase):
    def test_both_formats(self):
        s = pd.Series(["2026-10-31", "01-11-2026", "13-11-2026", "30-11-2026", "2025-01-01"])
        self.assertEqual(bs.parse_sales_dates(s).dt.strftime("%Y-%m-%d").tolist(),
                         ["2026-10-31", "2026-11-01", "2026-11-13", "2026-11-30", "2025-01-01"])

    def test_unreadable_is_left_out_not_a_crash(self):
        out = bs.parse_sales_dates(pd.Series(["2026-11-13", "not a date", None]))
        self.assertEqual(int(out.notna().sum()), 1)


class CleanOnRealHistory(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.raw = pd.read_csv(HIST, compression="gzip", low_memory=False, dtype={"Date": str})
        cls.clean = bs.clean_sales(cls.raw)
        # the same rows, filtered the way clean_sales filters them, straight from the raw text
        keep = cls.raw.dropna(subset=["Brand Name", "Source"])
        keep = keep[keep["Brand Name"].astype(str).str.strip().isin(bs.BRAND_ORDER)]
        cls.keep = keep
        cls.raw_nov26_dmy = keep[keep["Date"].str.match(r"^\d{2}-11-2026$")]
        cls.raw_jan26_iso = keep[keep["Date"].str.match(r"^2026-01-\d{2}$")]

    def test_clean_sales_runs_on_the_history(self):
        self.assertGreater(len(self.clean), 1_000_000)
        self.assertFalse(self.clean["Date"].isna().any())

    def test_november_2026_comes_from_the_day_first_rows(self):
        nov = self.clean[(self.clean["Date"] >= "2026-11-01") & (self.clean["Date"] <= "2026-11-30")]
        self.assertEqual(len(nov), len(self.raw_nov26_dmy))
        self.assertEqual(nov["Date"].min().strftime("%Y-%m-%d"), "2026-11-01")
        self.assertEqual(nov["Date"].max().strftime("%Y-%m-%d"), "2026-11-30")
        self.assertAlmostEqual(nov["Net Sales"].sum(),
                               pd.to_numeric(self.raw_nov26_dmy["Net Sales"]).sum(), places=2)

    def test_january_2026_is_only_january(self):
        jan = self.clean[(self.clean["Date"] >= "2026-01-01") & (self.clean["Date"] <= "2026-01-31")]
        self.assertEqual(len(jan), len(self.raw_jan26_iso))

    def test_new_feed_from_13_nov_does_not_double_count(self):
        # the merge in build_site.main: history before the new feed, then the new feed from 13 Nov
        feed = self.clean[(self.clean["Date"] >= "2026-11-13") & (self.clean["Date"] <= "2026-11-30")]
        cut = feed["Date"].min()
        merged = pd.concat([self.clean[self.clean["Date"] < cut], feed], ignore_index=True)
        nov = merged[(merged["Date"] >= "2026-11-01") & (merged["Date"] <= "2026-11-30")]
        full = self.clean[(self.clean["Date"] >= "2026-11-01") & (self.clean["Date"] <= "2026-11-30")]
        self.assertEqual(len(nov), len(full))
        self.assertAlmostEqual(nov["Net Sales"].sum(), full["Net Sales"].sum(), places=2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
