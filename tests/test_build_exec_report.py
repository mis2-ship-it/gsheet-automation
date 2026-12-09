"""The executive report: the yesterday and month-to-date numbers, the driver split, the cancellation reasons, the ratings (one day
behind), the KPT and O2D, the RCA sentences, the mail and the dashboard data. Every expected figure is worked out by hand from the
fixture below. Run from the repo root: python3 tests/test_build_exec_report.py"""
import sys
sys.dont_write_bytecode = True   # no __pycache__ folder next to the scripts
import gzip
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import build_exec_report as B  # noqa: E402

Y = B.day_of("2026-11-20")          # yesterday
LW, DOD = Y - 7, Y - 1              # 13 Nov, 19 Nov
NOV2, OCT5 = B.day_of("2026-11-02"), B.day_of("2026-10-05")
R_NOW, R_LW = B.day_of("2026-11-19"), B.day_of("2026-11-12")


def row(d, st, b, t, r, s, net, gross, disc, orders):
    return [d, st, b, t, r, s, 0, net * 100, gross * 100, disc * 100, orders]   # money in paise, as the store files have it


STORES = {
    0: [[Y, 0, 0, 0, 0, 0, 9000, 9900, 900, 10], [LW, 0, 0, 0, 0, 0, 12000, 13000, 1000, 12],
        [DOD, 0, 0, 0, 0, 0, 9000, 9900, 900, 9], [NOV2, 0, 0, 0, 0, 0, 20000, 22000, 2000, 20],
        [OCT5, 0, 0, 0, 0, 0, 90000, 99000, 9000, 90]],                                    # Alpha
    1: [[Y, 1, 1, 1, 0, 1, 4000, 4400, 400, 4], [LW, 1, 1, 1, 0, 1, 6000, 6600, 600, 6],
        [DOD, 1, 1, 1, 0, 1, 4000, 4400, 400, 4]],                                         # Beta
    2: [[LW, 2, 0, 0, 1, 1, 8000, 8800, 800, 8], [DOD, 2, 0, 0, 1, 1, 5000, 5500, 500, 5]],  # Gamma (no sales yesterday)
}
STORES = {k: [row(*x) for x in v] for k, v in STORES.items()}   # the store file layout, with money in paise
MANIFEST = {"stores": [{"i": 0, "name": "Alpha", "a": 0, "region": "KA", "type": "COCO"},
                       {"i": 1, "name": "Beta", "a": 0, "region": "KA", "type": "FOFO"},
                       {"i": 2, "name": "Gamma", "a": 0, "region": "TN", "type": "COCO"}],
            "brands": ["Frozen Bottle", "Madno"], "regions": ["KA", "TN"], "types": ["COCO", "FOFO"],
            "sources": ["In Store", "Swiggy"], "ams": ["Reazul"], "last_day": Y}
CANCELS = ([("2026-11-20", "Gamma", "Closed in hours", "Yes")] * 4 + [("2026-11-20", "Alpha", "Others", "No")]
           + [("2026-11-13", "Alpha", "Item OOS", "Yes")] * 2 + [("2026-11-13", "Gamma", "Others", "No")])
RATINGS = [("2026-11-19", "Swiggy", "Beta", "1", "5", "", "Mango Sundae"), ("2026-11-19", "Swiggy", "Beta", "1", "5", "", "Mango Sundae"),
           ("2026-11-19", "Zomato", "Beta", "1", "2", "Quantity Issue", "Shake"), ("2026-11-19", "Swiggy", "Beta", "1", "1", "Quantity Issue", "Shake"),
           ("2026-11-19", "Google", "Beta", "1", "1", "Quantity Issue", "Shake"),          # Google: left out
           ("2026-11-19", "Swiggy", "Beta", "0", "", "", "Mango Sundae"),                  # not rated: left out
           ("2026-11-12", "Swiggy", "Beta", "1", "5", "", "Mango Sundae"), ("2026-11-12", "Swiggy", "Beta", "1", "5", "", "Mango Sundae"),
           ("2026-11-12", "Swiggy", "Beta", "1", "4", "", "Mango Sundae"), ("2026-11-12", "Swiggy", "Beta", "1", "4", "", "Mango Sundae")]
KPT = [("2026-11-20", 10, 25), ("2026-11-20", 14, 35), ("2026-11-20", 16, 40), ("2026-11-13", 8, 20), ("2026-11-13", 9, 22)]


class DateFormats(unittest.TestCase):
    def test_day_and_month_first_dates_are_read(self):
        self.assertEqual(B.day_of("2026-11-20"), Y)
        self.assertEqual(B.day_of("20-11-2026"), Y)
        self.assertEqual(B.day_of("20/11/2026"), Y)
        self.assertEqual(B.day_of("2026-11-20 10:30:00"), Y)
        with self.assertRaises(ValueError):
            B.day_of("not a date")

    def test_a_cancel_row_with_a_bad_date_is_left_out_not_fatal(self):
        import csv
        tmp = Path(tempfile.mkdtemp())
        try:
            path = tmp / "cancel.csv"
            with open(path, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(["Date", "Branch", "Bucket", "Listed"])
                w.writerow(["20-11-2026", "Gamma", "Closed in hours", "Yes"])
                w.writerow(["bad", "Alpha", "Others", "No"])
            rows = B.load_cancels(str(path))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["d"], Y)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class Report(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp())
        data = cls.tmp / "data"
        (data / "stores").mkdir(parents=True)
        (data / "manifest.json").write_text(json.dumps(MANIFEST), encoding="utf-8")
        for i, rows in STORES.items():
            with gzip.open(data / "stores" / f"{i}.json.gz", "wt", encoding="utf-8") as f:
                json.dump({"rows": rows}, f)
        import csv
        with open(cls.tmp / "cancel.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["Date", "Branch", "Bucket", "Listed"])
            for date, store, bucket, listed in CANCELS:
                w.writerow([date, store, bucket, listed])
        with open(cls.tmp / "ratings.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["Date", "Platform", "Store Name", "Rated Orders", "Avg Rating", "Comments Group", "Item Name"])
            for date, plat, store, rated, avg, grp, item in RATINGS:
                w.writerow([date, plat, store, rated, avg, grp, item])
        with open(cls.tmp / "kpt.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["day", "kpt_min", "o2d_min"])
            for day, k, o in KPT:
                w.writerow([day, k, o])
        inp = B.load_inputs(str(data), str(cls.tmp / "cancel.csv"), str(cls.tmp / "ratings.csv"), str(cls.tmp / "kpt.csv"))
        cls.rep = B.build(inp["names"], inp["by_day"], Y, inp["cancels"], inp["ratings"], inp["kpt"])
        cls.inp = inp
        cls.text = " | ".join(x["text"] for x in cls.rep["rca"])

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_formats(self):
        self.assertEqual(B.inr(410000), "₹4,10,000")
        self.assertEqual(B.inr(-1234567), "−₹12,34,567")
        self.assertEqual(B.inr(None), "—")
        self.assertEqual(B.pct(-27.8), "−27.8%")
        self.assertEqual(B.pts(1.25), "+1.2 pts")

    def test_yesterday_and_the_comparisons(self):
        d = self.rep["day"]
        self.assertEqual(d["now"]["net"], 13000)
        self.assertEqual(d["lw"]["net"], 26000)
        self.assertEqual(d["dod"]["net"], 18000)
        self.assertAlmostEqual(d["vs_lw"], -50.0)
        self.assertAlmostEqual(d["vs_dod"], -27.78, places=1)
        self.assertEqual(int(d["now"]["orders"]), 14)
        self.assertAlmostEqual(d["disc_now"], 9.09, places=1)
        self.assertAlmostEqual(d["disc_lw"], 8.45, places=1)

    def test_volume_and_basket_add_up_to_the_change(self):
        d = self.rep["day"]
        self.assertAlmostEqual(d["volume"], -12000)
        self.assertAlmostEqual(d["basket"], -1000)
        self.assertAlmostEqual(d["volume"] + d["basket"], d["delta_lw"])
        self.assertEqual(d["delta_lw"], -13000)

    def test_stores_channels_brands_regions(self):
        d = self.rep["day"]
        self.assertEqual(d["stores"]["drags"][0]["name"], "Gamma")
        self.assertEqual(d["stores"]["drags"][0]["delta"], -8000)
        self.assertAlmostEqual(d["stores"]["drags"][0]["share"], 61.54, places=1)
        self.assertEqual(d["stores"]["lifts"], [])
        self.assertEqual(d["channels"][0][0]["name"], "Swiggy")          # the largest channel drop
        self.assertEqual(d["brands"][0][0]["name"], "Frozen Bottle")
        self.assertEqual(d["regions"][0][0]["name"], "TN")
        self.assertEqual([x["name"] for x in d["zero"]], ["Gamma"])     # sold last week, nothing yesterday
        self.assertEqual(d["drops"], [])                                # Gamma is a zero, not a drop; Alpha is -25%

    def test_cancellations(self):
        c = self.rep["cancels"]
        self.assertEqual(c["now"]["n"], 5)
        self.assertAlmostEqual(c["now"]["rate"], 26.3, places=1)        # 5 of 14 orders + 5 cancelled
        self.assertEqual(c["lw"]["n"], 3)
        self.assertAlmostEqual(c["lw"]["rate"], 10.3, places=1)
        self.assertEqual(c["now"]["buckets"].most_common(1)[0], ("Closed in hours", 4))
        self.assertIn("Restaurant closed (4 orders, +4 vs last week), most at Gamma (4).", self.text)

    def test_ratings_are_one_day_behind_and_left_out_rows_do_not_count(self):
        r = self.rep["ratings"]
        self.assertEqual(r["day"], R_NOW)                                # 19 Nov, the latest rated day before 20 Nov
        self.assertEqual(r["now"]["n"], 4)
        self.assertAlmostEqual(r["now"]["avg"], 3.25)
        self.assertAlmostEqual(r["now"]["bt"], 50.0)
        self.assertAlmostEqual(r["now"]["awe"], 50.0)
        self.assertAlmostEqual(r["lw"]["avg"], 4.5)
        self.assertEqual(r["now"]["groups"]["Quantity Issue"], 2)       # the Google row is not one of them
        self.assertEqual(r["now"]["negatives"].most_common(1)[0], (("Shake", "Beta"), 2))

    def test_kpt(self):
        k = self.rep["kpt"]
        self.assertAlmostEqual(k["now"]["kpt"], 13.33, places=2)
        self.assertAlmostEqual(k["now"]["over12"], 66.7, places=1)
        self.assertAlmostEqual(k["now"]["o2d"], 33.33, places=2)
        self.assertAlmostEqual(k["now"]["over30"], 66.7, places=1)
        self.assertAlmostEqual(k["lw"]["kpt"], 8.5)

    def test_month_to_date_against_last_month(self):
        m = self.rep["mtd"]
        self.assertEqual(m["days"], 20)
        self.assertEqual(m["now"]["net"], 77000)                        # 2, 13, 19 and 20 November
        self.assertEqual(m["lm_t"]["net"], 90000)                       # 1 to 20 October
        self.assertAlmostEqual(m["vs_lm"], -14.4, places=1)
        self.assertIsNone(m["vs_ly"])                                    # no November 2025 sales in the data
        self.assertEqual(int(m["now"]["orders"]), 78)
        self.assertEqual(m["stores"]["drags"][0]["name"], "Alpha")
        self.assertEqual(m["stores"]["drags"][0]["delta"], -40000)
        self.assertEqual(m["cancels"]["now"]["n"], 8)
        self.assertAlmostEqual(m["cancels"]["now"]["rate"], 9.3, places=1)

    def test_the_rca_sentences(self):
        for s in ["Net sales ₹13,000 on 20 Nov 2026, down: −50.0% vs last week (₹26,000) and −27.8% vs the day before (₹18,000).",
                  "Largest store drop: Gamma −₹8,000 (62% of the change).",
                  "No sales yesterday at Gamma, which had ₹8,000 last week: check for an outage or a closure.",
                  "Cancellations rose by 16.0 pts.",
                  "Ratings on 19 Nov 2026 (one day behind sales): average 3.25 from 4 rated orders (−1.25 vs 12 Nov 2026); "
                  "BT (1 and 2 stars) 50.0%, Awesome (5 stars) 50.0%.",
                  "Main complaint up: Quantity Issue (2 orders, +2 vs 12 Nov 2026).",
                  "KPT average 13.3 min (+4.8 vs last week); 66.7% of orders over 12 min. O2D average 33.3 min, 66.7% over 30 min.",
                  "Largest store gain: Beta ₹14,000 (offsets 108% of the change).",
                  "Month to date ₹77,000 over 20 days: −14.4% vs the same days last month (₹90,000); no last-year data for these days.",
                  "Largest store drop: Alpha −₹40,000 (308% of the change). It is more than the whole change; other stores offset part of it."]:
            self.assertIn(s, self.text, s)
        self.assertTrue(any("Quantity Issue" in a for a in self.rep["actions"]))
        self.assertTrue(any("Gamma" in a for a in self.rep["actions"]))

    def test_the_dashboard_data_keeps_its_fields(self):
        payload = B.dashboard_payload(self.inp["names"], self.inp["by_day"], Y, self.inp["cancels"], self.inp["ratings"])
        self.assertEqual(set(payload.keys()), {"Y", "day_label", "start", "windows", "stores", "brands", "regions", "types",
                                               "sources", "ams", "rows"})
        self.assertEqual(len(payload["rows"][0]), 8)                       # day, store, brand, source, net, orders, gross, discount

    def test_outputs_are_written_and_the_dashboard_has_its_data(self):
        out = self.tmp / "out"
        tpl = self.tmp / "tpl.html"
        tpl.write_text("<html><script>const DATA = /*__DATA__*/null;</script></html>", encoding="utf-8")
        payload = B.dashboard_payload(self.inp["names"], self.inp["by_day"], Y, self.inp["cancels"], self.inp["ratings"])
        self.assertEqual(payload["start"], OCT5 - 4)                    # from 1 October 2026
        yest = sum(r[4] for r in payload["rows"] if r[0] == Y)
        self.assertAlmostEqual(yest, 13000)
        html_out = B.dashboard_html(payload, str(tpl))
        self.assertNotIn("/*__DATA__*/null", html_out)
        self.assertIn('"day_label":"20 Nov 2026"', html_out)
        rc = B.main(["--data", str(self.tmp / "data"), "--cancel", str(self.tmp / "cancel.csv"), "--ratings", str(self.tmp / "ratings.csv"),
                     "--kpt", str(self.tmp / "kpt.csv"), "--out", str(out), "--template", str(tpl)])
        self.assertEqual(rc, 0)
        for name in ["exec-dashboard.html", "exec-mail.html", "exec-mail.txt", "report.json", "exec-summary.json.gz"]:
            self.assertTrue((out / name).exists(), name)
        mail = (out / "exec-mail.txt").read_text(encoding="utf-8")
        self.assertIn("ACTIONS", mail)
        self.assertIn("Net sales ₹13,000", mail)
        html_mail = (out / "exec-mail.html").read_text(encoding="utf-8")
        self.assertIn("Net sales (yesterday)", html_mail)
        self.assertNotIn("<script", html_mail)


if __name__ == "__main__":
    unittest.main(verbosity=2)
