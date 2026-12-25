"""build_site.py: a blank store cell no longer breaks the store list (sorted() of NaN and text). Run: python3 tests/test_store_names.py"""
import ast, math, os, unittest
import pandas as pd

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "build_site.py")
tree = ast.parse(open(SRC, encoding="utf-8").read())
fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "clean_store_names")
ns = {"pd": pd}
exec(compile(ast.Module(body=[fn], type_ignores=[]), SRC, "exec"), ns)
clean_store_names = ns["clean_store_names"]


class StoreNames(unittest.TestCase):
    def test_the_original_failure_is_reproduced(self):
        names = {"Koramangala", float("nan")}
        with self.assertRaises(TypeError):
            sorted(names)

    def test_blank_and_missing_cells_become_unassigned(self):
        s = pd.Series(["Koramangala", None, float("nan"), "  ", "nan", "Virar"])
        out = clean_store_names(s, "sales")
        self.assertEqual(list(out), ["Koramangala", "Unassigned", "Unassigned", "Unassigned", "Unassigned", "Virar"])
        self.assertTrue(all(isinstance(v, str) for v in out))
        self.assertEqual(sorted(set(out)), ["Koramangala", "Unassigned", "Virar"])

    def test_clean_names_are_kept_as_they_are(self):
        s = pd.Series(["Hyderabad Warehouse", " Virar ", "Mulund west"])
        self.assertEqual(list(clean_store_names(s, "ratings")), ["Hyderabad Warehouse", "Virar", "Mulund west"])

    def test_the_store_block_now_runs_with_blank_branches(self):
        # the same steps as build_site.py: the store names from sales, hourly and ratings, then the store list
        sales = pd.DataFrame({"Branch": ["Koramangala", None, "Virar"], "Store Type": ["COCO", "Unmapped", "FOFO"],
                              "Region": ["KA", "Unmapped", "MH"], "Date": pd.to_datetime(["2026-12-01", "2026-12-02", "2026-12-03"])})
        hourly = pd.DataFrame({"Branch": [float("nan"), "Virar"]})
        ratings = pd.DataFrame({"Store Name": ["Koramangala", None]})
        sales["Store"] = clean_store_names(sales["Branch"], "sales")
        hourly["Store"] = clean_store_names(hourly["Branch"], "hourly")
        ratings["Store Name"] = clean_store_names(ratings["Store Name"], "ratings")
        known = sales[sales["Store Type"] != "Unmapped"].sort_values("Date").groupby("Store").last()
        names = set(sales["Store"]) | set(hourly["Store"]) | set(ratings["Store Name"])
        store_attr = {n: ((known.loc[n, "Store Type"], known.loc[n, "Region"]) if n in known.index else ("Unmapped", "Unmapped"))
                      for n in names}
        stores = sorted(store_attr)
        self.assertEqual(stores, ["Koramangala", "Unassigned", "Virar"])
        self.assertEqual(len(sales), 3, "no sales row is dropped; the blank one is kept under Unassigned")


if __name__ == "__main__":
    unittest.main(verbosity=2)
