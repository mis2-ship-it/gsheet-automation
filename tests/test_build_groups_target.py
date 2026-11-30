"""The TGT file cut per login. Run from the repo root: python tests/test_build_groups_target.py"""
import gzip, os, sys, tempfile
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE) if os.path.basename(HERE) == "tests" else HERE
sys.path.insert(0, ROOT)
import pandas as pd
import build_groups as bg
import build_target as bt

PASS = FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    PASS, FAIL = (PASS + 1, FAIL) if cond else (PASS, FAIL + 1)
    print(("PASS " if cond else "FAIL ") + name + (f"  [{extra}]" if extra else ""))


work = tempfile.mkdtemp()
src = os.path.join(work, "target.csv.gz")
rows = pd.DataFrame([
    {c: 0 for c in bt.TARGET_COLS} | {"Month": "2026-10", "Store": "Madno Koramangala", "Target": 300000, "Achieved": 232130},
    {c: 0 for c in bt.TARGET_COLS} | {"Month": "2026-10", "Store": "Other Store", "Target": 642000, "Achieved": 566204},
])
bt.write_target(rows, src)
out_all = os.path.join(work, "all", "target.csv.gz")
bg.target_for_group(src, out_all, None)
a = pd.read_csv(out_all, compression="gzip")
check("the all-stores login gets every store-month", len(a) == 2 and list(a.columns) == bt.TARGET_COLS)
out_lim = os.path.join(work, "lim", "target.csv.gz")
bg.target_for_group(src, out_lim, [bg.clean("Madno Koramangala")])
l = pd.read_csv(out_lim, compression="gzip")
check("a store-limited login gets only its stores' months", len(l) == 1 and l["Store"].iloc[0] == "Madno Koramangala")
out_again = os.path.join(work, "again", "target.csv.gz")
bg.target_for_group(src, out_again, [bg.clean("Madno Koramangala")])
check("the same data gives the same bytes for a login", open(out_lim, "rb").read() == open(out_again, "rb").read())
print(f"{PASS} passed, {FAIL} failed")
sys.exit(1 if FAIL else 0)
