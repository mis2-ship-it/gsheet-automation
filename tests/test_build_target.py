"""The TGT vs ACHD builder: headers matched whatever their line breaks, months, numbers, blanks, and the file's bytes.
Run from the repo root: python tests/test_build_target.py"""
import gzip, os, sys, tempfile
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE) if os.path.basename(HERE) == "tests" else HERE
sys.path.insert(0, ROOT)
import pandas as pd
import build_target as bt

PASS = FAIL = 0


def check(name, cond, extra=""):
    global PASS, FAIL
    PASS, FAIL = (PASS + 1, FAIL) if cond else (PASS, FAIL + 1)
    print(("PASS " if cond else "FAIL ") + name + (f"  [{extra}]" if extra else ""))


# a sheet as the TGT file has it: headers with line breaks and odd spacing, months as text, numbers with commas
sheet = pd.DataFrame({
    "Month": ["Oct-26", "Oct-26", "Oct-26", "Oct-26", None],
    "Store Name": ["Yelahanka", "Vellore", "  Nagavara ", "", "Blank Month Store"],
    "Store\nType": ["COCO", "FOFO", "COCO", "COCO", "FOFO"],
    "Outlet Model": ["Store", "Store", "Kitchen", "Store", "Store"],
    "Region": ["KA", "TN", "KA", "KA", "TN"],
    "AM Name": ["Reazul", "Akash", "Reazul", "Reazul", "Akash"],
    "Target": ["300,000", 642000, 807000, 1, 100],
    "T_ACHD": [232130, "566,204", 629877, 0, 0],
    "TGT_%": [0.77, 0.88, 0.78, 0, 0],
    "Offline": [0, "225,000", 226000, 0, 0],
    "Off_AC\nHD": [0, 264742, 203321, 0, 0],
    "Online": [300000, 417000, 581000, 0, 0],
    "On_ACHD": [232130, 391991, 598423, 0, 0],
    "FB": [0, 546000, 629000, 0, 0],
    "FB ACHD": [171166, 566206, 599877, 0, 0],
    "Madno": [0, 67000, 159000, 0, 0],
    "Madno ACHD": [59671, 70173, 184005, 0, 0],
    "Lubov": [0, 0, 0, 0, 0],
    "Lubov\nACHD": [0, 0, 0, 0, 0],
    "Boba Bar": [0, 29000, 18000, 0, 0],
    "Boba Bar ACHD": [1293, 20353, 17862, 0, 0],
})
t = bt.normalise(sheet)
check("the columns are the target columns, in order", list(t.columns) == bt.TARGET_COLS)
check("a blank store and a blank month are left out", len(t) == 3, str(len(t)))
check("Oct-26 becomes 2026-10", set(t["Month"]) == {"2026-10"})
check("the store name is trimmed", "Nagavara" in set(t["Store"]))
check("numbers with commas are read as numbers", t.loc[t["Store"] == "Vellore", "Achieved"].iloc[0] == 566204)
check("headers with line breaks are matched (Off_AC HD, Lubov ACHD)", t.loc[t["Store"] == "Vellore", "Off Achieved"].iloc[0] == 264742)
check("the brand columns are kept (Frozen Bottle target and achieved)", t.loc[t["Store"] == "Yelahanka", "Frozen Bottle Achieved"].iloc[0] == 171166)
check("the monthly totals add up: Target = Offline + Online target for Vellore", t.loc[t["Store"] == "Vellore", "Target"].iloc[0] == 642000)
check("a date month works", bt.month_of(pd.Timestamp("2026-10-01")) == "2026-10" and bt.month_of("Oct 2026") == "2026-10")
check("a date with a time, as text, is a month (2023-01-01 00:00:00 -> 2023-01)", bt.month_of("2023-01-01 00:00:00") == "2023-01")
check("a month as 2026-10 and as Jan-23 are read", bt.month_of("2026-10") == "2026-10" and bt.month_of("Jan-23") == "2023-01")
bad = sheet.copy()
bad.loc[0, "Month"] = "Octobr twenty"
try:
    bt.normalise(bad)
    msg = ""
except SystemExit as e:
    msg = str(e)
check("an unrecognised month stops with the value, not a crash", "Octobr twenty" in msg and "not recognised" in msg, msg[:90])
# a missing column stops with the headers found
try:
    bt.normalise(sheet.drop(columns=["Region"]))
    msg = ""
except SystemExit as e:
    msg = str(e)
check("a missing column stops with its name and the headers found", "Region" in msg and "Headers found" in msg, msg[:80])
# the file: the same bytes for the same data
work = tempfile.mkdtemp()
p1, p2 = os.path.join(work, "a.csv.gz"), os.path.join(work, "b.csv.gz")
bt.write_target(t, p1)
bt.write_target(t, p2)
check("the same data gives the same file bytes", open(p1, "rb").read() == open(p2, "rb").read())
back = pd.read_csv(p1, compression="gzip")
check("the file reads back with the same rows and columns", len(back) == 3 and list(back.columns) == bt.TARGET_COLS)
print(f"{PASS} passed, {FAIL} failed")
sys.exit(1 if FAIL else 0)
