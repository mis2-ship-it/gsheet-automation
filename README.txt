FOOD COST: THE CALCULATION (v1)

WHAT IT DOES
  Reads the monthly food cost file (one row per store and SKU), adds up each store, and divides by the same month's
  net sales.
    Food cost % = cost / net sales of the month
  Base food cost is 35%. A store with actual food cost % above 35% has broken the base. The "cost above base" is the actual
  cost minus 35% of the month's sales.

  Output workbook (Excel):
    Stores        every store: region, area manager, sales, ideal, audit variance, shrinkage, actual, variance,
                  each as a % of sales, the base, the points above base, the cost above base, and the status
    Broke base    the stores above 35%, largest cost above base first
    Region        roll-up by region
    AM            roll-up by area manager
    Checks        counts and totals, and stores with sales that are not in the cost file

USING IT
  python food_cost.py --cost Oct_26.xlsx --history historical_sales.csv.gz --month 2026-10 --out food_cost_oct26.xlsx
  python food_cost.py --cost Oct_26.xlsx --sales sales.csv --out food_cost.xlsx
  python food_cost.py --cost Oct_26.xlsx --sales sales.csv --stores store_master.csv --out food_cost.xlsx

  The cost file and the sales must be for the same month. The Kalyan check below shows why.
  --sales: a csv with "Store Name" and "Net Sales" (the month).
  --stores (optional): a csv with "Store Name", "Region", "AM Name". Without it, every area manager shows as "Unassigned".

WHAT THE CHECKS SHOW (Kalyan, the screenshot)
  The screenshot's costs are exactly the costs in Oct_26.xlsx (ideal 198,719; audit 12,708; shrinkage 772; actual 215,732).
  Its sales (6,05,610) are Kalyan's November 2026 net sales. So the screenshot mixes two months.
    with November sales (6,05,610): actual 35.62%, broke the base by 0.62 points (cost above base ~3,769)
    with October sales (6,25,538):  actual 34.49%, within the base
  Also: actual cost is not ideal + audit variance + shrinkage. For Kalyan the gap is 3,533. The workbook shows it as
  "Unexplained" so it can be checked.

FILES
  food_cost.py                      the script
  tests/test_food_cost.py           13 checks
  food_cost_oct26.xlsx              October costs with October sales (the history), 83 stores

TESTS (run from the folder that holds food_cost.py, with Oct_26.xlsx beside it for the Kalyan check)
  python tests/test_food_cost.py    (13)
