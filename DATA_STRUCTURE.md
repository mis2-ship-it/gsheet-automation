# Data structures

Every file the dashboard reads, what each field means, and how the dashboard uses it. No plan upgrade is needed for any of this.

## 1. Sales rows, in the page (STORE_ROWS)
One list per store index. Each row is an array:

| index | field | meaning |
|---|---|---|
| 0 | day | days since 1 Jan 2025 (day 0 = 1 Jan 2025) |
| 1 | store | store index (matches `M.stores[].i`) |
| 2 | brand | brand index (`M.brands`) |
| 3 | type | store type index (`M.types`: COCO, FOFO, Unmapped) |
| 4 | region | region index (`M.regions`) |
| 5 | source | source index (`M.sources`; 0 = In Store) |
| 6 | session | session index (`M.sessions`) |
| 7 | net | net sales in paise (divide by 100 for rupees) |
| 8 | gross | gross sales in paise |
| 9 | discount | discount in paise |
| 10 | orders | order count |

Example: `[1040, 12, 0, 0, 0, 0, 1, 1100000, 1100000, 0, 9]` is 9 orders and ₹11,000 net on day 1040 at store 12.

## 2. Manifest (data/manifest.json)
Lists used by the pages: `stores` (`[{i, name, a, region, type}]`, `a` = AM index), `ams`, `brands`, `regions`, `sources`, `types`, `sessions`, `platforms`, `last_day`, `has_ratings`, `product_counts`.

## 3. SSSG% and YoY (computed in the page, from section 1)
For a month m (and m−12 = the same month last year), under the page's filters:

- **Same stores**: stores with net sales in month m AND in month m−12.
- **Same stores, this year** = sum of their month-m sales. **Same stores, last year** = sum of their month-(m−12) sales.
- **SSSG %** = same stores this year ÷ same stores last year − 1.
- **Total, this year** = all stores' month-m sales. **Total, last year** = all stores' month-(m−12) sales.
- **YoY %** = total this year ÷ total last year − 1.

Example, November 2026 in the test data: same stores this year ₹4,10,000, last year ₹3,90,000, SSSG +5.1%; total this year ₹4,10,000, last year ₹4,70,000, YoY −12.8%.

## 4. Food cost (data/food_cost_monthly.json.gz, built by build_food_cost_monthly.py)
```json
{ "base": 35, "built": "2026-12-04T01:15:00Z",
  "months": { "2026-11": { "stores": [
     { "name": "Alpha", "sales": 110000, "ideal": 37000, "audit": 2600, "shrink": 400, "actual": 40000, "variance": 3000 } ] } } }
```
- Costs are rupees for the month, one row per store name. `sales` is the sales history's figure, kept for the sales check only.
- The dashboard's food cost % uses the **dashboard's net sales** for the same store and month (section 1), so it matches the rest of the dashboard.
- Actual cost above base = actual − base% × net sales, for stores where actual is above the base.

## 5. Rating feedback (data/ratings_items.json.gz, built by build_ratings_items.py)
Swiggy and Zomato combined; company level.
```json
{ "built": "...", "platforms": ["Swiggy", "Zomato"], "months": { "2026-11": {
   "categories": [ { "name": "Sundaes", "rated": 3115, "avg": 3.88, "pos": 2180, "neg": 412 } ],
   "items": [ { "name": "Perfect Pair Sundae", "category": "Big Saver combo", "rated": 7, "avg": 5.0, "pos": 7, "neg": 0,
                "positive": ["Very tasty and fresh icecream"], "negative": [] } ],
   "complaints": [ { "name": "Quantity Issue", "count": 120, "sample": ["Less quantity"] } ] } } }
```
- `pos` = rated 4 and 5 stars; `neg` = rated 1 and 2 stars. A category or product named "0" is shown as Unassigned.
- Contribution of a category = its rated orders ÷ all categories' rated orders in the month.

## 6. Ratings for the rating tab (products.json.gz, comments.json.gz)
Written by build_site.py. `products.json.gz` is `{ "names": [...], "rows": [...] }` with rows `[month, platform, brand, region, kind, name, rated, rating_sum_x100, orders, s1, s2, s3, s4, s5]`, where `kind` is 0 for an item and 1 for a category. `comments.json.gz` is `{ "rows": [...] }`; its row layout is in build_site.py. The Rating tab's "Products and comments" block loads these two files.

## 7. Rating rows (RAT, from the ratings sync)
21 values per row: `[day, store, brand, type, region, platform, rated, rating_sum_x100, orders, s1..s5, issues, c0..c5]`. `platform` is an index into `platforms` (Swiggy, Zomato, Google). Average = rating_sum_x100 ÷ 100 ÷ rated.

## 8. KPT and O2D (data/kpt_orders.csv → kpt.json.gz)
Order-level timings from sync_kpt.py: store, region, brand, channel, session, day, order/ready/delivery times, `kpt_min`, `o2d_min`. There are no item or category fields, so product and category level for KPT needs the item lines from the source.

## 9. Access
- `data/access.csv`: `Store Name, Email, Role (AM or TM), AM Name`, one row per store per email.
- `data/region_managers.csv`: `Email`, one row per region manager (all stores).
- `functions/_access.json`: `{ "domain": "frozenbottle.in", "all": "<token>", "emails": { "<email>": "<token or null>" } }`.
