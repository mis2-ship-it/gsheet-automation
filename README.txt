FIXES: KPT HISTORY SOURCE COLUMN, RATINGS SYNC RETRY, CITY PRODUCT MEASURES AND PLACEMENT

1. KPT and O2D history (kpt_o2d_historical.py)
   - Each row now has a Source next to Channel, from the Region_Help_Sheet of POS_Master_Dashboard (Channel and
     Source Group columns). Output columns:
     invoiceDay, branchCode, Store Name, Region, AM Name, Channel, Source, invoiceNumber, item_categoryName,
     item_shortName, Order Time, Order Ready Time, Delivery Time, KPT (Mins), O2D (Mins)
   - In Store is left out by Source = "In Store", not by the channel name. So "Lubov Pick-up" (In Store) is left out,
     and "HOGR Dine-In" (HOGR) is kept.
   - A channel that is not in Region_Help_Sheet is kept with Source "Unmapped", and listed in the log.
   - The day cache is versioned (v2). Days fetched with the old rule are not reused: a re-run fetches them again.

2. Ratings sync (sync_ratings.py)
   - A temporary Google error (429, 500, 502, 503, 504) or a dropped connection is tried again, up to 5 times,
     waiting 10, 20, 40 and 80 seconds. Any other error stops at once. The workflow step does not change.

3. City (product-city.js, city-sales.js, city.js)
   - Product Level, day-wise by city: measures are Net sales, Orders, Qty, Discount and Dis % (discount over gross).
   - The city block sits right after the region section in Daily and Product Level (a tab with no region section gets
     it at the bottom).

NOT IN THIS DELIVERY
   - Rating: the overall table in its own tab; the Swiggy, Zomato and Google tabs showing their own performance.
     Google ratings are not loaded by sync_ratings.py (it reads the Swiggy and Zomato sheets only).
   - KPT and O2D: monthly performance with Category, and the Product rows underneath each store.
   - City tables in the other sales tabs, Rating, KPT and O2D, and Spike days.
   - City after the region section in tabs other than Daily and Product Level.

DEPLOY
   1. Copy kpt_o2d_historical.py and sync_ratings.py into the repo root.
   2. Copy site/city.js, site/product-city.js and site/city-sales.js into the site folder.

TESTS (from the repo root)
   python3 tests/test_sync_ratings_retry.py     4 checks
   python3 tests/test_kpt_o2d_historical.py     the Source mapping, In Store by Source, minutes, store list, retries, cache
   node tests/test_city_pages.js                17 checks (the page's sales filter is loaded from tests/fixtures/page_helpers.js)
