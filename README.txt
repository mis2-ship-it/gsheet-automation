TGT vs ACHD: MONTHS STORED AS DATES WITH A TIME

WHY IT FAILED
  The file was read (the Drive fix works). Some months in the sheet come through as text with a time, for example
  "2023-01-01 00:00:00". The month reader only accepted dates without the time.

WHAT CHANGED
  build_target.py   reads "2023-01-01 00:00:00" as 2023-01, and any date form as before (Oct-26, 2026-10, a date).
                    A month it still cannot read is no longer a crash on the first one: the run stops with up to five of
                    the unrecognised values listed, so they can be fixed in the sheet.

STEPS
  1. Replace build_target.py in the repo root.
  2. Actions > "TGT vs ACHD from the Google Sheet" > Run workflow.
     The step "Read the TGT vs ACHD file" should print: target: N store-month rows, months ... , M stores.
  3. If it lists values, send them to us and we will add that form.

TESTS (from the repo root; build_metrics.py must be the repo's current version)
  python tests/test_build_target.py   (15)
