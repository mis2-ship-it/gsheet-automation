"""Writes the dashboard's data for the report fixture (tests/fixtures/dashboard_payload.json), for the dashboard test."""
import json
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))
import build_exec_report as B  # noqa: E402
import test_build_exec_report as T  # noqa: E402

T.Report.setUpClass()
try:
    inp = T.Report.inp
    payload = B.dashboard_payload(inp["names"], inp["by_day"], T.Y, inp["cancels"], inp["ratings"])
    out = HERE / "fixtures" / "dashboard_payload.json"
    out.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    print("wrote", out)
finally:
    T.Report.tearDownClass()
