"""The site build writes valid JSON: NaN and infinity become null, the rest is unchanged. The function is read from the build file
without running the build. Run from this folder: python3 tests/test_json_safe.py"""
import ast
import json
import math
import sys
import unittest
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "build_site.py"


def load_json_safe():
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "json_safe")
    ns = {}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(SRC), "exec"), ns)
    return ns["json_safe"]


class ValidJson(unittest.TestCase):
    def setUp(self):
        self.safe = load_json_safe()

    def test_nan_and_infinity_become_null(self):
        data = {"names": ["Belgian Shake", "Cookie"], "rows": [[1, 0, 2, math.nan, 3.5], [2, 1, 4, math.inf, -math.inf]]}
        out = self.safe(data)
        self.assertEqual(out["rows"][0], [1, 0, 2, None, 3.5])
        self.assertEqual(out["rows"][1], [2, 1, 4, None, None])
        self.assertEqual(out["names"], ["Belgian Shake", "Cookie"])

    def test_the_output_is_strict_json(self):
        text = json.dumps(self.safe([math.nan, 1.5, {"a": math.inf}]), separators=(",", ":"), allow_nan=False)
        def refuse(c):
            raise ValueError("NaN in the output: " + c)
        json.loads(text, parse_constant=refuse)          # a browser refuses NaN; this would raise if it were there
        self.assertEqual(text, '[null,1.5,{"a":null}]')

    def test_the_numbers_that_are_fine_are_not_changed(self):
        self.assertEqual(self.safe([0, -3, 2.25, "x", None, True]), [0, -3, 2.25, "x", None, True])


if __name__ == "__main__":
    unittest.main(verbosity=2)
