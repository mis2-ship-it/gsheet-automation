"""sync_ratings.py: a temporary Google error (429, 5xx, a dropped connection) is tried again with a longer wait; any other
error stops at once. Run from the repo root: python3 tests/test_sync_ratings_retry.py"""
import os
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import sync_ratings as R  # noqa: E402


class ApiError(Exception):
    def __init__(self, code):
        super().__init__(f"APIError: [{code}]")
        self.response = type("Resp", (), {"status_code": code})()


class Retry(unittest.TestCase):
    def test_a_503_is_tried_again_and_then_works(self):
        calls, waits = [], []

        def fn():
            calls.append(1)
            if len(calls) <= 2:
                raise ApiError(503)
            return "the sheet"

        self.assertEqual(R.with_retry(fn, "Swiggy sheet", sleep=waits.append), "the sheet")
        self.assertEqual(len(calls), 3)
        self.assertEqual(waits, [10, 20], "the wait doubles")

    def test_a_403_stops_at_once(self):
        calls, waits = [], []

        def fn():
            calls.append(1)
            raise ApiError(403)

        with self.assertRaises(ApiError):
            R.with_retry(fn, "Zomato sheet", sleep=waits.append)
        self.assertEqual(len(calls), 1)
        self.assertEqual(waits, [])

    def test_a_dropped_connection_is_tried_again(self):
        calls = []

        def fn():
            calls.append(1)
            if len(calls) == 1:
                raise ConnectionError("reset by peer")
            return 7

        self.assertEqual(R.with_retry(fn, "x", sleep=lambda s: None), 7)
        self.assertEqual(len(calls), 2)

    def test_after_the_last_try_the_error_is_raised(self):
        calls, waits = [], []

        def fn():
            calls.append(1)
            raise ApiError(503)

        with self.assertRaises(ApiError):
            R.with_retry(fn, "x", tries=3, sleep=waits.append)
        self.assertEqual(len(calls), 3)
        self.assertEqual(waits, [10, 20])


if __name__ == "__main__":
    unittest.main(verbosity=2)
