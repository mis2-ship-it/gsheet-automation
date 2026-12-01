"""The day window for the cancellation schedules.

  --mode live       the business day in progress. Pulled every hour, so the day's cancelled orders show as they happen.
  --mode yesterday  the business day before it. Pulled each morning at 06:30 IST, once the day has closed.

A business day runs from 05:00 IST to 05:00 IST the next morning. So before 05:00 IST the business day is the day before.

Prints the window. In GitHub Actions it also writes FROM_DAY and TO_DAY to $GITHUB_ENV, for the steps that follow.
--now "YYYY-MM-DD HH:MM" (IST) is for tests; without it the current time is used.
"""
import argparse
import datetime as dt
import os
import sys

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
CUTOFF_HOUR = 5


def business_day(now_ist):
    day = now_ist.date()
    if now_ist.hour < CUTOFF_HOUR:
        day = day - dt.timedelta(days=1)
    return day


def window(mode, now_ist):
    """(from, to) as YYYY-MM-DD: one business day, the same for both ends."""
    if mode not in ("live", "yesterday"):
        raise ValueError("mode must be live or yesterday, not " + repr(mode))
    day = business_day(now_ist)
    if mode == "yesterday":
        day = day - dt.timedelta(days=1)
    text = day.isoformat()
    return text, text


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["live", "yesterday"], required=True)
    ap.add_argument("--now", default="", help="a time in IST, YYYY-MM-DD HH:MM (for tests)")
    a = ap.parse_args(argv)
    if a.now:
        now = dt.datetime.strptime(a.now, "%Y-%m-%d %H:%M").replace(tzinfo=IST)
    else:
        now = dt.datetime.now(IST)
    frm, to = window(a.mode, now)
    print(f"{a.mode}: business day {frm}" if frm == to else f"{a.mode}: {frm} to {to}")
    env_file = os.environ.get("GITHUB_ENV")
    if env_file:
        with open(env_file, "a", encoding="utf-8") as f:
            f.write(f"FROM_DAY={frm}\nTO_DAY={to}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
