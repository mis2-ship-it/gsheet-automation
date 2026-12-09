#!/usr/bin/env python3
"""
The daily executive report: yesterday and month to date, from sales to rating, with a rules-based root-cause analysis (RCA).

Writes into --out:
  exec-dashboard.html   the interactive dashboard: filters (period, region, brand, store type, source, AM), a dimension and
                        a metric; one self-contained file, attached to the mail
  exec-mail.html        the mail body: headline figures, the RCA and the tables behind it
  exec-mail.txt         the same content as plain text
  report.json           every number used, for checking

Inputs: --data is the all-stores data folder (manifest.json and stores/<i>.json.gz). The rest are optional: a missing file
leaves its section out and the mail says so.
  --cancel    cancelled orders (cancel_orders.csv or .gz): Date, Branch, Bucket, Listed
  --ratings   the ratings file (ratings.csv): Date, Platform, Store Name, Rated Orders, Avg Rating, Comments Group, Item Name
  --kpt       the order timings (kpt_orders.csv): day, kpt_min, o2d_min
Ratings run one day behind sales: the rating section shows the latest rating day, labelled with its date.

    python build_exec_report.py --data site/_g/<all-token>/data --cancel data/cancel_orders.csv.gz \
        --ratings data/ratings.csv --kpt data/kpt_orders.csv --out exec-report
"""
import sys
sys.dont_write_bytecode = True   # no __pycache__ folder next to the scripts

import argparse
import csv
import gzip
import json
import os
import sys
import datetime as dt
from collections import Counter, defaultdict

EPOCH = dt.date(2025, 1, 1)                      # day 0 of every store file
ROW_KEYS = ["d", "st", "b", "t", "r", "s", "ses", "net", "gross", "disc", "orders"]
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
CX_LABEL = {"Item OOS": "Out of stock", "Closed in hours": "Restaurant closed", "Auto-disabled": "Auto-disabled (high rejections)",
            "Device/Power": "Device or power", "Others": "Other reasons", "(listed)": "Listed reason"}
KPT_SLA, O2D_SLA = 12.0, 30.0                    # minutes: the lines the KPT and O2D tab uses
TH = {"verdict_pct": 3.0, "store_share_pct": 25.0, "drop_pct": 30.0, "drop_min": 10000, "zero_min": 5000,
      "cancel_pts": 1.0, "disc_pts": 1.0, "rating_avg": 0.1, "bt_pts": 2.0, "kpt_min": 1.0, "kpt_over_pts": 5.0,
      "o2d_min": 2.0, "o2d_over_pts": 5.0}


# ---------- formats ----------
def inr(v):
    if v is None:
        return "—"
    s = str(int(round(abs(v))))
    if len(s) > 3:
        head, tail = s[:-3], s[-3:]
        parts = []
        while len(head) > 2:
            parts.insert(0, head[-2:])
            head = head[:-2]
        if head:
            parts.insert(0, head)
        s = ",".join(parts) + "," + tail
    return ("−" if v < 0 else "") + "₹" + s


def pct(v):
    return "—" if v is None else ("+" if v >= 0 else "−") + f"{abs(v):.1f}%"


def pts(v, unit=" pts"):
    return "—" if v is None else ("+" if v >= 0 else "−") + f"{abs(v):.1f}{unit}"


def change(now, base):
    return None if not base else (now / base - 1) * 100


def fmt_day(d):
    x = EPOCH + dt.timedelta(days=d)
    return f"{x.day} {MON[x.month - 1]} {x.year}"


def day_of(value):
    """The day index of a date written as 2026-11-20, 20-11-2026 or 20/11/2026 (with or without a time)."""
    s = str(value).strip()[:10]
    for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%Y/%m/%d"):
        try:
            return (dt.datetime.strptime(s, fmt).date() - EPOCH).days
        except ValueError:
            pass
    raise ValueError(f"unreadable date: {value!r}")


def month_bounds(d):
    """The first day index of the month that day d is in, and the number of days in that month."""
    x = EPOCH + dt.timedelta(days=d)
    first = dt.date(x.year, x.month, 1)
    nxt = dt.date(x.year + (x.month == 12), x.month % 12 + 1, 1)
    return (first - EPOCH).days, (nxt - first).days


# ---------- loading ----------
def read_table(path):
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def load_manifest(data_dir):
    with open(os.path.join(data_dir, "manifest.json"), encoding="utf-8") as f:
        return json.load(f)


def load_store_rows(data_dir):
    """Daily rows by day index. Money in the files is in paise; here it is rupees."""
    by_day = defaultdict(list)
    base = os.path.join(data_dir, "stores")
    for fn in sorted(os.listdir(base)):
        if not fn.endswith(".json.gz"):
            continue
        with gzip.open(os.path.join(base, fn), "rt", encoding="utf-8") as f:
            for raw in json.load(f).get("rows", []):
                r = dict(zip(ROW_KEYS, raw))
                row = {"d": int(r["d"]), "st": int(r["st"]), "b": int(r["b"]), "t": int(r["t"]), "r": int(r["r"]),
                       "s": int(r["s"]), "net": float(r["net"]) / 100, "gross": float(r["gross"]) / 100,
                       "disc": float(r["disc"]) / 100, "orders": float(r["orders"])}
                by_day[row["d"]].append(row)
    return by_day


class Names:
    def __init__(self, man):
        self.stores = {int(s["i"]): s for s in man.get("stores", [])}
        self.brands = man.get("brands", [])
        self.regions = man.get("regions", [])
        self.types = man.get("types", [])
        self.sources = man.get("sources", [])
        self.ams = man.get("ams", [])

    @staticmethod
    def _at(lst, i, default):
        return lst[i] if isinstance(i, int) and 0 <= i < len(lst) else default

    def store(self, i):
        return self.stores.get(i, {}).get("name", f"Store {i}")

    def am_of_store(self, i):
        return self._at(self.ams, self.stores.get(i, {}).get("a"), "Unassigned")

    def name(self, dim, k):
        return {"st": self.store, "b": lambda x: self._at(self.brands, x, "Unmatched"),
                "r": lambda x: self._at(self.regions, x, "Unmatched"), "s": lambda x: self._at(self.sources, x, "Unmatched"),
                "t": lambda x: self._at(self.types, x, "Unmatched")}[dim](k)


def load_cancels(path):
    if not path or not os.path.exists(path):
        return None
    out, skipped = [], 0
    for row in read_table(path):
        try:
            d = day_of(row["Date"])
        except (KeyError, ValueError):
            skipped += 1
            continue
        bucket = (row.get("Bucket") or "").strip() or "Others"
        out.append({"d": d, "store": (row.get("Branch") or "").strip() or "Unmatched",
                    "bucket": bucket, "listed": (row.get("Listed") or "").strip() == "Yes"})
    if skipped:
        print(f"cancel file: {skipped} row(s) with an unreadable date were left out")
    return out


def load_ratings(path):
    if not path or not os.path.exists(path):
        return None
    out, skipped = [], 0
    for row in read_table(path):
        if (row.get("Platform") or "").strip() not in ("Swiggy", "Zomato"):
            continue
        if (row.get("Rated Orders") or "").strip() not in ("1", "1.0"):
            continue
        try:
            rating = float(row.get("Avg Rating"))
            d = day_of(row["Date"])
        except (KeyError, TypeError, ValueError):
            skipped += 1
            continue
        out.append({"d": d, "rating": rating, "group": (row.get("Comments Group") or "").strip(),
                    "item": (row.get("Item Name") or "").strip(), "store": (row.get("Store Name") or "").strip()})
    if skipped:
        print(f"ratings file: {skipped} row(s) left out (unreadable date or rating)")
    return out


def load_kpt(path):
    if not path or not os.path.exists(path):
        return None
    out = []
    for row in read_table(path):
        try:
            out.append({"d": day_of(row["day"]), "kpt": float(row["kpt_min"]), "o2d": float(row["o2d_min"])})
        except (KeyError, TypeError, ValueError):
            continue
    return out


# ---------- the numbers ----------
def totals(by_day, a, b, keep=None):
    t = {"net": 0.0, "gross": 0.0, "disc": 0.0, "orders": 0.0}
    for d in range(a, b + 1):
        for r in by_day.get(d, ()):
            if keep is not None and not keep(r):
                continue
            t["net"] += r["net"]
            t["gross"] += r["gross"]
            t["disc"] += r["disc"]
            t["orders"] += r["orders"]
    return t


def aov(t):
    return t["net"] / t["orders"] if t["orders"] else None


def disc_pct(t):
    return t["disc"] / t["gross"] * 100 if t["gross"] else None


def contrib(by_day, now, base, key, names):
    """Net sales of each store, brand, region, source or type in the window now and in base; the change and its share."""
    a, b = defaultdict(float), defaultdict(float)
    for d in range(now[0], now[1] + 1):
        for r in by_day.get(d, ()):
            a[r[key]] += r["net"]
    for d in range(base[0], base[1] + 1):
        for r in by_day.get(d, ()):
            b[r[key]] += r["net"]
    total = sum(a.values()) - sum(b.values())
    out = []
    for k in set(a) | set(b):
        n, bs = a.get(k, 0.0), b.get(k, 0.0)
        out.append({"key": k, "name": names.name(key, k), "now": n, "base": bs, "delta": n - bs, "pct": change(n, bs),
                    "share": (n - bs) / total * 100 if total else None})
    return sorted(out, key=lambda x: x["delta"])


def top_moves(rows):
    drags = [x for x in rows if x["delta"] < 0][:3]
    lifts = sorted([x for x in rows if x["delta"] > 0], key=lambda x: -x["delta"])[:3]
    return drags, lifts


def cancel_window(cancels, a, b, orders):
    rows = [c for c in cancels if a <= c["d"] <= b]
    n = len(rows)
    return {"n": n, "rate": n / (orders + n) * 100 if (orders + n) else None,
            "buckets": Counter(c["bucket"] for c in rows), "stores": Counter((c["bucket"], c["store"]) for c in rows)}


def rating_window(ratings, a, b):
    rows = [x for x in ratings if a <= x["d"] <= b]
    n = len(rows)
    if not n:
        return None
    return {"n": n, "avg": sum(x["rating"] for x in rows) / n,
            "bt": sum(1 for x in rows if x["rating"] <= 2) / n * 100,
            "awe": sum(1 for x in rows if x["rating"] == 5) / n * 100,
            "groups": Counter(x["group"] for x in rows if x["group"]),
            "negatives": Counter((x["item"] or "(no item)", x["store"]) for x in rows if x["rating"] <= 2)}


def kpt_window(kpt, a, b):
    rows = [x for x in kpt if a <= x["d"] <= b] if kpt else []
    if not rows:
        return None
    n = len(rows)
    return {"n": n, "kpt": sum(x["kpt"] for x in rows) / n, "over12": sum(1 for x in rows if x["kpt"] > KPT_SLA) / n * 100,
            "o2d": sum(x["o2d"] for x in rows) / n, "over30": sum(1 for x in rows if x["o2d"] > O2D_SLA) / n * 100}


def ly_day(d):
    x = EPOCH + dt.timedelta(days=d)
    try:
        y = x.replace(year=x.year - 1)
    except ValueError:
        y = x.replace(year=x.year - 1, day=28)
    return (y - EPOCH).days


def compute(names, by_day, Y, cancels=None, ratings=None, kpt=None):
    """Every number of the report, for the day Y (yesterday) and the month to date."""
    rep = {"Y": Y, "day_label": fmt_day(Y)}
    now, dod, lw = (Y, Y), (Y - 1, Y - 1), (Y - 7, Y - 7)
    T, D, L = totals(by_day, *now), totals(by_day, *dod), totals(by_day, *lw)
    a_now, a_lw = aov(T), aov(L)
    volume = (T["orders"] - L["orders"]) * a_lw if a_lw is not None else None
    basket = T["orders"] * (a_now - a_lw) if (a_now is not None and a_lw is not None) else None
    stores = contrib(by_day, now, lw, "st", names)
    d_drag, d_lift = top_moves(stores)
    zero = [x for x in stores if x["now"] == 0 and x["base"] >= TH["zero_min"]]
    drops = [x for x in stores if x["now"] > 0 and x["pct"] is not None and x["pct"] <= -TH["drop_pct"] and x["base"] >= TH["drop_min"]]
    rep["day"] = {"now": T, "dod": D, "lw": L, "vs_lw": change(T["net"], L["net"]), "vs_dod": change(T["net"], D["net"]),
                  "orders_vs_lw": change(T["orders"], L["orders"]), "aov_now": a_now, "aov_lw": a_lw,
                  "aov_vs_lw": change(a_now, a_lw) if (a_now and a_lw) else None,
                  "volume": volume, "basket": basket, "delta_lw": T["net"] - L["net"],
                  "stores": {"drags": d_drag, "lifts": d_lift, "all": stores},
                  "channels": contrib(by_day, now, lw, "s", names), "brands": contrib(by_day, now, lw, "b", names),
                  "regions": contrib(by_day, now, lw, "r", names), "zero": zero, "drops": drops,
                  "disc_now": disc_pct(T), "disc_lw": disc_pct(L)}
    rep["day"]["channels"] = top_moves(rep["day"]["channels"]) + (rep["day"]["channels"],)
    rep["day"]["brands"] = top_moves(rep["day"]["brands"]) + (rep["day"]["brands"],)
    rep["day"]["regions"] = top_moves(rep["day"]["regions"]) + (rep["day"]["regions"],)

    # cancellations: the day, and the reasons with the stores behind them
    orders_now, orders_lw = T["orders"], L["orders"]
    if cancels is not None:
        cn, cl = cancel_window(cancels, *now, orders_now), cancel_window(cancels, *lw, orders_lw)
        rep["cancels"] = {"now": cn, "lw": cl}

    # ratings: the latest rating day up to yesterday (it runs one day behind sales)
    if ratings:
        days = [x["d"] for x in ratings if x["d"] <= Y]
        if days:
            R = max(days)
            rep["ratings"] = {"day": R, "now": rating_window(ratings, R, R), "lw": rating_window(ratings, R - 7, R - 7)}

    if kpt:
        rep["kpt"] = {"now": kpt_window(kpt, *now), "lw": kpt_window(kpt, *lw)}

    # month to date, against the same days of last month and of last year
    m_start, _ = month_bounds(Y)
    n_days = Y - m_start + 1
    pm_start, pm_len = month_bounds(m_start - 1)
    lm = (pm_start, pm_start + min(n_days, pm_len) - 1)
    ly_start, ly_len = month_bounds(ly_day(m_start))
    ly = (ly_start, ly_start + min(n_days, ly_len) - 1) if ly_start >= 0 else None
    mtd = (m_start, Y)
    M_, LMt = totals(by_day, *mtd), totals(by_day, *lm)
    LYt = totals(by_day, *ly) if ly else {"net": 0.0, "gross": 0.0, "disc": 0.0, "orders": 0.0}
    m_stores = contrib(by_day, mtd, lm, "st", names)
    rep["mtd"] = {"days": n_days, "window": mtd, "lm": lm, "ly": ly, "now": M_, "lm_t": LMt, "ly_t": LYt,
                  "vs_lm": change(M_["net"], LMt["net"]), "vs_ly": change(M_["net"], LYt["net"]) if ly else None,
                  "orders_vs_lm": change(M_["orders"], LMt["orders"]), "aov": aov(M_), "aov_lm": aov(LMt),
                  "stores": {"drags": top_moves(m_stores)[0], "lifts": top_moves(m_stores)[1], "all": m_stores},
                  "brands": contrib(by_day, mtd, lm, "b", names), "channels": contrib(by_day, mtd, lm, "s", names)}
    if cancels is not None:
        rep["mtd"]["cancels"] = {"now": cancel_window(cancels, *mtd, M_["orders"]), "lm": cancel_window(cancels, *lm, LMt["orders"])}
    if ratings:
        rep["mtd"]["ratings"] = {"now": rating_window(ratings, *mtd), "lm": rating_window(ratings, *lm)}
    return rep


# ---------- the RCA: plain rules, each one a sentence with its figures ----------
def sg(v, nd=0):
    """A signed number with the proper minus sign, as the dashboard shows it."""
    return ("−" if v < 0 else "+") + f"{abs(v):.{nd}f}"


def share_txt(x):
    s = x.get("share")
    if s is None:
        return ""
    if s < 0:
        return f" (offsets {abs(s):.0f}% of the change)"
    return f" ({s:.0f}% of the change)"


def rate_txt(v):
    return "—" if v is None else f"{v:.1f}%"


def narrate(rep, names):
    """The RCA: one sentence per finding, each with its figures. An action is a finding that needs someone to look at it."""
    out = []

    def add(section, text, action=False):
        out.append({"section": section, "text": text, "action": action})

    d = rep["day"]
    T, L, D = d["now"], d["lw"], d["dod"]
    v = d["vs_lw"]
    word = "flat" if v is None or abs(v) < TH["verdict_pct"] else ("up" if v > 0 else "down")
    add("Yesterday", f"Net sales {inr(T['net'])} on {rep['day_label']}, {word}: {pct(v)} vs last week ({inr(L['net'])}) and "
                     f"{pct(d['vs_dod'])} vs the day before ({inr(D['net'])}).")
    add("Yesterday", f"Orders {int(T['orders'])} ({pct(d['orders_vs_lw'])} vs last week); average order value "
                     f"{inr(d['aov_now'])} ({pct(d['aov_vs_lw'])}).")
    if d["volume"] is not None:
        add("Why", f"Of the {inr(d['delta_lw'])} change against last week: {inr(d['volume'])} from the number of orders "
                   f"({sg(T['orders'] - L['orders'])} orders at last week's {inr(d['aov_lw'])}) and {inr(d['basket'])} from the "
                   f"average order ({inr(d['aov_now'])} against {inr(d['aov_lw'])}).")
    drags, lifts = d["stores"]["drags"], d["stores"]["lifts"]
    if drags:
        x = drags[0]
        extra = " It is more than the whole change; other stores offset part of it." if (x["share"] or 0) > 100 else ""
        add("Why", f"Largest store drop: {x['name']} {inr(x['delta'])}{share_txt(x)}.{extra}")
    if lifts:
        add("Why", f"Largest store gain: {lifts[0]['name']} {inr(lifts[0]['delta'])}{share_txt(lifts[0])}.")
    if d["zero"]:
        names_z = ", ".join(x["name"] for x in d["zero"][:5])
        total_z = sum(x["base"] for x in d["zero"])
        add("Action", f"No sales yesterday at {names_z}, which had {inr(total_z)} last week: check for an outage or a closure.", True)
    for x in d["drops"][:3]:
        add("Action", f"Sharp drop at {x['name']}: {pct(x['pct'])} ({inr(x['base'])} last week, {inr(x['now'])} yesterday).", True)
    for label, key in [("channel", "channels"), ("brand", "brands"), ("region", "regions")]:
        dr = d[key][0]
        if dr:
            x = dr[0]
            add("Why", f"Largest {label} drop: {x['name']} {inr(x['delta'])}{share_txt(x)}.")
    if rep.get("cancels"):
        cn, cl = rep["cancels"]["now"], rep["cancels"]["lw"]
        add("Cancellations", f"{cn['n']} cancelled orders yesterday ({rate_txt(cn['rate'])} of orders and cancellations), "
                             f"against {cl['n']} last week ({rate_txt(cl['rate'])}).")
        if cn["rate"] is not None and cl["rate"] is not None and cn["rate"] - cl["rate"] >= TH["cancel_pts"] and cn["buckets"]:
            bk, n_now = cn["buckets"].most_common(1)[0]
            delta = n_now - cl["buckets"].get(bk, 0)
            at = sorted([(s, k) for (b, s), k in cn["stores"].items() if b == bk], key=lambda x: -x[1])
            where = f", most at {at[0][0]} ({at[0][1]})" if at else ""
            add("Cancellations", f"Cancellations rose by {cn['rate'] - cl['rate']:.1f} pts. Main reason: "
                                 f"{CX_LABEL.get(bk, bk)} ({n_now} orders, {sg(delta)} vs last week){where}.", True)
    if d["disc_now"] is not None and d["disc_lw"] is not None:
        delta = d["disc_now"] - d["disc_lw"]
        add("Discounts", f"Discounts {d['disc_now']:.1f}% of gross sales, against {d['disc_lw']:.1f}% last week ({pts(delta)}).",
            abs(delta) >= TH["disc_pts"])
    if rep.get("ratings") and rep["ratings"]["now"]:
        R, rn, rl = rep["ratings"]["day"], rep["ratings"]["now"], rep["ratings"]["lw"]
        when = f" ({sg(rn['avg'] - rl['avg'], 2)} vs {fmt_day(R - 7)})" if rl else ""
        add("Ratings", f"Ratings on {fmt_day(R)} (one day behind sales): average {rn['avg']:.2f} from {rn['n']} rated orders{when}; "
                       f"BT (1 and 2 stars) {rn['bt']:.1f}%, Awesome (5 stars) {rn['awe']:.1f}%.",
            bool(rl) and (rl["avg"] - rn["avg"] >= TH["rating_avg"] or rn["bt"] - rl["bt"] >= TH["bt_pts"]))
        if rl:
            moves = sorted([(g, k - rl["groups"].get(g, 0)) for g, k in rn["groups"].items()], key=lambda x: -x[1])
            if moves and moves[0][1] > 0:
                g = moves[0][0]
                add("Ratings", f"Main complaint up: {g} ({rn['groups'][g]} orders, {sg(moves[0][1])} vs {fmt_day(R - 7)}).", True)
        if rn["negatives"]:
            (item, store), k = rn["negatives"].most_common(1)[0]
            add("Ratings", f"Most negative product: {item} at {store} ({k} low ratings).")
    if rep.get("kpt") and rep["kpt"]["now"]:
        kn, kl = rep["kpt"]["now"], rep["kpt"]["lw"]
        flag = bool(kl) and (kn["kpt"] - kl["kpt"] >= TH["kpt_min"] or kn["over12"] - kl["over12"] >= TH["kpt_over_pts"])
        vs = f" ({sg(kn['kpt'] - kl['kpt'], 1)} vs last week)" if kl else ""
        add("KPT and O2D", f"KPT average {kn['kpt']:.1f} min{vs}; {kn['over12']:.1f}% of orders over {KPT_SLA:.0f} min. "
                           f"O2D average {kn['o2d']:.1f} min, {kn['over30']:.1f}% over {O2D_SLA:.0f} min.", flag)

    m = rep["mtd"]
    tail = (f" and {pct(m['vs_ly'])} vs the same days last year." if m["vs_ly"] is not None
            else "; no last-year data for these days.")
    add("Month to date", f"Month to date {inr(m['now']['net'])} over {m['days']} days: {pct(m['vs_lm'])} vs the same days last month "
                         f"({inr(m['lm_t']['net'])}){tail}")
    add("Month to date", f"Orders {int(m['now']['orders'])} ({pct(m['orders_vs_lm'])} vs last month); average order value "
                         f"{inr(m['aov'])} (last month {inr(m['aov_lm'])}).")
    if m["stores"]["drags"]:
        x = m["stores"]["drags"][0]
        offset = " It is more than the whole change; other stores offset part of it." if (x["share"] or 0) > 100 else ""
        add("Month to date", f"Largest store drop: {x['name']} {inr(x['delta'])}{share_txt(x)}.{offset}")
    if m["stores"]["lifts"]:
        x = m["stores"]["lifts"][0]
        add("Month to date", f"Largest store gain: {x['name']} {inr(x['delta'])}{share_txt(x)}.")
    bd = [x for x in m["brands"] if x["delta"] < 0][:1]
    if bd:
        add("Month to date", f"Brand with the biggest drop: {bd[0]['name']} {inr(bd[0]['delta'])}{share_txt(bd[0])}.")
    cd = [x for x in m["channels"] if x["delta"] < 0][:1]
    if cd:
        add("Month to date", f"Channel with the biggest drop: {cd[0]['name']} {inr(cd[0]['delta'])}{share_txt(cd[0])}.")
    if m.get("cancels") and m["cancels"]["now"]["rate"] is not None:
        add("Month to date", f"Cancellations {m['cancels']['now']['n']} ({rate_txt(m['cancels']['now']['rate'])} of orders and cancellations).")
    if m.get("ratings") and m["ratings"]["now"]:
        rn = m["ratings"]["now"]
        add("Month to date", f"Average rating {rn['avg']:.2f} over {rn['n']} rated orders; BT {rn['bt']:.1f}%.")
    return out


def tables(rep):
    d, m = rep["day"], rep["mtd"]
    t = {"stores_day": d["stores"]["all"][:5] + d["stores"]["all"][-5:] if len(d["stores"]["all"]) > 10 else d["stores"]["all"],
         "channels_day": d["channels"][2], "brands_day": d["brands"][2], "regions_day": d["regions"][2],
         "stores_mtd": m["stores"]["all"][:5] + m["stores"]["all"][-5:] if len(m["stores"]["all"]) > 10 else m["stores"]["all"],
         "brands_mtd": m["brands"], "channels_mtd": m["channels"]}
    return t


def build(names, by_day, Y, cancels=None, ratings=None, kpt=None):
    rep = compute(names, by_day, Y, cancels, ratings, kpt)
    rep["rca"] = narrate(rep, names)
    rep["actions"] = [x["text"] for x in rep["rca"] if x["action"]]
    return rep


# ---------- outputs ----------
def mail_text(rep):
    lines = [f"Frozen Bottle: {rep['day_label']} and month to date", ""]
    last = None
    for x in rep["rca"]:
        if x["section"] != last:
            lines += ["", x["section"].upper()]
            last = x["section"]
        lines.append(f"- {x['text']}")
    if rep["actions"]:
        lines += ["", "ACTIONS"] + [f"- {a}" for a in rep["actions"]]
    lines += ["", "The attached dashboard has the filters and metrics."]
    return "\n".join(lines) + "\n"


def mail_html(rep):
    import html as H
    parts = [f"<h2 style='margin:0 0 4px'>Frozen Bottle: {H.escape(rep['day_label'])} and month to date</h2>",
             "<p style='color:#555;margin:0 0 12px'>Net sales, orders, cancellations, discounts and ratings, with the cause of each change. "
             "Ratings run one day behind sales. The attached dashboard has the filters and metrics.</p>"]
    d, m = rep["day"], rep["mtd"]
    cards = [("Net sales (yesterday)", inr(d["now"]["net"]), f"{pct(d['vs_lw'])} vs last week"),
             ("Orders (yesterday)", f"{int(d['now']['orders'])}", pct(d["orders_vs_lw"])),
             ("Average order (yesterday)", inr(d["aov_now"]), pct(d["aov_vs_lw"])),
             ("Net sales (month to date)", inr(m["now"]["net"]), f"{pct(m['vs_lm'])} vs last month")]
    parts.append("<table style='border-collapse:collapse;margin:8px 0 14px'><tr>" + "".join(
        f"<td style='padding:8px 14px;border:1px solid #ddd'><div style='color:#666;font-size:12px'>{H.escape(a)}</div>"
        f"<div style='font-size:18px;font-weight:bold'>{H.escape(b)}</div><div style='font-size:12px'>{H.escape(c)}</div></td>"
        for a, b, c in cards) + "</tr></table>")
    last = None
    for x in rep["rca"]:
        if x["section"] != last:
            if last is not None:
                parts.append("</ul>")
            parts.append(f"<h3 style='margin:14px 0 4px'>{H.escape(x['section'])}</h3><ul style='margin:0 0 4px'>")
            last = x["section"]
        style = " style='color:#b00020'" if x["action"] else ""
        parts.append(f"<li{style}>{H.escape(x['text'])}</li>")
    parts.append("</ul>")
    if rep["actions"]:
        parts.append("<h3 style='margin:14px 0 4px'>Actions</h3><ul>" + "".join(f"<li>{H.escape(a)}</li>" for a in rep["actions"]) + "</ul>")
    return "<html><body style='font-family:Arial,sans-serif;color:#111;max-width:720px'>" + "".join(parts) + "</body></html>"


def windows(Y):
    """The periods the dashboard shows, each with the periods it is compared with (start and end day, and the label)."""
    m_start, _ = month_bounds(Y)
    n = Y - m_start + 1
    pm_start, pm_len = month_bounds(m_start - 1)
    return {"yesterday": {"now": [Y, Y], "compare": [[Y - 7, Y - 7, "last week"], [Y - 1, Y - 1, "the day before"]]},
            "last7": {"now": [Y - 6, Y], "compare": [[Y - 13, Y - 7, "the previous 7 days"]]},
            "mtd": {"now": [m_start, Y], "compare": [[pm_start, pm_start + min(n, pm_len) - 1, "the same days last month"]]}}


def dashboard_payload(names, by_day, Y, cancels=None, ratings=None):
    """The data the dashboard filters: sales rows from the start of last month (or 13 days back) to yesterday, and the names."""
    lm_start, _ = month_bounds(month_bounds(Y)[0] - 1)
    start = min(lm_start, Y - 13)
    rows = []
    for d in range(start, Y + 1):
        agg = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0])
        for r in by_day.get(d, ()):
            k = (r["st"], r["b"], r["s"])
            g = agg[k]
            g[0] += r["net"]; g[1] += r["orders"]; g[2] += r["gross"]; g[3] += r["disc"]
        for (st, b, s), g in agg.items():
            rows.append([d, st, b, s, round(g[0], 2), round(g[1], 2), round(g[2], 2), round(g[3], 2)])
    stores = [{"i": i, "name": s.get("name", f"Store {i}"), "region": s.get("region", ""), "type": s.get("type", ""),
               "am": names.am_of_store(i)} for i, s in sorted(names.stores.items())]
    return {"Y": Y, "day_label": fmt_day(Y), "start": start, "windows": windows(Y), "stores": stores, "brands": names.brands, "regions": names.regions,
            "types": names.types, "sources": names.sources, "ams": names.ams, "rows": rows}


def dashboard_html(payload, template_path):
    with open(template_path, encoding="utf-8") as f:
        tpl = f.read()
    blob = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).replace("</", "<\\/")
    assert tpl.count("/*__DATA__*/null") == 1, "the dashboard template needs one data placeholder"
    return tpl.replace("/*__DATA__*/null", blob)


def load_inputs(data_dir, cancel=None, ratings=None, kpt=None):
    man = load_manifest(data_dir)
    return {"names": Names(man), "by_day": load_store_rows(data_dir), "last_day": man.get("last_day"),
            "cancels": load_cancels(cancel), "ratings": load_ratings(ratings), "kpt": load_kpt(kpt)}


def jsonable(o):
    """The report as plain JSON: tuple keys (bucket and store) become text, sets become lists."""
    if isinstance(o, dict):
        return {(" | ".join(map(str, k)) if isinstance(k, tuple) else str(k)): jsonable(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [jsonable(x) for x in o]
    if isinstance(o, set):
        return sorted(str(x) for x in o)
    return o


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True, help="the all-stores data folder")
    ap.add_argument("--out", default="exec-report")
    ap.add_argument("--cancel")
    ap.add_argument("--ratings")
    ap.add_argument("--kpt")
    ap.add_argument("--day", help="yesterday as YYYY-MM-DD (default: the manifest's last day)")
    ap.add_argument("--template", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "exec-dashboard-template.html"))
    a = ap.parse_args(argv)
    inp = load_inputs(a.data, a.cancel, a.ratings, a.kpt)
    Y = day_of(a.day) if a.day else inp["last_day"]
    if Y is None:
        sys.exit("No last day in the manifest; pass --day YYYY-MM-DD.")
    rep = build(inp["names"], inp["by_day"], Y, inp["cancels"], inp["ratings"], inp["kpt"])
    os.makedirs(a.out, exist_ok=True)
    payload = dashboard_payload(inp["names"], inp["by_day"], Y, inp["cancels"], inp["ratings"])
    files = {"exec-dashboard.html": dashboard_html(payload, a.template), "exec-mail.html": mail_html(rep),
             "exec-mail.txt": mail_text(rep)}
    for name, text in files.items():
        with open(os.path.join(a.out, name), "w", encoding="utf-8") as f:
            f.write(text)
    with open(os.path.join(a.out, "report.json"), "w", encoding="utf-8") as f:
        json.dump(jsonable(rep), f, ensure_ascii=False, indent=1)
    with gzip.open(os.path.join(a.out, "exec-summary.json.gz"), "wt", encoding="utf-8") as f:
        json.dump(jsonable(rep), f, ensure_ascii=False, separators=(",", ":"))
    print(f"Report for {rep['day_label']} written to {a.out}/ ({len(rep['rca'])} lines, {len(rep['actions'])} actions)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
