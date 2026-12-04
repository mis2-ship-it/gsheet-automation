"""The month of a monthly food cost file, from its name. Used by sync_food_cost.py (the names it saves) and by
build_food_cost_monthly.py (the names it reads), so the two always agree."""
import os
import re

MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]


def month_of_file_name(name):
    """'Nov 26.xlsx', 'Oct_26.xlsx', 'Oct-26 (1).xlsx', 'Copy of Nov 26.xlsx', 'October 2026.xlsx' and '2026-10.xlsx'
    all give the month as 'YYYY-MM'. Anything else (other types, lock files, other names) gives None."""
    base = os.path.basename(str(name)).strip()
    stem, ext = os.path.splitext(base)
    if ext.lower() != ".xlsx":
        return None
    s = re.sub(r"\s*\(\d+\)\s*$", "", stem)            # a Drive copy: "Oct 26 (1)"
    s = re.sub(r"^\s*copy of\s+", "", s, flags=re.IGNORECASE)
    s = re.sub(r"[_\-.]+", " ", s).strip()
    m = re.fullmatch(r"(\d{4}) (\d{1,2})", s)           # 2026-10
    if m:
        month = int(m.group(2))
        return f"{int(m.group(1)):04d}-{month:02d}" if 1 <= month <= 12 else None
    m = re.fullmatch(r"([A-Za-z]{3,9}) (\d{2}|\d{4})", s)  # Nov 26, October 2026
    if not m:
        return None
    word = m.group(1)[:3].lower()
    if word not in MONTHS:
        return None
    year = m.group(2) if len(m.group(2)) == 4 else "20" + m.group(2)
    return f"{year}-{MONTHS.index(word) + 1:02d}"
