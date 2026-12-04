#!/usr/bin/env python3
"""
Download the monthly food cost files from the Google Drive folder into food_cost/.

The folder is shared with the service account in GOOGLE_CREDENTIALS (the same account the other syncs use). Files are named
by month, for example "Nov 26.xlsx" or "June 26.xlsx". Other files in the folder (such as Google Sheets) are left out.

    python sync_food_cost.py --folder 1CDm6pQMhRTO6hTibxovI-s7akFDR4Hkz --out food_cost
"""
import argparse
import os
import re
import sys

import requests

DRIVE = "https://www.googleapis.com/drive/v3"
DEFAULT_FOLDER = "1CDm6pQMhRTO6hTibxovI-s7akFDR4Hkz"
from food_names import month_of_file_name


def month_of_name(name):
    """The month of a monthly file name (the same rule the builder uses)."""
    return month_of_file_name(name)


def local_name(month):
    """The name a month's file is saved under: "2026-11.xlsx". build_food_cost_monthly.py reads this name."""
    return f"{month}.xlsx"


def list_folder(get, folder_id):
    """All the files in the folder (every page). get(url, params) returns the parsed JSON."""
    files, page = [], None
    while True:
        params = {
            "q": f"'{folder_id}' in parents and trashed = false",
            "fields": "nextPageToken, files(id, name, mimeType, modifiedTime)",
            "pageSize": "200",
            "supportsAllDrives": "true",
            "includeItemsFromAllDrives": "true",
        }
        if page:
            params["pageToken"] = page
        data = get(f"{DRIVE}/files", params)
        files.extend(data.get("files", []))
        page = data.get("nextPageToken")
        if not page:
            return files


def monthly_files(files):
    """The monthly food cost files, as (file, month). Each month is kept once: the most recently changed file wins."""
    chosen = {}
    for f in files:
        month = month_of_name(f.get("name", ""))
        if not month:
            continue
        prev = chosen.get(month)
        if prev is None or str(f.get("modifiedTime", "")) > str(prev.get("modifiedTime", "")):
            chosen[month] = f
    return sorted(((f, m) for m, f in chosen.items()), key=lambda x: x[1])


def drive_token(creds):
    from google.auth.transport.requests import Request
    from google.oauth2.service_account import Credentials
    import json
    scopes = ["https://www.googleapis.com/auth/drive.readonly"]
    try:
        c = Credentials.from_service_account_info(json.loads(creds), scopes=scopes)
    except (json.JSONDecodeError, TypeError):
        c = Credentials.from_service_account_file(creds, scopes=scopes)
    c.refresh(Request())
    return c.token


def download(token, file_id, dest):
    r = requests.get(f"{DRIVE}/files/{file_id}", params={"alt": "media", "supportsAllDrives": "true"},
                     headers={"Authorization": f"Bearer {token}"}, timeout=300)
    r.raise_for_status()
    with open(dest, "wb") as f:
        f.write(r.content)
    return len(r.content)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--folder", default=DEFAULT_FOLDER)
    ap.add_argument("--out", default="food_cost")
    ap.add_argument("--creds", default=os.environ.get("GOOGLE_CREDENTIALS") or "service_account.json")
    a = ap.parse_args(argv)
    token = drive_token(a.creds)
    headers = {"Authorization": f"Bearer {token}"}

    def get(url, params):
        r = requests.get(url, params=params, headers=headers, timeout=120)
        if r.status_code == 404:
            raise SystemExit("The food cost folder was not found. Share it with the service account (Viewer).")
        r.raise_for_status()
        return r.json()

    os.makedirs(a.out, exist_ok=True)
    picks = monthly_files(list_folder(get, a.folder))
    if not picks:
        print("No monthly food cost files (named like 'Nov 26.xlsx') in the folder.")
        return 1
    for f, month in picks:
        dest = os.path.join(a.out, local_name(month))
        size = download(token, f["id"], dest)
        print(f"{month}: {f['name']} ({size:,} bytes)")
    print(f"{len(picks)} month(s) in {a.out}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
