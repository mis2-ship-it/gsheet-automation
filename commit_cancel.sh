#!/usr/bin/env bash
# Stores this run's cancelled orders and items, commits, and pushes. If the push is rejected because another job pushed first,
# it takes the latest stored files from the branch, adds this run's rows again, and tries again (up to 5 times).
#   usage: commit_cancel.sh <new invoices csv> <new items csv> "<commit message>" [<day to report: YYYY-MM-DD>]
# It writes changed=true or changed=false to $GITHUB_OUTPUT, so a later step can refresh the dashboard only when data changed.
set -uo pipefail
NEW_INV="$1"; NEW_ITEMS="$2"; MSG="$3"; DAY="${4:-}"
BRANCH="${GITHUB_REF_NAME:-main}"
KEEP="$(mktemp -d)"
cp "$NEW_INV" "$NEW_ITEMS" "$KEEP/"
set_output() { if [ -n "${GITHUB_OUTPUT:-}" ]; then echo "changed=$1" >> "$GITHUB_OUTPUT"; fi; }
report() {
  python3 - "$DAY" << 'PY'
import csv, gzip, sys
day = sys.argv[1]
rows = list(csv.DictReader(gzip.open("data/cancel_orders.csv.gz", "rt", encoding="utf-8", newline="")))
latest = max((r["Date"] for r in rows), default="(none)")
extra = f", {sum(1 for r in rows if r['Date'] == day)} for {day}" if day else ""
print(f"Stored file: {len(rows)} orders, latest day {latest}{extra}")
PY
}
git config user.name "github-actions[bot]"
git config user.email "41898282+github-actions[bot]@users.noreply.github.com"
for attempt in 1 2 3 4 5; do
  python3 merge_cancel.py --new "$NEW_INV" --master data/cancel_orders.csv.gz || exit 1
  python3 merge_cancel.py --new "$NEW_ITEMS" --master data/cancel_items.csv.gz --key "Invoice No,Branch,Date,Line" || exit 1
  git add data/cancel_orders.csv.gz data/cancel_items.csv.gz
  if git diff --cached --quiet; then
    echo "No new cancelled orders to store."; report; set_output false; exit 0
  fi
  git commit -q -m "$MSG" || exit 1
  if git push -q origin "HEAD:$BRANCH"; then
    echo "Stored and pushed (attempt $attempt)."; report; set_output true; exit 0
  fi
  echo "Push rejected on attempt $attempt: another job pushed first. Taking the latest stored files and adding this run's rows again."
  git reset -q --hard HEAD~1 || exit 1
  git fetch -q origin "$BRANCH" || exit 1
  git reset -q --hard "origin/$BRANCH" || exit 1
  cp "$KEEP/$(basename "$NEW_INV")" "$NEW_INV" && cp "$KEEP/$(basename "$NEW_ITEMS")" "$NEW_ITEMS" || exit 1
  sleep $((attempt * 15))
done
echo "Could not push the cancelled orders after 5 attempts."
exit 1
