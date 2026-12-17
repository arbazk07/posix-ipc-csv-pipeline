#!/usr/bin/env bash
set -euo pipefail

ROWS="${1:-200000}"
TMP_BENCH=$(mktemp -d)
trap 'rm -rf "$TMP_BENCH"' EXIT

mkdir -p "$TMP_BENCH/in"
echo "[BENCH] Generating $ROWS synthetic IoT rows..."
python3 - "$TMP_BENCH/in/bench.csv" "$ROWS" <<'PY'
import sys
path, rows = sys.argv[1], int(sys.argv[2])
with open(path, "w", encoding="utf-8") as f:
    f.write("sensor_id,r1,r2,r3,r4,r5\n")
    for i in range(rows):
        sid = f"SN-{(i % 32) + 1:03d}"
        base = 40.0 + (i % 60)
        f.write(f"{sid},{base:.1f},{base-35.0:.1f},{base+35.0:.1f},50.0,55.5\n")
PY

make >/dev/null
for threads in 1 2 4 8; do
    OUT="$TMP_BENCH/out_$threads"
    START=$(date +%s%3N)
    ./dispatcher -i "$TMP_BENCH/in" -o "$OUT" -n "$threads" -q 32 >/dev/null
    END=$(date +%s%3N)
    MS=$(( END - START ))
    printf "threads=%d  rows=%d  elapsed=%dms\n" "$threads" "$ROWS" "$MS"
done
