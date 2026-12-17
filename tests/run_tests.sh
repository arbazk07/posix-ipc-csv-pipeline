#!/usr/bin/env bash
set -euo pipefail

TMP_BASE=$(mktemp -d)
trap 'rm -rf "$TMP_BASE"' EXIT

echo "[TEST 1] Standard dataset execution + IPC cleanup check"
OUT1="$TMP_BASE/out1"
./dispatcher -i ./data -o "$OUT1" -n 4 -q 16
test -f "$OUT1/report.csv"
test -f "$OUT1/report.txt"
grep -q "^sensor_id,moving_average,reading_count,anomaly_count" "$OUT1/report.csv"
grep -q "^TOTAL_ROWS,," "$OUT1/report.csv"
# Verify no leftover IPC entries from this run
if ls /tmp/os_proj_fifo_* >/dev/null 2>&1; then
    echo "FAIL: leaked FIFO in /tmp" >&2
    exit 1
fi
if ls /dev/shm/os_proj_shm_* >/dev/null 2>&1; then
    echo "FAIL: leaked shared memory in /dev/shm" >&2
    exit 1
fi
echo "  PASS"

echo "[TEST 2] Deterministic math & anomaly verification"
IN2="$TMP_BASE/in2"
OUT2="$TMP_BASE/out2"
mkdir -p "$IN2"
cat > "$IN2/sample.csv" <<'EOF'
sensor_id,r1,r2,r3,r4
# comment line should be ignored

SN-TEST,5.0,50.0,95.0,50.0
SN-TEST,20.0,30.0
BAD-LINE-ONLY-ONE-COL
EOF
./dispatcher -i "$IN2" -o "$OUT2" -n 2 -q 4
# Total = 5+50+95+50+20+30 = 250 / 6 = 41.67, anomalies = 2 (5.0 < 10 and 95.0 > 90)
grep -q "^SN-TEST,41.67,6,2$" "$OUT2/report.csv"
grep -q "^TOTAL_ROWS,,2,$" "$OUT2/report.csv"
echo "  PASS"

echo "[TEST 3] Concurrent pipeline runs with PID-scoped IPC"
OUT3A="$TMP_BASE/out3a"
OUT3B="$TMP_BASE/out3b"
./dispatcher -i ./data -o "$OUT3A" -n 2 -q 8 &
PID_A=$!
./dispatcher -i ./data -o "$OUT3B" -n 2 -q 8 &
PID_B=$!
wait "$PID_A"
wait "$PID_B"
diff -u "$OUT3A/report.csv" "$OUT3B/report.csv"
echo "  PASS"

echo "[TEST 4] Empty input directory fails gracefully with zero IPC leaks"
IN4="$TMP_BASE/empty_in"
OUT4="$TMP_BASE/out4"
mkdir -p "$IN4"
set +e
./dispatcher -i "$IN4" -o "$OUT4" -n 2 -q 4 >/dev/null 2>&1
RC=$?
set -e
if [ "$RC" -eq 0 ]; then
    echo "FAIL: expected non-zero exit on empty input dir" >&2
    exit 1
fi
if ls /tmp/os_proj_fifo_* >/dev/null 2>&1 || ls /dev/shm/os_proj_shm_* >/dev/null 2>&1; then
    echo "FAIL: leaked IPC after failure" >&2
    exit 1
fi
echo "  PASS"

echo "ALL INTEGRATION TESTS PASSED!"
