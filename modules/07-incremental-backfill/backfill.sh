#!/bin/bash
# 기간 백필: 날짜를 하루씩 돌며 일 배치를 실행합니다.
# 사용: bash /modules/07-incremental-backfill/backfill.sh 2026-11-01 2026-11-07
set -euo pipefail
start=$1; end=$2
d=$start
while [[ "$d" < "$end" || "$d" == "$end" ]]; do
  spark-submit /modules/07-incremental-backfill/lab07_daily_load.py --date "$d" 2>&1 | grep -E "^\[|Error|Exception" || true
  d=$(date -d "$d + 1 day" +%F)
done
