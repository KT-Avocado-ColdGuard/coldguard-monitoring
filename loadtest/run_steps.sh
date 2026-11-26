#!/bin/sh
# 부하 단계 100 → 500 → 1,000대 (장비당 초당 1건, 단계마다 5분, 사이 1분 휴식). 결과: result_<대수>.csv
# 사용: LOAD_PASS=... HOST=facility-01 CA=ca.crt ./run_steps.sh
set -e
for n in ${STEPS:-100 500 1000}; do
  echo "== $n대 시작 $(date +%T) — Grafana ④ 부하 시험 화면에서 확인"
  python3 mqtt_load.py --host "$HOST" --ca "$CA" --devices "$n" --rate "${RATE:-1}" --duration "${DURATION:-300}" --csv "result_$n.csv"
  sleep 60
done
