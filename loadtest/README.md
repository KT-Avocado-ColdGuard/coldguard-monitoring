# ColdGuard 부하 시험

| 도구 | 보는 것 | 비고 |
|---|---|---|
| `mqtt_load.py` | 브로커 → 수집기 → MySQL 전체 처리량, PUBACK 지연 | 수집기 검사를 통과하는 telemetry(seq 증가·현재 시각) |
| emqtt-bench | 브로커 자체 연결·발행 한계 | 같은 내용 반복이라 수집기에선 중복/거부됨 — 브로커만 볼 때 사용 |

결과는 Grafana **ColdGuard 개발자용**(`/d/cg-dev`)의 **④ 부하 시험** 행와 `result_<대수>.csv`(10초마다 발행·PUBACK·p50/p95).

## 사전 준비 (팀 협조)
1. 부하 발생기 VM `coldguard-kt-load` (KT, tailnet 가입)
2. 시설 Mosquitto 계정 `loadgen` + ACL 한 줄:
   ```
   user loadgen
   topic write coldguard/site01/+/telemetry
   ```
3. Tailscale ACL: 부하 VM → `facility-01:8883` 허용
4. 파이프라인 시험 동안만 collector `DEVICES`에 시험 장비 추가: `fz01,fz101,...,fz1100` (끝나면 원복)
   — 추가 안 하면 수집기가 구독하지 않아 브로커까지만 시험됨

## 실행 (부하 VM에서)
```bash
pip install paho-mqtt
python3 mqtt_load.py --selfcheck ~/coldguard-apps          # 페이로드가 팀 검사 통과하는지
LOAD_PASS=... HOST=facility-01 CA=ca.crt ./run_steps.sh   # 100 → 500 → 1000대, 단계별 5분
# 하나만: LOAD_PASS=... python3 mqtt_load.py --host facility-01 --ca ca.crt --devices 100 --duration 300
```

브로커 한계만 (emqtt-bench):
```bash
docker run --rm emqx/emqtt-bench pub -h facility-01 -p 8883 --ssl --cacertfile ca.crt \
  -u loadgen -P "$LOAD_PASS" -c 1000 -I 1000 -q 1 -s 256 -t 'coldguard/site01/fz%i/telemetry'
```

## 볼 지표 (④ 부하 시험 행, 중앙은 ⑦ 행)
- **처리 못 따라감 /초** 가 계속 0보다 크면 수집기가 병목 (지금 수집기는 메시지마다 MySQL 새 연결)
- 브로커 버림 /초, 미전송 적재, 현장 노드 CPU, MySQL 쿼리/초
- 기준값(11/24, 장비 1대): MySQL 약 80쿼리/초, 노드 CPU 약 38%
