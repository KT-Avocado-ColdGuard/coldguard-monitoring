#!/usr/bin/env python3
"""ColdGuard MQTT 부하 발생기 — 수집기 검사를 통과하는 telemetry를 장비 N대 × 초당 R건으로 발행.

emqtt-bench는 같은 내용을 반복해 보내 수집기에서 중복/거부되므로, 파이프라인 전체(브로커→수집기→MySQL) 시험은 이걸로 한다.
결과: 10초마다 발행·PUBACK 수와 PUBACK 지연 p50/p95를 출력하고 --csv 파일에 남긴다.

  pip install paho-mqtt
  LOAD_PASS=... python3 mqtt_load.py --host facility-01 --ca ca.crt --user loadgen --devices 100 --duration 300
  python3 mqtt_load.py --selfcheck ~/coldguard-apps     # 팀 앱의 telemetry 검사로 페이로드 확인
"""
import argparse, json, os, sys, threading, time
from datetime import datetime, timezone

def payload(site, device, seq, temp=-30.0):
    return {"site_id": site, "device_id": device, "seq": seq,
            "measured_at": datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
            "temp_c": temp, "setpoint_c": -30.0, "door_open": False, "cooling": True,
            "status": "high_temp" if temp > -25 else "normal"}

def devices(start, n):
    return [f"fz{i:02d}" for i in range(start, start + n)]

def selfcheck(apps):
    sys.path.insert(0, apps)
    from common.coldguard_protocol import telemetry, topic
    for d in devices(101, 3) + ["fz1100"]:
        for temp in (-30.0, -24.5):
            p = payload("site01", d, int(time.time() * 1000), temp)
            assert telemetry(json.loads(json.dumps(p)), topic("site01", d, "telemetry")) == p
    print("selfcheck ok: 팀 telemetry() 검사를 통과")

def pct(xs, q):
    xs = sorted(xs); return xs[min(len(xs) - 1, int(len(xs) * q))] * 1000 if xs else float("nan")

def main():
    a = argparse.ArgumentParser()
    a.add_argument("--selfcheck", metavar="APPS_DIR")
    a.add_argument("--host"); a.add_argument("--port", type=int, default=8883)
    a.add_argument("--ca", help="CA 인증서 (없으면 평문)"); a.add_argument("--user", default="loadgen")
    a.add_argument("--site", default="site01")
    a.add_argument("--devices", type=int, default=100); a.add_argument("--start", type=int, default=101, help="장비 번호 시작 (fz101~)")
    a.add_argument("--rate", type=float, default=1.0, help="장비당 초당 건수")
    a.add_argument("--duration", type=int, default=300); a.add_argument("--per-conn", type=int, default=50, help="연결 하나가 맡을 장비 수")
    a.add_argument("--csv", default="load_result.csv")
    o = a.parse_args()
    if o.selfcheck: return selfcheck(o.selfcheck)
    import paho.mqtt.client as mqtt

    devs = devices(o.start, o.devices)
    lock = threading.Lock(); sent = acked = 0; lat = []; inflight = {}; early = set()
    def on_publish(c, u, mid, rc=None, props=None):
        nonlocal acked
        with lock:
            t0 = inflight.pop((id(c), mid), None)
            if t0 is None: early.add((id(c), mid)); return   # 기록보다 PUBACK이 먼저 옴
            acked += 1; lat.append(time.monotonic() - t0)
    clients = []
    for i in range(0, len(devs), o.per_conn):
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"loadgen-{os.getpid()}-{i // o.per_conn}", clean_session=True)
        c.username_pw_set(o.user, os.environ["LOAD_PASS"])
        if o.ca: c.tls_set(ca_certs=o.ca)
        c.max_inflight_messages_set(1000); c.on_publish = on_publish
        c.connect(o.host, o.port, keepalive=60); c.loop_start()
        clients.append((c, devs[i:i + o.per_conn]))
    time.sleep(2)
    seq0 = int(time.time() * 1000)          # 재실행해도 seq가 겹치지 않게 ms 기준
    end = time.monotonic() + o.duration; tick = 1.0 / o.rate; n = 0; report = time.monotonic() + 10
    out = open(o.csv, "w"); out.write("time,devices,sent,acked,p50_ms,p95_ms\n")
    print(f"시작: 장비 {len(devs)}대 × {o.rate}/s = 초당 {len(devs) * o.rate:.0f}건, 연결 {len(clients)}개, {o.duration}초")
    while time.monotonic() < end:
        t = time.monotonic(); n += 1
        for c, ds in clients:
            for d in ds:
                body = json.dumps(payload(o.site, d, seq0 + n)); t0 = time.monotonic()
                info = c.publish(f"coldguard/{o.site}/{d}/telemetry", body, qos=1)   # 락 밖에서 (paho 내부 락과 교착 방지)
                with lock:
                    sent += 1; key = (id(c), info.mid)
                    if key in early: early.discard(key); acked += 1; lat.append(time.monotonic() - t0)
                    else: inflight[key] = t0
        if time.monotonic() >= report:
            with lock: s, k, l = sent, acked, lat[:]; lat.clear()
            line = f"{datetime.now():%H:%M:%S},{len(devs)},{s},{k},{pct(l, .5):.1f},{pct(l, .95):.1f}"
            print(line); out.write(line + "\n"); out.flush(); report += 10
        time.sleep(max(0, tick - (time.monotonic() - t)))
    time.sleep(3)
    print(f"끝: 발행 {sent}, PUBACK {acked}, 미확인 {sent - acked}")
    for c, _ in clients: c.loop_stop(); c.disconnect()

if __name__ == "__main__":
    main()
