"""가짜 수집기/제어기 — 개발 담당 규격(11/20)의 /metrics와 한 줄 JSON 로그를 흉내 냄. 실제 앱이 오면 삭제.
ROLE=collector(:9201) / controller(:9202)"""
import json, math, os, random, threading, time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

ROLE = os.environ.get("ROLE", "collector")
SITE = os.environ.get("SITE", "site01")
DEVICES = os.environ.get("DEVICES", "fz01,fz02,fz03").split(",")
start = time.time()
msgs = {"stored": 0, "duplicate": 0, "rejected": 0}
cmds = {"approved": 0, "blocked": 0}


def temp(i, t):
    base = -29.5 + math.sin(t / 60 + i) * 0.5 + random.uniform(-0.1, 0.1)
    if i == len(DEVICES) - 1:  # 마지막 냉동고: 10분 주기로 문 열림 → 0.04℃/초 상승
        base += max(0, (t % 600) - 240) * 0.04
    return base


def collector(t):
    out, now = [], time.time()
    rows = {}
    for i, d in enumerate(DEVICES):
        c = temp(i, t)
        lost = i == 1 and (t % 900) > 780  # 두 번째 냉동고: 15분마다 2분 수신 끊김
        rising = i == len(DEVICES) - 1 and (t % 600) > 240
        ttd = float("nan") if lost or not rising else max(0.0, (-25 - c) / 0.04)
        alarm = 3 if lost else 2 if c > -25 else 1 if rising and ttd <= 120 else 0
        rows[d] = dict(temperature_celsius=c, time_to_danger_seconds=ttd,
                       last_measurement_timestamp_seconds=now - (t % 900 - 780 if lost else random.uniform(0, 1)),
                       data_available=0 if lost else 1, alarm=alarm)
    for k in rows[DEVICES[0]]:
        out.append(f"# TYPE coldguard_freezer_{k} gauge")
        out += [f'coldguard_freezer_{k}{{site="{SITE}",device="{d}"}} {r[k]}' for d, r in rows.items()]
    msgs["stored"] += len(DEVICES) * 15
    msgs["duplicate"] += random.random() < 0.2
    msgs["rejected"] += random.random() < 0.1
    out.append("# TYPE coldguard_collector_messages_total counter")
    out += [f'coldguard_collector_messages_total{{result="{r}"}} {n}' for r, n in msgs.items()]
    out += ["# TYPE coldguard_collector_db_up gauge", "coldguard_collector_db_up 1",
            "# TYPE coldguard_collector_mqtt_up gauge", f"coldguard_collector_mqtt_up {0 if (t % 900) > 840 else 1}"]
    return out


def controller(t):
    cmds["approved"] += random.random() < 0.3
    cmds["blocked"] += random.random() < (0.6 if (t % 600) > 480 else 0.05)  # 주기적으로 차단 급증
    return ["# TYPE coldguard_command_approved_total counter", f'coldguard_command_approved_total{{site="{SITE}"}} {cmds["approved"]}',
            "# TYPE coldguard_command_blocked_total counter", f'coldguard_command_blocked_total{{site="{SITE}"}} {cmds["blocked"]}']


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def logs():  # 수집기: state_changed(logged_at + at), 제어기: command_decision(at)
    prev = {}
    while True:
        time.sleep(5)
        t = time.time() - start
        if ROLE == "collector":
            for i, d in enumerate(DEVICES):
                a = 1 if i == len(DEVICES) - 1 and (t % 600) > 300 else 0
                if prev.get(d) != a and a:
                    print(json.dumps({"event": "state_changed", "logged_at": utc(), "site_id": SITE, "device_id": d,
                                      "event_type": "early_warning", "severity": "warning", "temp_c": round(temp(i, t), 1),
                                      "predicted_sec": 110, "detail": "120초 이내 -25°C 도달 예상", "at": utc()}), flush=True)
                prev[d] = a
        else:
            ok = random.random() > 0.3
            print(json.dumps({"event": "command_decision", "at": utc(), "site_id": SITE, "device_id": random.choice(DEVICES),
                              "cmd_id": f"c{int(time.time()*1000)}", "result": "accepted" if ok else "rejected",
                              "reason": None if ok else random.choice(["expired", "locked", "duplicate", "out_of_range"]),
                              "decided_at": utc()}), flush=True)


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        t = time.time() - start
        body = ("\n".join(collector(t) if ROLE == "collector" else controller(t)) + "\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


threading.Thread(target=logs, daemon=True).start()
HTTPServer(("", 9201 if ROLE == "collector" else 9202), H).serve_forever()
