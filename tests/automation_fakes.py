"""③ 자동화 시험용 가짜들: 예측 API · Slack 웹훅 · SMTP(MailHog 대신) · ① training · ④ monitoring.

다른 파트 코드가 아직 없어도 계약 모양 그대로 흉내 내서 ③ 의 흐름 전체를 시험한다.
가짜 ①(모델 별칭)과 가짜 API 는 같은 상태 파일(state.json)을 보므로 /reload 하면 바뀐 champion 이 보인다.
"""
from __future__ import annotations

import json
import os
import socketserver
import sqlite3
import tempfile
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

FAKE_TRAIN = '''
import json, os
from pathlib import Path

def run(model_type="random_forest"):
    p = Path(os.environ["FAKE_STATE"]); d = json.loads(p.read_text())
    if d.get("train_fails"):
        raise RuntimeError("가짜 학습 실패")
    ver = str(d["next"]); d["next"] += 1
    d["challenger"] = ver; d.setdefault("log", []).append(["train", ver, model_type])
    p.write_text(json.dumps(d)); return ver
'''

FAKE_REGISTRY = '''
import json, os
from pathlib import Path

def _rw(fn):
    p = Path(os.environ["FAKE_STATE"]); d = json.loads(p.read_text()); out = fn(d); p.write_text(json.dumps(d)); return out

def gate(ver):
    return _rw(lambda d: d.get("gate_result", "promote"))

def promote(ver):
    def f(d):
        if d.get("champion"):
            d["previous"] = d["champion"]
        d["champion"] = str(ver); d.setdefault("log", []).append(["promote", str(ver)])
    _rw(f)

def reject(ver):
    _rw(lambda d: d.setdefault("log", []).append(["reject", str(ver)]))

def rollback():
    def f(d):
        if not d.get("previous"):
            raise RuntimeError("previous 별칭이 없습니다")
        d["champion"] = d["previous"]; d.setdefault("log", []).append(["rollback", d["champion"]])
        return d["champion"]
    return _rw(f)

def make_bad_model():
    # ③ 이 ① 에 요청한 동작: 지금 champion 을 previous 로 옮긴 뒤 나쁜 버전을 champion 으로 (롤백하면 원래 champion 으로)
    def f(d):
        ver = str(d["next"]); d["next"] += 1
        d["previous"] = d.get("champion"); d["champion"] = ver; d["bad"] = ver
        d.setdefault("log", []).append(["bad", ver])
        return ver
    return _rw(f)
'''

FAKE_DRIFT = '''
import json, os, sqlite3
from datetime import datetime, timezone
from pathlib import Path

def run_drift(day, current_path):
    d = json.loads(Path(os.environ["FAKE_STATE"]).read_text())
    assert Path(current_path).exists(), current_path
    share = d.get("drift_share", {}).get(str(day), 0.1)
    detected = share >= 0.25
    con = sqlite3.connect(os.environ["OPS_DB"])
    con.execute("INSERT INTO drift (ts, day, drift_share, detected, report_path) VALUES (?,?,?,?,?)",
                (datetime.now(timezone.utc).isoformat(timespec="seconds"), str(day), share, int(detected),
                 f"reports/drift_{day}.html"))
    con.commit(); con.close()
    d.setdefault("log", []).append(["drift", str(day)])
    Path(os.environ["FAKE_STATE"]).write_text(json.dumps(d))
    return detected
'''

SCHEMA = """
CREATE TABLE IF NOT EXISTS predictions (ts TEXT, block_id TEXT, day INTEGER, anomaly_prob REAL,
                                        is_anomaly INTEGER, model_version TEXT);
CREATE TABLE IF NOT EXISTS labels (block_id TEXT, day INTEGER, label INTEGER, arrived_ts TEXT);
CREATE TABLE IF NOT EXISTS alerts (ts TEXT, kind TEXT, message TEXT, sent_to TEXT);
CREATE TABLE IF NOT EXISTS drift (ts TEXT, day TEXT, drift_share REAL, detected INTEGER, report_path TEXT,
                                  recall REAL, pred_rate REAL, true_rate REAL);
"""


class _Server:
    def __init__(self, handler):
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.httpd.daemon_threads = True
        self.port = self.httpd.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


class FakeSlack(_Server):
    """/alerts, /pipeline 로 온 메시지를 모은다."""

    def __init__(self):
        self.got: list[tuple[str, str]] = []
        got = self.got

        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                got.append((self.path.strip("/"), body["text"]))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *a):
                pass

        super().__init__(H)

    def texts(self, channel: str) -> list[str]:
        return [t for c, t in self.got if c == channel]


class FakeSmtp:
    """메일 내용을 모으는 아주 작은 SMTP 서버 (MailHog 대신)."""

    def __init__(self):
        self.mails: list[str] = []
        mails = self.mails

        class H(socketserver.StreamRequestHandler):
            def handle(self):
                self.wfile.write(b"220 fake ESMTP\r\n")
                data = None
                while True:
                    line = self.rfile.readline()
                    if not line:
                        return
                    if data is not None:
                        if line in (b".\r\n", b".\n"):
                            mails.append(b"".join(data).decode("utf-8", "replace"))
                            data = None
                            self.wfile.write(b"250 queued\r\n")
                        else:
                            data.append(line)
                        continue
                    cmd = line.strip().upper()
                    if cmd.startswith(b"EHLO"):
                        self.wfile.write(b"250-fake\r\n250 8BITMIME\r\n")
                    elif cmd.startswith(b"DATA"):
                        data = []
                        self.wfile.write(b"354 go\r\n")
                    elif cmd.startswith(b"QUIT"):
                        self.wfile.write(b"221 bye\r\n")
                        return
                    else:
                        self.wfile.write(b"250 ok\r\n")

        self.server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), H)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class FakeApi(_Server):
    """② 예측 API 흉내: /health(down 이면 503), /model, /reload. 버전은 상태 파일의 champion."""

    def __init__(self, state: Path):
        self.state = state
        self.reloads = 0
        api = self

        class H(BaseHTTPRequestHandler):
            def _json(self, code, body):
                raw = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                d = json.loads(api.state.read_text())
                if d.get("api_down"):
                    return self._json(503, {"detail": "model not loaded"})
                if self.path == "/health":
                    return self._json(200, {"status": "ok", "model_version": d.get("served")})
                if self.path == "/model":
                    return self._json(200, {"name": "hdfs-anomaly", "alias": "champion",
                                            "version": d.get("served"), "threshold": 0.5})
                self._json(404, {})

            def do_POST(self):
                d = json.loads(api.state.read_text())
                if d.get("api_down"):
                    return self._json(503, {"detail": "down"})
                if self.path == "/reload":
                    api.reloads += 1
                    d["served"] = d.get("champion")
                    api.state.write_text(json.dumps(d))
                    return self._json(200, {"model_version": d["served"]})
                self._json(404, {})

            def log_message(self, *a):
                pass

        super().__init__(H)


class World:
    """임시 프로젝트 폴더 + 가짜 서버 전부. env 를 바꾸고 settings 를 다시 읽는다."""

    def __init__(self, demo: bool = False):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        for pkg, files in {"training": {"train.py": FAKE_TRAIN, "registry.py": FAKE_REGISTRY},
                           "monitoring": {"drift.py": FAKE_DRIFT}}.items():
            (self.dir / pkg).mkdir()
            (self.dir / pkg / "__init__.py").write_text("")
            for name, src in files.items():
                (self.dir / pkg / name).write_text(src)
        (self.dir / "data").mkdir()
        (self.dir / "db").mkdir()
        self.state = self.dir / "state.json"
        self.reset()
        self.slack, self.smtp, self.api = FakeSlack(), FakeSmtp(), FakeApi(self.state)
        self.db = self.dir / "db" / "ops.db"
        self.env = {
            "PROJECT_DIR": str(self.dir), "OPS_DB": str(self.db), "DATA_DIR": str(self.dir / "data"),
            "FAKE_STATE": str(self.state), "API_URL": self.api.url, "HTTP_TIMEOUT_SEC": "3",
            "SLACK_WEBHOOK_ALERTS": f"{self.slack.url}/alerts", "SLACK_WEBHOOK_PIPELINE": f"{self.slack.url}/pipeline",
            "SLACK_WEBHOOK_URL": "", "SMTP_HOST": "127.0.0.1", "SMTP_PORT": str(self.smtp.port),
            "ALERT_EMAIL_TO": "team@example.test", "DEMO_MODE": "1" if demo else "0",
        }
        self._old = {k: os.environ.get(k) for k in self.env}
        os.environ.update(self.env)
        self.make_db()

    def reset(self, **extra):
        d = {"next": 4, "champion": "3", "previous": "2", "served": "3", "log": []}
        d.update(extra)
        self.state.write_text(json.dumps(d))

    def read(self) -> dict:
        return json.loads(self.state.read_text())

    def patch(self, **kv):
        d = self.read()
        d.update(kv)
        self.state.write_text(json.dumps(d))

    def make_db(self):
        if self.db.exists():
            self.db.unlink()
        con = sqlite3.connect(self.db)
        con.executescript(SCHEMA)
        con.commit()
        con.close()

    def add_predictions(self, start: datetime, n: int, anomalies: int, version: str, day=5,
                        span: timedelta = timedelta(minutes=5), ts_format: str = "iso"):
        """start 부터 span 안에 n 건을 고르게 넣는다. 앞쪽 anomalies 건이 이상."""
        con = sqlite3.connect(self.db)
        rows = []
        for i in range(n):
            ts = start + span * (i / max(n, 1))
            text = {"iso": ts.isoformat(timespec="seconds"),
                    "z": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "naive": ts.strftime("%Y-%m-%d %H:%M:%S"),
                    "epoch": str(ts.timestamp())}[ts_format]
            bad = i < anomalies
            rows.append((text, f"blk_{version}_{i}", day, 0.9 - i * 0.001 if bad else 0.01, int(bad), version))
        con.executemany("INSERT INTO predictions VALUES (?,?,?,?,?,?)", rows)
        con.commit()
        con.close()

    def alerts(self, kind: str | None = None) -> list[sqlite3.Row]:
        con = sqlite3.connect(self.db)
        con.row_factory = sqlite3.Row
        q = "SELECT * FROM alerts" + (" WHERE kind=?" if kind else "") + " ORDER BY rowid"
        rows = con.execute(q, (kind,) if kind else ()).fetchall()
        con.close()
        return rows

    def write_day_file(self, day: str):
        from common.checks import day_file  # noqa: import 경로는 시험 파일이 맞춘다
        day_file(self.dir / "data", day).write_text("block_id,seq,E1,label\nb1,1,0,0\n")

    def close(self):
        for k, v in self._old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        self.slack.close()
        self.smtp.close()
        self.api.close()
        self.tmp.cleanup()


def utc(*a) -> datetime:
    return datetime(*a, tzinfo=timezone.utc)
