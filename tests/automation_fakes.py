"""③ 자동화 시험용 가짜들: 예측 API · Slack 웹훅 · SMTP(MailHog 대신) · ① training · ④ monitoring.

다른 파트 코드가 아직 없어도 계약 모양 그대로 흉내 내서 ③ 의 흐름 전체를 시험한다.
가짜 ①(모델 별칭)과 가짜 API 는 같은 상태 파일(state.json)을 보므로 /reload 하면 바뀐 champion 이 보인다.
"""
from __future__ import annotations

import base64
import importlib
import json
import os
import socketserver
import sqlite3
import sys
import tempfile
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FAKE_PKGS = ("training", "monitoring")   # World 가 임시 폴더에 가짜로 만드는 ①·④ 패키지

FAKE_TRAIN = '''
import json, os
from pathlib import Path

def run(model_type="random_forest", until_day="-", retrain_dir=None):
    """training_funcs v2: until_day 를 안 주면 "-", retrain_dir 를 안 주면 None 으로 기록."""
    if until_day != "-" and retrain_dir is not None:
        raise ValueError("until_day 와 retrain_dir 는 같이 쓸 수 없습니다")
    p = Path(os.environ["FAKE_STATE"]); d = json.loads(p.read_text())
    if d.get("train_fails"):
        raise RuntimeError("가짜 학습 실패")
    if d.get("train_sleep"):  # 멈춘 학습 흉내 (태스크 시간 제한 시험)
        import time; time.sleep(d["train_sleep"])
    if retrain_dir is not None and not (Path(retrain_dir) / "learn.csv").exists():
        raise FileNotFoundError(f"재학습 폴더에 learn.csv 가 없습니다: {retrain_dir}")
    ver = str(d["next"]); d["next"] += 1
    d["challenger"] = ver
    d.setdefault("log", []).append(["train", ver, model_type, until_day, None if retrain_dir is None else str(retrain_dir)])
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

def status():
    d = json.loads(Path(os.environ["FAKE_STATE"]).read_text())
    return {"champion": d.get("champion"), "previous": d.get("previous"), "challenger": d.get("challenger")}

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
from datetime import datetime, timedelta, timezone
from pathlib import Path

def _stamp(con):
    # ④ 처럼 UTC 'YYYY-MM-DD HH:MM:SS'. 시험은 고정 시각(T0)으로 판정을 넣으므로 실제 시계를 쓰면
    # 그 날짜가 지난 뒤에 "잰 시각이 다음 바퀴 판정보다 늦다"가 되어 시험이 깨진다 → 마지막 판정 1초 뒤로 쓴다
    row = con.execute("SELECT ts FROM predictions ORDER BY rowid DESC LIMIT 1").fetchone()
    try:
        last = datetime.fromisoformat(str(row[0]).replace("Z", "+00:00")) if row else None
    except ValueError:
        last = None
    if last is None:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    last = last if last.tzinfo else last.replace(tzinfo=timezone.utc)
    return (last + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")

def run_drift(day, current_path):
    d = json.loads(Path(os.environ["FAKE_STATE"]).read_text())
    assert Path(current_path).exists(), current_path
    share = d.get("drift_share", {}).get(str(day), 0.1)
    detected = share >= 0.25
    con = sqlite3.connect(os.environ["OPS_DB"])
    ts = _stamp(con)
    con.execute("INSERT INTO drift (ts, day, drift_share, detected, report_path) VALUES (?,?,?,?,?)",
                (ts, str(day), share, int(detected), f"reports/drift_{day}.html"))
    items = d.get("drift_items", {}).get(str(day))   # [[이름, 1/0/None], ...] ④ drift_items 표 흉내
    if items is not None:
        con.execute("CREATE TABLE IF NOT EXISTS drift_items (ts TEXT NOT NULL, day TEXT NOT NULL, kind TEXT NOT NULL, "
                    "name TEXT NOT NULL, ref_value REAL, cur_value REAL, distance REAL NOT NULL, threshold REAL, exceeded INTEGER)")
        con.executemany("INSERT INTO drift_items (ts, day, kind, name, distance, threshold, exceeded) VALUES (?,?,?,?,?,?,?)",
                        [(ts, str(day), "flow", n, 0.1, None if e is None else 0.05, e) for n, e in items])
    con.commit(); con.close()
    d.setdefault("log", []).append(["drift", str(day)])
    Path(os.environ["FAKE_STATE"]).write_text(json.dumps(d))
    return detected
'''

FAKE_RETRAIN_DATA = '''
import json, os
from pathlib import Path

class ReviewNotReady(RuntimeError):
    pass

def _rw(fn):
    p = Path(os.environ["FAKE_STATE"]); d = json.loads(p.read_text()); out = fn(d); p.write_text(json.dumps(d)); return out

def champion_decisions(con, days=None):
    return {"rows": con.execute("SELECT COUNT(*) FROM predictions").fetchone()[0]}

def review_labels(con):
    return {}

def build(batch, decisions, review, folder=None):
    """state review_missing: 정답이 아직 덜 온 배치 번호 목록 (문자열)."""
    def f(d):
        d.setdefault("log", []).append(["retrain_build", int(batch)])
        return list(d.get("review_missing", [])), d.get("build_sleep", 0)
    missing, sleep = _rw(f)
    if sleep:  # 멈춘 준비 흉내 (작업 시간 제한 시험)
        import time; time.sleep(sleep)
    if str(int(batch)) in missing:
        raise ReviewNotReady(f"배치 {int(batch)} 검수 정답 0/10 건")
    return {"batch": int(batch), "folder": folder}

def save(data, folder=None):
    folder = Path(folder or Path(os.environ["DATA_DIR"]) / "retrain" / f"batch_{data['batch']:02d}")
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "learn.csv").write_text("BlockId,Features,Label\\n")
    (folder / "val.csv").write_text("BlockId,Features,Label\\n")
    (folder / "summary.json").write_text(json.dumps({"batch": data["batch"]}))
    _rw(lambda d: d.setdefault("log", []).append(["retrain_save", str(folder)]))
    return folder
'''

FAKE_RECORD = '''
import json, os
from pathlib import Path

def log_retrain_data(version, folder, client=None):
    p = Path(os.environ["FAKE_STATE"]); d = json.loads(p.read_text())
    d.setdefault("log", []).append(["record", str(version), str(folder)]); p.write_text(json.dumps(d))
'''

FAKE_BASELINE = '''
import json, os
from pathlib import Path

def build_retrain(model_version, folder):
    return {"version": str(model_version), "folder": str(folder)}

def save_to_mlflow(base, client=None):
    p = Path(os.environ["FAKE_STATE"]); d = json.loads(p.read_text())
    d.setdefault("log", []).append(["baseline", base["version"], base["folder"]]); p.write_text(json.dumps(d))
'''

FAKE_SENDER = '''
# 가짜 ② streamer/send.py: 받은 인자·환경·보낼 파일 내용을 send_log.json 에 적는다 (API 는 부르지 않는다)
import argparse, csv, json, os, sys
from pathlib import Path

ap = argparse.ArgumentParser()
src = ap.add_mutually_exclusive_group(required=True)
src.add_argument("--day", type=int)
src.add_argument("--file")
ap.add_argument("--data-dir", default="data")
ap.add_argument("--rate", type=float, default=10.0)
ap.add_argument("--api", default="http://localhost:8000")
ap.add_argument("--label-delay", type=float, default=30.0)
a = ap.parse_args()
path = Path(a.file) if a.file else Path(a.data_dir) / f"day_{a.day:02d}.csv"
with path.open(newline="", encoding="utf-8") as f:
    rows = list(csv.DictReader(f))
log = Path(os.environ["FAKE_SEND_LOG"])
calls = json.loads(log.read_text()) if log.exists() else []
calls.append({"argv": sys.argv[1:], "ops_db": os.environ.get("OPS_DB"), "db_path": os.environ.get("DB_PATH"),
              "cwd": os.getcwd(), "file": path.name, "blocks": [r["block_id"] for r in rows]})
log.write_text(json.dumps(calls))
sys.exit(int(os.environ.get("FAKE_SEND_EXIT", "0")))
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
    """메일 내용을 모으는 아주 작은 SMTP 서버 (MailHog 대신).

    AUTH PLAIN 로그인을 받아 logins 에 (계정, 비밀번호) 를 모은다. password 를 정하면 다르면 535 로 거절한다.
    STARTTLS 는 내세우지 않는다 (암호화 경로는 smtplib 를 바꿔 끼워 시험한다).
    """

    def __init__(self):
        self.mails: list[str] = []
        self.logins: list[tuple[str, str]] = []
        self.password: str | None = None
        mails, fake = self.mails, self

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
                        self.wfile.write(b"250-fake\r\n250-AUTH PLAIN\r\n250 8BITMIME\r\n")
                    elif cmd.startswith(b"AUTH PLAIN "):
                        raw = base64.b64decode(line.strip().split(b" ", 2)[2]).decode("utf-8")
                        _, user, password = raw.split("\0", 2)
                        fake.logins.append((user, password))
                        ok = fake.password is None or password == fake.password
                        self.wfile.write(b"235 ok\r\n" if ok else b"535 5.7.8 bad credentials\r\n")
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


class FakeD1(_Server):
    """Cloudflare D1 HTTP API 흉내: POST /client/v4/accounts/{acc}/d1/database/{db}/query 의 SQL 을 sqlite3 로 실행.
    받은 요청(경로·Authorization·본문)을 모두 남긴다. echo_token=True 면 오류 응답에 토큰을 일부러 되돌려 준다."""

    def __init__(self, account: str = "acc123", database: str = "db456", token: str = "tok-SECRET-789"):
        self.account, self.database, self.token = account, database, token
        self.con = sqlite3.connect(":memory:", check_same_thread=False)
        self.con.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        self.calls: list[dict] = []
        self.fail: tuple[int, str] | None = None
        d1 = self

        class H(BaseHTTPRequestHandler):
            def _json(self, code, body):
                raw = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self):
                raw = self.rfile.read(int(self.headers["Content-Length"])).decode("utf-8")
                d1.calls.append({"path": self.path, "auth": self.headers.get("Authorization"), "body": raw})
                if self.path != f"/client/v4/accounts/{d1.account}/d1/database/{d1.database}/query":
                    return self._json(404, {"success": False, "errors": [{"code": 7404, "message": "not found"}]})
                if self.headers.get("Authorization") != f"Bearer {d1.token}" or d1.fail:
                    code, msg = d1.fail or (401, "Authentication error")
                    return self._json(code, {"success": False, "errors": [{"code": 10000, "message": msg}]})
                body = json.loads(raw)
                try:
                    with d1.lock:
                        cur = d1.con.execute(body["sql"], body.get("params") or [])
                        rows = [dict(r) for r in cur.fetchall()] if cur.description else []
                        d1.con.commit()
                except sqlite3.Error as error:
                    return self._json(400, {"success": False, "errors": [{"code": 7500, "message": str(error)}]})
                self._json(200, {"success": True, "errors": [], "messages": [],
                                 "result": [{"results": rows, "success": True, "meta": {"changes": cur.rowcount}}]})

            def log_message(self, *a):
                pass

        super().__init__(H)

    @property
    def base(self) -> str:
        return f"{self.url}/client/v4"

    def env(self) -> dict:
        return {"CF_ACCOUNT_ID": self.account, "D1_DATABASE_ID": self.database, "CF_API_TOKEN": self.token,
                "CF_API_BASE": self.base}

    def rows(self, sql: str, *params) -> list[dict]:
        with self.lock:
            return [dict(r) for r in self.con.execute(sql, params)]



class FakeHub(_Server):
    """뷰엉이 허브 서버 사본 API 흉내 (hub/dashlocal.py 와 같은 길·머리·검사).

    PUT /api/dash/local/db (gzip 된 sqlite) · PUT /api/dash/local/replay · GET /api/dash/local/reports · PUT /api/dash/local/reports/<이름>.
    X-Dash-Key 가 맞아야 하고, 받은 요청(방법·길·머리·크기)을 모두 남긴다. echo_key=True 면 401 문구에 열쇠를 일부러 되돌려 준다."""

    def __init__(self, key: str = "vhd_TEST-KEY-SECRET-123"):
        import gzip as _gzip
        import hashlib as _hashlib
        import re as _re

        self.key = key
        self.calls: list[dict] = []
        self.db: bytes | None = None          # 마지막으로 받은 sqlite (gzip 푼 것)
        self.replay: dict | None = None
        self.reports: dict[str, bytes] = {}
        self.echo_key = False
        self.fail: tuple[int, str] | None = None   # 모든 요청을 이 응답으로 (예: (503, "점검 중"))
        hub = self

        class H(BaseHTTPRequestHandler):
            def _json(self, code, body):
                raw = json.dumps(body, ensure_ascii=False).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _gate(self, method) -> bytes | None:
                n = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(n) if n else b""
                hub.calls.append({"method": method, "path": self.path, "headers": dict(self.headers.items()),
                                  "size": len(body), "body": body})
                if hub.fail:
                    self._json(hub.fail[0], {"detail": hub.fail[1]})
                    return None
                if self.headers.get("X-Dash-Key") != hub.key:
                    got = self.headers.get("X-Dash-Key") or ""
                    self._json(401, {"detail": "전송 열쇠가 맞지 않습니다" + (f" ({got})" if hub.echo_key else "")})
                    return None
                return body

            def do_GET(self):
                if self._gate("GET") is None:
                    return
                if self.path != "/api/dash/local/reports":
                    return self._json(404, {"detail": "Not Found"})
                self._json(200, {"reports": {k: _hashlib.sha256(v).hexdigest() for k, v in hub.reports.items()}})

            def do_PUT(self):
                body = self._gate("PUT")
                if body is None:
                    return
                if self.path == "/api/dash/local/db":
                    try:
                        raw = _gzip.decompress(body)
                    except OSError:
                        return self._json(400, {"detail": "gzip 이 아닙니다"})
                    if not raw.startswith(b"SQLite format 3\x00"):
                        return self._json(400, {"detail": "sqlite 가 아닙니다"})
                    hub.db = raw
                    return self._json(200, {"ok": True, "rows": hub.rows_in_db()})
                if self.path == "/api/dash/local/replay":
                    try:
                        v = json.loads(body)
                        assert isinstance(v, dict) and isinstance(v.get("rows"), int)
                        assert all(isinstance(v.get(k), str) and v[k] for k in ("label", "status", "slot_start", "slot_end"))
                    except (ValueError, AssertionError):
                        return self._json(400, {"detail": "재생 상태 형식: label·status·slot_start·slot_end(문자)·rows(정수)"})
                    hub.replay = v
                    return self._json(200, {"ok": True})
                prefix = "/api/dash/local/reports/"
                if self.path.startswith(prefix) and _re.fullmatch(r"drift_[A-Za-z0-9_-]{1,80}\.html", self.path[len(prefix):]):
                    hub.reports[self.path[len(prefix):]] = body
                    return self._json(200, {"ok": True})
                self._json(404, {"detail": "Not Found"})

            def log_message(self, *a):
                pass

        super().__init__(H)

    def env(self) -> dict:
        return {"HUB_URL": self.url, "HUB_DASH_KEY": self.key}

    def rows_in_db(self) -> dict:
        if not self.db:
            return {}
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "got.db"
            path.write_bytes(self.db)
            con = sqlite3.connect(path)
            try:
                names = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                return {t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                        for t in ("predictions", "labels", "alerts", "drift") if t in names}
            finally:
                con.close()

    def puts(self, path: str) -> list[dict]:
        return [c for c in self.calls if c["method"] == "PUT" and c["path"].startswith(path)]


class World:
    """임시 프로젝트 폴더 + 가짜 서버 전부. env 를 바꾸고 settings 를 다시 읽는다."""

    def __init__(self, demo: bool = False):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        for pkg, files in {"training": {"train.py": FAKE_TRAIN, "registry.py": FAKE_REGISTRY},
                           "monitoring": {"drift.py": FAKE_DRIFT, "retrain_data.py": FAKE_RETRAIN_DATA,
                                          "record.py": FAKE_RECORD, "baseline.py": FAKE_BASELINE}}.items():
            (self.dir / pkg).mkdir()
            (self.dir / pkg / "__init__.py").write_text("")
            for name, src in files.items():
                (self.dir / pkg / name).write_text(src)
        # 전체 시험을 한 번에 돌리면 test_part1_contract 가 진짜 ① training 을 먼저 불러 둔다.
        # 그대로 두면 jobs.project() 가 가짜 대신 그것을 쓰므로, 시험 동안만 빼 두고 close() 에서 되돌린다.
        self._mods = {k: sys.modules.pop(k) for k in list(sys.modules) if k.split(".")[0] in FAKE_PKGS}
        importlib.invalidate_caches()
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

    def timings(self) -> list[sqlite3.Row]:
        """③ alert_timing 표 (없으면 빈 목록)."""
        con = sqlite3.connect(self.db)
        con.row_factory = sqlite3.Row
        try:
            return con.execute("SELECT * FROM alert_timing ORDER BY rowid").fetchall()
        except sqlite3.OperationalError:
            return []
        finally:
            con.close()

    def write_day_file(self, day: str, rows: int = 1):
        from common.checks import day_file  # noqa: import 경로는 시험 파일이 맞춘다
        body = "".join(f"b{day}_{i},{i},0,0\n" for i in range(rows))
        day_file(self.dir / "data", day).write_text("block_id,seq,E1,label\n" + body)

    def write_batch_file(self, day: str, rows: int = 1):
        """④ 배치 파일 data/batches/batch_NN.csv (Event_traces 모양)."""
        from common.checks import batch_file  # noqa: import 경로는 시험 파일이 맞춘다
        path = batch_file(self.dir / "data", day)
        path.parent.mkdir(parents=True, exist_ok=True)
        body = "".join(f'blk_{day}_{i},"[\'E5\', \'E22\']"\n' for i in range(rows))
        path.write_text("BlockId,Features\n" + body)

    def train_log(self) -> list:
        return [x for x in self.read()["log"] if x[0] == "train"]

    def add_sender(self) -> Path:
        """가짜 ② 송신기(streamer/send.py). 부른 기록은 send_log.json."""
        (self.dir / "streamer").mkdir(exist_ok=True)
        (self.dir / "streamer" / "send.py").write_text(FAKE_SENDER)
        self.send_log = self.dir / "send_log.json"
        self._old.setdefault("FAKE_SEND_LOG", os.environ.get("FAKE_SEND_LOG"))
        os.environ["FAKE_SEND_LOG"] = str(self.send_log)
        return self.send_log

    def sent(self) -> list[dict]:
        return json.loads(self.send_log.read_text()) if self.send_log.exists() else []

    def close(self):
        for k, v in self._old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        self.slack.close()
        self.smtp.close()
        self.api.close()
        for k in [k for k in sys.modules if k.split(".")[0] in FAKE_PKGS]:
            sys.modules.pop(k)
        sys.modules.update(self._mods)
        while str(self.dir) in sys.path:
            sys.path.remove(str(self.dir))
        self.tmp.cleanup()


def utc(*a) -> datetime:
    return datetime(*a, tzinfo=timezone.utc)
