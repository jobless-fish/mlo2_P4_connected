"""운영 요약을 Cloudflare D1 에 올린다 (24시간 운영, export_dag 가 10분마다).

왜: 파이프라인 서버(k3s + Airflow)가 꺼지거나 다시 만들어져도 최근 운영 현황이 바깥에 남고,
    허브는 서버에 직접 붙지 않고 D1 만 읽어 "마지막 운영 현황" 을 보여 줄 수 있다.
무엇을: 큰 판정 기록이 아니라 작은 요약만 (하루 수백 줄 → D1 무료 한도 걱정 없음).

    ops_hourly  hour(UTC 정시) · predictions · anomalies · anomaly_rate · batches · versions   (최근 2시간을 덮어씀)
    ops_alerts  ③ alerts 표의 새 줄 (ts · kind · message · sent_to)
    ops_drift   ④ drift 표의 새 줄 (ts · batch · drift_share · detected)
    ops_status  한 줄: 마지막 신호 시각 · API 가 쓰는 champion · 마지막 판정 시각 · 지금 재생 칸 · 다음 변형 배치

연결: D1 HTTP API (POST {CF_API_BASE}/accounts/{CF_ACCOUNT_ID}/d1/database/{D1_DATABASE_ID}/query,
      본문 {"sql", "params"}, 머리 Authorization: Bearer {CF_API_TOKEN}). 토큰은 D1 편집 권한만 준 것을 쓴다.
      토큰은 비밀이라 로그·알림·기록·오류 문구에 남기지 않는다.
어디까지 올렸는지는 ops.db 옆의 .d1_export.json 에 적는다 (alerts·drift 의 마지막 rowid).

    python dags/common/jobs.py export      # 한 번 올리기 (설정이 없으면 건너뜀)
"""
from __future__ import annotations

import json
import logging
import sqlite3
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

from common import api
from common import settings as cfg
from common.opsdb import buckets, has_table, iso, opened, parse_ts, utcnow

log = logging.getLogger("hdfs.d1")

SCHEMA_VERSION = 2   # 2: 배치 번호 칸 이름을 batch(es) 로, 변형 배치 시각(next_drift_at) 삭제
SCHEMA = (
    "CREATE TABLE IF NOT EXISTS ops_hourly (hour TEXT PRIMARY KEY, predictions INTEGER NOT NULL, "
    "anomalies INTEGER NOT NULL, anomaly_rate REAL, batches TEXT, versions TEXT, updated_at TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS ops_alerts (ts TEXT NOT NULL, kind TEXT NOT NULL, message TEXT NOT NULL, "
    "sent_to TEXT, PRIMARY KEY (ts, kind, message))",
    "CREATE TABLE IF NOT EXISTS ops_drift (ts TEXT NOT NULL, batch TEXT NOT NULL, drift_share REAL, "
    "detected INTEGER, PRIMARY KEY (ts, batch))",
    "CREATE TABLE IF NOT EXISTS ops_status (id INTEGER PRIMARY KEY CHECK (id = 1), ts TEXT NOT NULL, "
    "champion TEXT, api_ok INTEGER, last_prediction TEXT, replay_item TEXT, replay_status TEXT)",
)
# 스키마 1 로 이미 만든 표를 2 로 (값은 그대로 두고 칸 이름만)
UPGRADE_1 = (
    "ALTER TABLE ops_hourly RENAME COLUMN days TO batches",
    "ALTER TABLE ops_drift RENAME COLUMN day TO batch",
    "ALTER TABLE ops_status DROP COLUMN next_drift_at",
)
CHUNK = 20   # 한 문장에 넣는 줄 수 (줄당 값 4~7개 → 묶음 하나에 값 100개 안쪽)


class D1Error(RuntimeError):
    pass


class D1:
    def __init__(self, s: cfg.Settings | None = None):
        s = s or cfg.S
        if not s.d1_on:
            raise D1Error("D1 설정이 없습니다 (CF_ACCOUNT_ID·D1_DATABASE_ID·CF_API_TOKEN)")
        self.url = f"{s.d1_api}/accounts/{s.d1_account}/d1/database/{s.d1_database}/query"
        self._token = s.d1_token
        self.timeout = s.http_timeout

    def _clean(self, text: str) -> str:
        return text.replace(self._token, "***") if self._token else text

    def query(self, sql: str, params: list | tuple = ()) -> list[dict]:
        body = json.dumps({"sql": sql, "params": list(params)}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(self.url, data=body, method="POST", headers={
            "Authorization": f"Bearer {self._token}", "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                out = json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as error:
            raw = error.read().decode("utf-8", "replace")
            try:
                msgs = "; ".join(e.get("message", "") for e in json.loads(raw).get("errors", []))
            except Exception:
                msgs = raw[:200]
            raise D1Error(self._clean(f"D1 응답 {error.code}: {msgs or error.reason}")) from None
        except (urllib.error.URLError, TimeoutError, OSError) as error:
            raise D1Error(self._clean(f"D1 에 닿지 못함: {getattr(error, 'reason', error)}")) from None
        if not out.get("success"):
            msgs = "; ".join(e.get("message", "") for e in out.get("errors") or [])
            raise D1Error(self._clean(f"D1 오류: {msgs or '알 수 없음'}"))
        result = out.get("result") or []
        first = result[0] if isinstance(result, list) and result else {}
        if isinstance(first, dict) and first.get("success") is False:
            raise D1Error(self._clean(f"D1 문장 실패: {first.get('error') or first}"))
        return (first.get("results") if isinstance(first, dict) else None) or []


# ── 올릴 것 모으기 (ops.db) ─────────────────────────────────────

def hourly_rows(con: sqlite3.Connection, now: datetime) -> list[tuple]:
    """지금 시각과 바로 앞 시각, 두 정시 구간의 판정 요약."""
    top = now.replace(minute=0, second=0, microsecond=0)
    edges = [(top - timedelta(hours=1), top), (top, top + timedelta(hours=1))]
    out = []
    for b in buckets(con, edges):
        versions = {k: {"n": v[0], "anomalies": v[1]} for k, v in sorted(b.by_version.items())}
        out.append((iso(b.start), b.total, b.anomalies, round(b.rate, 4) if b.total else None,
                    json.dumps(sorted(b.batches), ensure_ascii=False), json.dumps(versions, ensure_ascii=False),
                    iso(now)))
    return out


def new_rows(con: sqlite3.Connection, table: str, cols: str, after: int, limit: int = 500) -> list[tuple]:
    if not has_table(con, table):
        return []
    return [tuple(r) for r in con.execute(f"SELECT rowid, {cols} FROM {table} WHERE rowid > ? ORDER BY rowid LIMIT ?",
                                          (after, limit))]


def last_prediction(con: sqlite3.Connection) -> str | None:
    if not has_table(con, "predictions"):
        return None
    row = con.execute("SELECT ts FROM predictions ORDER BY rowid DESC LIMIT 1").fetchone()
    ts = parse_ts(row[0]) if row else None
    return iso(ts) if ts else None


def replay_state(s: cfg.Settings) -> dict:
    path = s.project_dir / "reports" / "replay" / "state.json"
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


# ── 올리기 ─────────────────────────────────────────────────────

def _state_file(s: cfg.Settings) -> Path:
    return Path(s.ops_db).parent / ".d1_export.json"


def _load_state(s: cfg.Settings) -> dict:
    try:
        return json.loads(_state_file(s).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def _save_state(s: cfg.Settings, state: dict) -> None:
    path = _state_file(s)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state), encoding="utf-8")


def _insert(client: D1, head: str, rows: list[tuple], width: int, tail: str = "") -> None:
    for i in range(0, len(rows), CHUNK):
        part = rows[i:i + CHUNK]
        marks = ",".join("(" + ",".join("?" * width) + ")" for _ in part)
        client.query(f"{head} VALUES {marks}{tail}", [v for row in part for v in row])


def export(now: datetime | None = None, s: cfg.Settings | None = None, client: D1 | None = None) -> dict:
    s = s or cfg.S
    if not s.d1_on:
        return {"skipped": "D1 설정 없음 (CF_ACCOUNT_ID·D1_DATABASE_ID·CF_API_TOKEN)"}
    now = (now or utcnow()).astimezone(timezone.utc)
    client = client or D1(s)
    state = _load_state(s)
    if state.get("schema") != SCHEMA_VERSION:
        for sql in (UPGRADE_1 if state.get("schema") == 1 else ()) + SCHEMA:
            client.query(sql)
        state["schema"] = SCHEMA_VERSION
        _save_state(s, state)
    with opened(s.ops_db) as con:
        hours = hourly_rows(con, now)
        seen = {}
        for table in ("alerts", "drift"):   # 정해진 두 표만
            top = (con.execute(f"SELECT MAX(rowid) FROM {table}").fetchone()[0] if has_table(con, table) else 0) or 0
            after = int(state.get(table, 0))
            seen[table] = 0 if after > top else after   # ops.db 를 새로 만들었으면 처음부터
        alerts = new_rows(con, "alerts", "ts, kind, message, sent_to", seen["alerts"])
        drifts = new_rows(con, "drift", "ts, batch, drift_share, detected", seen["drift"])
        last = last_prediction(con)
    _insert(client, "INSERT INTO ops_hourly (hour, predictions, anomalies, anomaly_rate, batches, versions, updated_at)",
            hours, 7, " ON CONFLICT(hour) DO UPDATE SET predictions=excluded.predictions, anomalies=excluded.anomalies, "
            "anomaly_rate=excluded.anomaly_rate, batches=excluded.batches, versions=excluded.versions, updated_at=excluded.updated_at")
    if alerts:
        _insert(client, "INSERT OR IGNORE INTO ops_alerts (ts, kind, message, sent_to)", [r[1:] for r in alerts], 4)
        state["alerts"] = alerts[-1][0]
    if drifts:
        _insert(client, "INSERT OR IGNORE INTO ops_drift (ts, batch, drift_share, detected)",
                [(r[1], str(r[2]), r[3], None if r[4] is None else int(r[4])) for r in drifts], 4)
        state["drift"] = drifts[-1][0]
    try:
        api.health(s)
        api_ok = True
    except Exception:   # 503·연결 실패 모두 "API 안 됨"
        api_ok = False
    champion = api.served_version(s)
    rp = replay_state(s)
    client.query("INSERT INTO ops_status (id, ts, champion, api_ok, last_prediction, replay_item, replay_status) "
                 "VALUES (1, ?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET ts=excluded.ts, champion=excluded.champion, "
                 "api_ok=excluded.api_ok, last_prediction=excluded.last_prediction, replay_item=excluded.replay_item, "
                 "replay_status=excluded.replay_status",
                 [iso(now), None if champion is None else str(champion), int(api_ok), last,
                  rp.get("label"), rp.get("status")])
    _save_state(s, state)
    out = {"hours": len(hours), "alerts": len(alerts), "drift": len(drifts), "champion": champion, "api_ok": api_ok}
    log.info("D1 요약 올림: %s", out)
    return out
