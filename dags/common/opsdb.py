"""운영 기록 SQLite(db/ops.db) 읽고 쓰기 — ③ 이 쓰는 부분만 (계약 ops_db).

    predictions  ts, block_id, day, anomaly_prob, is_anomaly, model_version   ② 가 씀 → ③ 이 집계
    alerts       ts, kind, message, sent_to                                    ③ 이 씀 → ⑤ 가 보여 줌
    drift        ts, day, drift_share, detected, report_path, recall, ...      ④ 가 씀 → ③ 이 읽음
    alert_timing 판정 창 · 첫 이상 판정 · 조건 충족 · 발송 시각 (ALERT_TIMING)   ③ 이 씀 → ②·⑤ 가 읽음 (탐지 지연)

표 생성 스크립트는 ⑤ 가 만든다. ③ 이 먼저 돌아도 멈추지 않게 alerts 만 없으면 같은 열로 만든다.
alert_timing 은 ③ 만 쓰는 덧붙임 표라 ③ 이 처음 쓸 때 만든다 (기존 표·열은 바꾸지 않는다).
시각은 UTC ISO 문자열(2026-12-17T05:00:00+00:00)로 쓴다. 읽을 때는 ISO(Z·+09:00 포함),
시간대 없는 ISO(UTC 로 봄), 유닉스 초를 모두 받는다.
"""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

PRUNE_COLUMNS = {"predictions": "ts", "labels": "arrived_ts"}   # 24시간 운영에서 오래된 것을 지우는 표(큰 것만)

TRUE_WORDS = {"1", "true", "t", "yes", "y", "anomaly", "fail"}
FALSE_WORDS = {"0", "false", "f", "no", "n", "normal", "success"}


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def parse_ts(value) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    try:
        return datetime.fromtimestamp(float(text), timezone.utc)
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00").replace(" ", "T", 1))
    except ValueError:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def as_bool(value) -> bool | None:
    """1/0, true/false, Anomaly/Normal, Fail/Success. 알 수 없는 값은 None (정상으로 치지 않는다)."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    text = str(value).strip().lower() if value is not None else ""
    if text in TRUE_WORDS:
        return True
    if text in FALSE_WORDS:
        return False
    return None


def connect(path: Path | str) -> sqlite3.Connection:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # 팀 공통 명세서 8-1: 모든 연결은 WAL · busy_timeout=5000 · timeout=5 (잠겨도 5초 안에 포기 → 태스크 재시도가 맡는다)
    con = sqlite3.connect(str(path), timeout=5)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")  # 여러 서비스가 같은 파일을 동시에 읽고 쓴다
    con.execute("PRAGMA busy_timeout=5000")
    return con


@contextmanager
def opened(path: Path | str):
    """with opened(경로) as con: … 이 끝나면 연결을 닫는다 (sqlite3 의 with 는 닫지 않는다)."""
    con = connect(path)
    try:
        yield con
    finally:
        con.close()


def has_table(con: sqlite3.Connection, name: str) -> bool:
    return con.execute("SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND name=?",
                       (name,)).fetchone() is not None


def ensure_alerts(con: sqlite3.Connection) -> None:
    con.execute("CREATE TABLE IF NOT EXISTS alerts (ts TEXT NOT NULL, kind TEXT NOT NULL, "
                "message TEXT NOT NULL, sent_to TEXT)")


# 알림 한 건의 시각들 (평가 2-4 탐지 지연 · 3-1 반복 억제 증빙). 시각은 alerts.ts 와 같은 UTC ISO.
#   kind                 anomaly
#   window_start/_end    판정 창 [시작, 끝) — 알림 문구 꼬리표 "구간 … KST" 와 같은 창
#   total, anomalies     창 안 판정 건수·이상 건수 (알림 문구의 숫자와 같다)
#   first_anomaly_ts     창 안 첫 이상 판정 시각 (predictions.ts) · first_anomaly_block 그 블록
#   rule_met_ts          창 처음부터 세어 알림 조건(이상 ≥ ALERT_MIN_ANOMALIES · 비율 ≥ ALERT_RATE)을 처음 채운 판정 시각
#   decided_at           알림을 보내기로 정한 시각 (send_alert 시작)
#   sent_at              보내기를 마친 시각 = 그 알림의 alerts.ts. 건너뛰었으면 NULL
#   sent_to, skipped     alerts.sent_to 와 같음 · 건너뛴 이유 ('' 보냄, '같은 실행', '쿨다운')
#   model_version        알림 문구의 모델 버전
ALERT_TIMING = ("kind", "window_start", "window_end", "total", "anomalies", "first_anomaly_ts",
                "first_anomaly_block", "rule_met_ts", "decided_at", "sent_at", "sent_to", "skipped", "model_version")


def ensure_alert_timing(con: sqlite3.Connection) -> None:
    con.execute("CREATE TABLE IF NOT EXISTS alert_timing (kind TEXT NOT NULL, window_start TEXT NOT NULL, "
                "window_end TEXT NOT NULL, total INTEGER NOT NULL, anomalies INTEGER NOT NULL, "
                "first_anomaly_ts TEXT, first_anomaly_block TEXT, rule_met_ts TEXT, decided_at TEXT NOT NULL, "
                "sent_at TEXT, sent_to TEXT, skipped TEXT NOT NULL DEFAULT '', model_version TEXT)")


def log_alert_timing(con: sqlite3.Connection, row: dict) -> None:
    """alert_timing 에 한 줄. row 의 열 이름은 ALERT_TIMING (없는 열은 NULL, skipped 는 '')."""
    ensure_alert_timing(con)
    values = tuple(row.get(c, "" if c == "skipped" else None) for c in ALERT_TIMING)
    with con:
        con.execute(f"INSERT INTO alert_timing ({', '.join(ALERT_TIMING)}) "
                    f"VALUES ({', '.join('?' * len(ALERT_TIMING))})", values)


# 알림 한 건이 채널마다 어떻게 됐는지 (③ 만 쓰는 덧붙임 표, ⑤ 의 alerts 열은 그대로).
#   alert_ts    그 알림의 alerts.ts        kind·title  종류와 문구 첫 부분 ("[이상] 최근 5분 …")
#   channel     slack#alerts · slack#pipeline · email
#   status      delivered (Slack 2xx·SMTP 수락) · failed (보냈는데 실패) · not_configured (발송처 설정 없음)
#   at          채널 응답을 받은 시각(UTC ISO, 초 아래 밀리초까지) · elapsed_ms 보내는 데 걸린 시간 · detail 응답 코드·오류 종류
ALERT_DELIVERY = ("alert_ts", "kind", "title", "channel", "status", "at", "elapsed_ms", "detail")


def ensure_alert_delivery(con: sqlite3.Connection) -> None:
    con.execute("CREATE TABLE IF NOT EXISTS alert_delivery (alert_ts TEXT NOT NULL, kind TEXT NOT NULL, title TEXT, "
                "channel TEXT NOT NULL, status TEXT NOT NULL, at TEXT, elapsed_ms INTEGER, detail TEXT)")


def log_deliveries(con: sqlite3.Connection, rows: list[dict]) -> None:
    if not rows:
        return
    ensure_alert_delivery(con)
    with con:
        con.executemany(f"INSERT INTO alert_delivery ({', '.join(ALERT_DELIVERY)}) "
                        f"VALUES ({', '.join('?' * len(ALERT_DELIVERY))})",
                        [tuple(r.get(c) for c in ALERT_DELIVERY) for r in rows])


def deliveries(con: sqlite3.Connection, since: str | None = None) -> list[dict]:
    if not has_table(con, "alert_delivery"):
        return []
    q, args = "SELECT * FROM alert_delivery", ()
    if since:
        q, args = q + " WHERE alert_ts >= ?", (since,)
    return [dict(r) for r in con.execute(q + " ORDER BY rowid", args)]


# 재학습 한 번의 흐름을 DAG Run ID 로 잇는 기록 (③ 만 쓰는 덧붙임 표).
#   run_id       train_dag 실행 ID (drift_dag 가 부르면 drift__<drift_dag 실행 ID>)
#   drift_run_id 부른 drift_dag 실행 ID (손 실행이면 NULL) · reason drift/manual
#   batch·folder 재학습 배치와 ④ 재학습 폴더 · candidate 새 버전 · decision promote/reject
#   champion     끝난 뒤 ① champion · api_version 끝난 뒤 ② API 가 쓰는 버전 · api_ok 둘이 같은지(1/0)
#   started_at   train_dag 실행 시작 · checked_at API 버전을 확인한 시각
RETRAIN_RUNS = ("run_id", "drift_run_id", "reason", "batch", "folder", "candidate", "decision", "champion",
                "api_version", "api_ok", "started_at", "checked_at")


def ensure_retrain_runs(con: sqlite3.Connection) -> None:
    con.execute("CREATE TABLE IF NOT EXISTS retrain_runs (run_id TEXT NOT NULL, drift_run_id TEXT, reason TEXT, "
                "batch INTEGER, folder TEXT, candidate TEXT, decision TEXT, champion TEXT, api_version TEXT, "
                "api_ok INTEGER, started_at TEXT, checked_at TEXT NOT NULL)")


def log_retrain_run(con: sqlite3.Connection, row: dict) -> None:
    ensure_retrain_runs(con)
    with con:
        con.execute(f"INSERT INTO retrain_runs ({', '.join(RETRAIN_RUNS)}) "
                    f"VALUES ({', '.join('?' * len(RETRAIN_RUNS))})", tuple(row.get(c) for c in RETRAIN_RUNS))


def retrain_runs(con: sqlite3.Connection) -> list[dict]:
    if not has_table(con, "retrain_runs"):
        return []
    return [dict(r) for r in con.execute("SELECT * FROM retrain_runs ORDER BY rowid")]


def alert_timings(con: sqlite3.Connection, limit: int = 500) -> list[dict]:
    """alert_timing 의 최근 limit 줄을 오래된 것부터."""
    if not has_table(con, "alert_timing"):
        return []
    rows = con.execute("SELECT * FROM alert_timing ORDER BY rowid DESC LIMIT ?", (limit,)).fetchall()
    return [dict(r) for r in reversed(rows)]


@dataclass
class Bucket:
    """한 집계 구간 [start, end) 의 판정 모음."""
    start: datetime
    end: datetime
    total: int = 0
    anomalies: int = 0
    unknown: int = 0
    by_version: dict[str, list[int]] = field(default_factory=dict)  # 버전 → [건수, 이상 건수]
    days: set[str] = field(default_factory=set)
    top: list[tuple[float, str]] = field(default_factory=list)       # (이상 확률, 블록) 상위 몇 개

    @property
    def rate(self) -> float:
        return self.anomalies / self.total if self.total else 0.0

    def version(self, ver: str | None) -> tuple[int, int]:
        """그 버전의 (건수, 이상 건수). ver 가 None 이면 전체."""
        if ver is None:
            return self.total, self.anomalies
        n, k = self.by_version.get(str(ver), [0, 0])
        return n, k

    def main_version(self) -> str | None:
        if not self.by_version:
            return None
        return max(self.by_version.items(), key=lambda kv: kv[1][0])[0]

    def add(self, block_id, prob, flag: bool, ver: str, day) -> None:
        self.total += 1
        self.anomalies += int(flag)
        slot = self.by_version.setdefault(ver, [0, 0])
        slot[0] += 1
        slot[1] += int(flag)
        if day is not None and str(day) != "":
            self.days.add(str(day))
        if flag:
            try:
                p = float(prob)
            except (TypeError, ValueError):
                p = 1.0
            self.top.append((p, str(block_id)))
            if len(self.top) > 20:
                self.top.sort(reverse=True)
                del self.top[3:]

    def examples(self, n: int = 3) -> list[str]:
        return [b for _, b in sorted(self.top, reverse=True)[:n]]


def _recent(con: sqlite3.Connection, earliest: datetime, limit: int):
    """earliest 이후의 판정을 최근 것부터 (시각, 줄). 표는 넣은 순서가 시간 순서라 뒤에서부터 읽다가
    earliest 전 줄이 이어지면 멈춘다."""
    cur = con.execute("SELECT ts, block_id, day, anomaly_prob, is_anomaly, model_version FROM predictions "
                      "ORDER BY rowid DESC LIMIT ?", (limit,))
    older_streak = 0
    for row in cur:
        ts = parse_ts(row["ts"])
        if ts is None:
            continue
        if ts < earliest:
            older_streak += 1
            if older_streak >= 200:  # 시계가 조금 어긋난 줄은 넘어가고, 계속 옛날이면 멈춘다
                break
            continue
        older_streak = 0
        yield ts, row


def _version(row) -> str:
    return "?" if row["model_version"] is None else str(row["model_version"])


def buckets(con: sqlite3.Connection, edges: list[tuple[datetime, datetime]], limit: int = 300_000) -> list[Bucket]:
    """구간 여러 개를 한 번에 집계한다."""
    out = [Bucket(s, e) for s, e in edges]
    if not out or not has_table(con, "predictions"):
        return out
    for ts, row in _recent(con, min(b.start for b in out), limit):
        for b in out:
            if b.start <= ts < b.end:
                flag = as_bool(row["is_anomaly"])
                if flag is None:
                    b.unknown += 1
                else:
                    b.add(row["block_id"], row["anomaly_prob"], flag, _version(row), row["day"])
    return out


def window_rows(con: sqlite3.Connection, start: datetime, end: datetime,
                limit: int = 300_000) -> list[tuple[datetime, str, bool, str]]:
    """판정 창 [start, end) 의 판정을 시각 순서대로 (시각, 블록, 이상 여부, 버전).
    이상 여부를 알 수 없는 줄은 집계(Bucket)와 똑같이 뺀다. 시각이 같으면 들어온 순서."""
    if not has_table(con, "predictions"):
        return []
    out = []
    for ts, row in _recent(con, start, limit):
        flag = as_bool(row["is_anomaly"])
        if ts < end and flag is not None:
            out.append((ts, str(row["block_id"]), flag, _version(row)))
    out.reverse()                       # 최근 것부터 읽었으므로 들어온 순서로
    out.sort(key=lambda r: r[0])        # 안정 정렬: 시각이 같으면 들어온 순서 유지
    return out


def latest_version(con: sqlite3.Connection) -> str | None:
    if not has_table(con, "predictions"):
        return None
    row = con.execute("SELECT model_version FROM predictions ORDER BY rowid DESC LIMIT 1").fetchone()
    return None if row is None or row[0] is None else str(row[0])


def day_activity(con: sqlite3.Connection, noday_as: str = "", noday_min: int = 1) -> list[tuple[str, datetime | None]]:
    """판정이 들어온 일차를 들어온 순서대로, 그 일차의 마지막 판정 시각과 함께.

    noday_as 를 주면 day 없이(NULL·빈 값) 들어온 판정도 noday_min 건 이상일 때 그 일차로 친다.
    ② 송신기가 --file data/day_drift.csv 로 보낸 변형 배치는 day 가 비어 있기 때문이다.
    """
    if not has_table(con, "predictions"):
        return []
    spans: dict[str, list[int]] = {}   # 일차 → [처음 rowid, 마지막 rowid]
    for r in con.execute("SELECT day, MIN(rowid) AS first, MAX(rowid) AS last FROM predictions "
                         "WHERE day IS NOT NULL AND day <> '' GROUP BY day"):
        spans[str(r["day"])] = [r["first"], r["last"]]
    if noday_as:
        r = con.execute("SELECT COUNT(*) AS n, MIN(rowid) AS first, MAX(rowid) AS last FROM predictions "
                        "WHERE day IS NULL OR day = ''").fetchone()
        if r["n"] and r["n"] >= noday_min:
            old = spans.get(noday_as)
            spans[noday_as] = [min(old[0], r["first"]), max(old[1], r["last"])] if old else [r["first"], r["last"]]
    out = []
    for day, (_, last) in sorted(spans.items(), key=lambda kv: kv[1][0]):
        ts = con.execute("SELECT ts FROM predictions WHERE rowid=?", (last,)).fetchone()
        out.append((day, parse_ts(ts[0]) if ts else None))
    return out


def drift_checked_days(con: sqlite3.Connection) -> set[str]:
    if not has_table(con, "drift"):
        return set()
    return {str(r[0]) for r in con.execute("SELECT DISTINCT day FROM drift WHERE day IS NOT NULL")}


def drift_checked_at(con: sqlite3.Connection) -> dict[str, datetime | None]:
    """일차 → 마지막으로 드리프트를 잰 시각. 24시간 운영에서 같은 일차가 다음 바퀴에 다시 들어오면 다시 재려고."""
    if not has_table(con, "drift"):
        return {}
    out: dict[str, datetime | None] = {}
    for r in con.execute("SELECT day, ts FROM drift WHERE day IS NOT NULL"):
        day, ts = str(r[0]), parse_ts(r[1])
        old = out.get(day)
        out[day] = ts if old is None or (ts is not None and ts > old) else old
    return out


def rows_after(con: sqlite3.Connection, day: str, since: datetime | None, need: int, noday_as: str = "") -> bool:
    """그 일차의 판정이 since 뒤에 need 건 이상 새로 들어왔는가 (뒤에서 need 번째 판정의 시각으로 본다)."""
    if since is None or not has_table(con, "predictions"):
        return False
    if noday_as and day == noday_as:
        cond, args = "(day IS NULL OR day = '' OR CAST(day AS TEXT) = ?)", (day,)
    else:
        cond, args = "CAST(day AS TEXT) = ?", (str(day),)
    row = con.execute(f"SELECT ts FROM predictions WHERE {cond} ORDER BY rowid DESC LIMIT 1 OFFSET ?",
                      (*args, max(need, 1) - 1)).fetchone()
    ts = parse_ts(row[0]) if row else None
    return ts is not None and ts > since


def prune_before(con: sqlite3.Connection, table: str, cutoff: datetime, chunk: int = 5000,
                 keep_days: tuple[str, ...] = ()) -> int:
    """cutoff 보다 오래된 줄을 앞에서부터 지운다 (24시간 운영의 보관 기간). 지운 줄 수.

    표는 넣은 순서가 시간 순서라 앞에서부터 읽다가 처음으로 새 줄(또는 시각을 못 읽는 줄)을 만나면 멈춘다.
    시각 형식이 섞여 있어도(② 'YYYY-MM-DD HH:MM:SS', ISO) 파이썬에서 읽어 비교한다. 다른 서비스가 오래 기다리지 않게 조금씩 지운다.
    keep_days 의 일차(= 배치) 줄은 오래돼도 남긴다 (④ 재학습이 최근 배치의 판정·정답을 읽는다).
    """
    col = PRUNE_COLUMNS[table]               # 정해진 표만 (이름을 밖에서 받지 않는다)
    if not has_table(con, table):
        return 0
    keep = tuple(str(d) for d in keep_days)
    spare = f" AND (day IS NULL OR CAST(day AS TEXT) NOT IN ({', '.join('?' * len(keep))}))" if keep else ""
    deleted = 0
    after = 0                                # 남긴 줄을 다시 읽지 않도록 여기서부터 읽는다
    while True:
        rows = con.execute(f"SELECT rowid, {col} FROM {table} WHERE rowid > ? ORDER BY rowid LIMIT ?",
                           (after, chunk)).fetchall()
        last_old = None
        stopped = False
        for r in rows:
            ts = parse_ts(r[1])
            if ts is None or ts >= cutoff:
                stopped = True
                break
            last_old = r[0]
        if last_old is not None:
            deleted += con.execute(f"DELETE FROM {table} WHERE rowid > ? AND rowid <= ?{spare}",
                                   (after, last_old, *keep)).rowcount
            con.commit()
            after = last_old
        if stopped or last_old is None or len(rows) < chunk:
            return deleted


def recent_batches(con: sqlite3.Connection, count: int) -> tuple[str, ...]:
    """판정이 들어온 숫자 일차(= 배치) 가운데 가장 큰 것부터 count 개. 지금 보내는 배치가 다음 재학습의 감지 배치가 된다."""
    if count <= 0 or not has_table(con, "predictions"):
        return ()
    row = con.execute("SELECT MAX(CAST(day AS INTEGER)) FROM predictions "
                      "WHERE day IS NOT NULL AND CAST(day AS TEXT) GLOB '[0-9]*'").fetchone()
    if not row or row[0] is None:
        return ()
    top = int(row[0])
    return tuple(str(d) for d in range(max(top - count + 1, 1), top + 1))


def drift_row(con: sqlite3.Connection, day: str) -> dict | None:
    """그 일차의 가장 최근 드리프트 기록."""
    if not has_table(con, "drift"):
        return None
    row = con.execute("SELECT * FROM drift WHERE CAST(day AS TEXT)=? ORDER BY rowid DESC LIMIT 1",
                      (str(day),)).fetchone()
    return dict(row) if row else None


def drift_judged(con: sqlite3.Connection, day: str, ts) -> list[tuple[str, bool]]:
    """같은 검사(ts·day)에서 ④ 가 판정한 항목과 넘었는지. ④ 의 drift_items 표(④ 제안, 합의 전)가 없으면 [].

    임계값이 없어 거리만 기록한 항목(exceeded NULL)은 판정 항목이 아니라 뺀다.
    """
    if ts is None or not has_table(con, "drift_items"):
        return []
    rows = con.execute("SELECT name, exceeded FROM drift_items WHERE CAST(day AS TEXT)=? AND ts=? "
                       "AND exceeded IS NOT NULL ORDER BY rowid", (str(day), str(ts))).fetchall()
    return [(str(r[0]), bool(r[1])) for r in rows]
