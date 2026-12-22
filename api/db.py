"""운영 기록 SQLite (db/ops.db).

- API, Airflow, 대시보드가 같은 파일을 동시에 쓰므로 연결마다 WAL과 busy_timeout을 켠다.
- 시각(ts, arrived_ts)은 UTC "YYYY-MM-DD HH:MM:SS"로 저장한다.
  SQLite의 datetime('now')와 같은 형식이라 ③에서 아래처럼 바로 집계할 수 있다:
      SELECT ... FROM predictions WHERE ts >= datetime('now', '-5 minutes')
- 표 정의는 ops_db 계약 v4 와 같다 (predictions · labels · quarantine 을 ② 가 쓴다).
  quarantine: 판정하지 않은 입력. reason = unknown_template(미지 템플릿, 202 보류) | invalid_input(깨진 입력, 422)
- 원래 표 정의는 기획서 2-4와 같다. 표 생성 스크립트 담당은 ⑤지만, API가 먼저 떠도 되도록
  IF NOT EXISTS로 같은 정의를 만든다.

환경 변수 (팀 공통 명세서 12장, 16-7)
  OPS_DB   ③과 같은 이름. 있으면 이것을 쓴다
  DB_PATH  예전 이름. OPS_DB가 없을 때만 쓴다
  둘 다 없으면 db/ops.db
"""

import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS predictions (
    ts            TEXT    NOT NULL,
    block_id      TEXT    NOT NULL,
    batch           INTEGER,
    anomaly_prob  REAL    NOT NULL,
    is_anomaly    INTEGER NOT NULL,
    model_version TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_predictions_ts ON predictions(ts);
CREATE TABLE IF NOT EXISTS labels (
    block_id   TEXT    NOT NULL,
    batch        INTEGER,
    label      INTEGER NOT NULL,
    arrived_ts TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_labels_block ON labels(block_id);
CREATE TABLE IF NOT EXISTS quarantine (
    ts            TEXT NOT NULL,
    block_id      TEXT,
    batch           INTEGER,
    reason        TEXT NOT NULL,
    detail        TEXT,
    model_version TEXT
);
CREATE INDEX IF NOT EXISTS idx_quarantine_ts ON quarantine(ts);
"""


def db_path() -> str:
    return os.getenv("OPS_DB") or os.getenv("DB_PATH") or "db/ops.db"


def now_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


@contextmanager
def connect(path: str | None = None):
    path = path or db_path()
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=5)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        yield conn
        conn.commit()
    finally:
        conn.close()


def rename_day_columns(conn: sqlite3.Connection) -> list[str]:
    """배치 번호 칸의 옛 이름(day)을 batch 로 바꾼다. 값은 그대로 둔다. 바꾼 표 이름을 돌려준다.
    ④ 의 drift·drift_items 도 같은 파일에 있어 여기서 함께 바꾼다. 이미 바꾼 DB 에는 아무 일도 하지 않는다."""
    done = []
    for table in ("predictions", "labels", "quarantine", "drift", "drift_items"):
        cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})")]
        if "day" in cols and "batch" not in cols:
            conn.execute(f"ALTER TABLE {table} RENAME COLUMN day TO batch")
            done.append(table)
    return done


def init_db(path: str | None = None) -> None:
    with connect(path) as conn:
        rename_day_columns(conn)
        conn.executescript(SCHEMA)


def save_predictions(rows: list[tuple], path: str | None = None) -> None:
    """rows: [(block_id, batch, anomaly_prob, is_anomaly, model_version), ...]"""
    ts = now_utc()
    with connect(path) as conn:
        conn.executemany(
            "INSERT INTO predictions (ts, block_id, batch, anomaly_prob, is_anomaly, model_version)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            [(ts, b, d, p, int(a), v) for b, d, p, a, v in rows],
        )


def save_label(block_id: str, batch: int | None, label: int, path: str | None = None) -> None:
    with connect(path) as conn:
        conn.execute(
            "INSERT INTO labels (block_id, batch, label, arrived_ts) VALUES (?, ?, ?, ?)",
            (block_id, batch, int(label), now_utc()),
        )


def save_labels(rows: list[tuple], path: str | None = None) -> None:
    """rows: [(block_id, batch, label), ...] 를 한 번에 넣는다 (배치 송신용). arrived_ts 는 넣는 시각(UTC)."""
    ts = now_utc()
    with connect(path) as conn:
        conn.executemany("INSERT INTO labels (block_id, batch, label, arrived_ts) VALUES (?, ?, ?, ?)",
                         [(b, d, int(lab), ts) for b, d, lab in rows])


def present_ids(table: str, batch: int, path: str | None = None) -> set[str]:
    """predictions·labels·quarantine 표에서 그 배치에 기록된 block_id 집합."""
    if table not in ("predictions", "labels", "quarantine"):
        raise ValueError(f"모르는 표: {table}")
    with connect(path) as conn:
        return {r[0] for r in conn.execute(f"SELECT DISTINCT block_id FROM {table} WHERE batch = ?", (batch,))}


def save_quarantine(rows: list[tuple], path: str | None = None) -> None:
    """rows: [(block_id, batch, reason, detail_json, model_version), ...]  reason: unknown_template | invalid_input"""
    ts = now_utc()
    with connect(path) as conn:
        conn.executemany(
            "INSERT INTO quarantine (ts, block_id, batch, reason, detail, model_version) VALUES (?, ?, ?, ?, ?, ?)",
            [(ts, b, d, r, det, v) for b, d, r, det, v in rows],
        )
