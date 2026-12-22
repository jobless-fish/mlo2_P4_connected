"""운영 DB(db/ops.db) 에서 ④ 가 쓰고 읽는 것.

- drift          쓰기. 정의는 명세서 8-1 과 같다 (IF NOT EXISTS 라 ⑤ 표 생성과 겹쳐도 됨)
- drift_items    쓰기. ④ 가 더한 표(명세서에 아직 없음, ③·⑤ 와 합의 전). 검사 한 번에 항목마다 1행이고
                 같은 검사의 drift 행과 ts·batch 가 같다. 두 표는 함께 기록되거나 함께 기록되지 않는다
- predictions    읽기. ② 가 쓴 판정. 재학습의 학습 라벨로 쓴다 (monitoring.retrain_data)
- labels         읽기. ② 가 쓴 정답. 재학습의 val 검수 정답으로 쓴다 (monitoring.retrain_data)

drift_items 열
  ts, batch             검사 시각(UTC)과 배치 번호
  kind, name            flow(이벤트 묶음) 또는 event(이벤트), 항목 이름
  ref_value, cur_value  기준 값과 배치 값. 묶음은 블록 비율(%), 이벤트는 블록당 평균 횟수, 흐름 전체는 NULL
  distance              Jensen-Shannon 거리
  threshold, exceeded   항목의 임계값과 초과 여부(1/0). 판정하지 않는 항목은 둘 다 NULL
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

DRIFT_DDL = """CREATE TABLE IF NOT EXISTS drift (
  ts TEXT NOT NULL, batch TEXT NOT NULL, drift_share REAL, detected INTEGER,
  report_path TEXT, recall REAL, pred_rate REAL, true_rate REAL)"""

ITEMS_DDL = """CREATE TABLE IF NOT EXISTS drift_items (
  ts TEXT NOT NULL, batch TEXT NOT NULL, kind TEXT NOT NULL, name TEXT NOT NULL, ref_value REAL, cur_value REAL,
  distance REAL NOT NULL, threshold REAL, exceeded INTEGER)"""


def connect(path: Path | str) -> sqlite3.Connection:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(path), timeout=5)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=5000")
    return con


def has_table(con: sqlite3.Connection, table: str) -> bool:
    return con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


def now_ts() -> str:
    """UTC 'YYYY-MM-DD HH:MM:SS' (명세서 8-2 권장 형식, ② 와 같음)."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def write_drift(con: sqlite3.Connection, batch, drift_share: float | None, detected: bool, report_path: str | None,
                concept: dict | None = None, ts: str | None = None, items: list[dict] = ()) -> str:
    """drift 표에 1행, drift_items 표에 항목마다 1행. 하나라도 실패하면 둘 다 남기지 않는다. 쓴 시각을 돌려준다."""
    con.execute(DRIFT_DDL)
    con.execute(ITEMS_DDL)
    c = concept or {}
    ts = ts or now_ts()
    with con:
        con.execute("INSERT INTO drift (ts, batch, drift_share, detected, report_path, recall, pred_rate, true_rate) "
                    "VALUES (?,?,?,?,?,?,?,?)",
                    (ts, str(batch), drift_share, int(bool(detected)), report_path,
                     c.get("recall"), c.get("pred_rate"), c.get("true_rate")))
        con.executemany("INSERT INTO drift_items (ts, batch, kind, name, ref_value, cur_value, distance, threshold, exceeded) "
                        "VALUES (:ts, :batch, :kind, :name, :ref_value, :cur_value, :distance, :threshold, :exceeded)",
                        [{"ts": ts, "batch": str(batch), **i} for i in items])
    return ts
