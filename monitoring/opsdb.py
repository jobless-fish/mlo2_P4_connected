"""운영 DB(db/ops.db) 의 drift 표 쓰기. 정의는 명세서 8-1 과 같다 (IF NOT EXISTS 라 ⑤ 표 생성과 겹쳐도 됨)."""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

DRIFT_DDL = """CREATE TABLE IF NOT EXISTS drift (
  ts TEXT NOT NULL, day TEXT NOT NULL, drift_share REAL, detected INTEGER,
  report_path TEXT, recall REAL, pred_rate REAL, true_rate REAL)"""


def connect(path: Path | str) -> sqlite3.Connection:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(path), timeout=5)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=5000")
    return con


def now_ts() -> str:
    """UTC 'YYYY-MM-DD HH:MM:SS' (명세서 8-2 권장 형식, ② 와 같음)."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def write_drift(con: sqlite3.Connection, day, drift_share: float | None, detected: bool, report_path: str | None,
                concept: dict | None = None) -> None:
    con.execute(DRIFT_DDL)
    c = concept or {}
    con.execute("INSERT INTO drift (ts, day, drift_share, detected, report_path, recall, pred_rate, true_rate) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (now_ts(), str(day), drift_share, int(bool(detected)), report_path,
                 c.get("recall"), c.get("pred_rate"), c.get("true_rate")))
    con.commit()
