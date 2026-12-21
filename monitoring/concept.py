"""개념 드리프트(근사): predictions ⨝ labels(block_id) 로 일차별 recall · pred_rate · true_rate (명세서 10장).

- recall    = 실제 이상(label=1) 중 모델이 이상으로 판정한 비율. 실제 이상이 없으면 None
- pred_rate = 이상 판정(is_anomaly=1) 비율
- true_rate = 실제 이상 비율
같은 블록이 여러 번 판정됐으면 마지막 판정, 정답도 마지막 도착분을 쓴다.
드리프트 배치("drift")는 ② 송신기가 day 없이(NULL) 저장하므로 day IS NULL 인 행으로 계산한다.
(day_drift 는 day_06 과 block_id 가 같아서 day 로 나눠야 섞이지 않는다.)
"""
from __future__ import annotations

import sqlite3

from monitoring.settings import DRIFT_DAY


def _has(con: sqlite3.Connection, table: str) -> bool:
    return con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


def concept_metrics(con: sqlite3.Connection, day) -> dict:
    """{'n', 'recall', 'pred_rate', 'true_rate'}. 표가 없거나 맞춰 볼 행이 없으면 값은 None, n=0."""
    empty = {"n": 0, "recall": None, "pred_rate": None, "true_rate": None}
    if not (_has(con, "predictions") and _has(con, "labels")):
        return empty
    if str(day) == DRIFT_DAY:
        cond_p, cond_l, args = "day IS NULL", "day IS NULL", ()
    else:
        cond_p, cond_l, args = "day = ?", "day = ?", (int(day), int(day))
    q = f"""
    WITH p AS (SELECT block_id, is_anomaly FROM predictions
               WHERE rowid IN (SELECT MAX(rowid) FROM predictions WHERE {cond_p} GROUP BY block_id)),
         l AS (SELECT block_id, label FROM labels
               WHERE rowid IN (SELECT MAX(rowid) FROM labels WHERE {cond_l} GROUP BY block_id))
    SELECT COUNT(*) AS n,
           SUM(CASE WHEN p.is_anomaly=1 THEN 1 ELSE 0 END) AS pred_pos,
           SUM(CASE WHEN l.label=1 THEN 1 ELSE 0 END) AS true_pos,
           SUM(CASE WHEN l.label=1 AND p.is_anomaly=1 THEN 1 ELSE 0 END) AS hit
    FROM p JOIN l USING (block_id)"""
    r = con.execute(q, args).fetchone()
    n = r["n"] or 0
    if not n:
        return empty
    true_pos = r["true_pos"] or 0
    return {"n": n,
            "recall": (r["hit"] or 0) / true_pos if true_pos else None,
            "pred_rate": (r["pred_pos"] or 0) / n,
            "true_rate": true_pos / n}
