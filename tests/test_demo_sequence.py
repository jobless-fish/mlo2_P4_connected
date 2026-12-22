"""② 시연 대조 스크립트 (streamer/demo_sequence.py) — 보낼 내용과 DB 대조."""
import sqlite3

import pandas as pd

from api.features import FEATURES
from streamer import demo_sequence as ds


def _row(**kw):
    base = {"block_id": "blk_1", "label": 0, **{f: 0 for f in FEATURES}}
    base.update(kw)
    return next(pd.DataFrame([base]).itertuples(index=False))


def test_payload_per_step():
    r = _row(E5=3)
    assert ds.payload("1 정상", r) == {"block_id": "demo-blk_1", "counts": {f: (3 if f == "E5" else 0) for f in FEATURES}}
    assert ds.payload("3 미지 템플릿", r)["counts"]["E30"] == 2
    assert ds.payload("4 깨진 입력", r)["counts"]["E5"] == -1
    assert "E30" not in ds.payload("2 실제 이상", r)["counts"]


def test_db_record_reads_predictions_and_quarantine():
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE predictions (block_id TEXT, is_anomaly INT, model_version TEXT)")
    con.execute("CREATE TABLE quarantine (block_id TEXT, reason TEXT)")
    con.execute("INSERT INTO predictions VALUES ('demo-a', 1, '3')")
    con.execute("INSERT INTO quarantine VALUES ('demo-b', 'unknown_template')")
    assert ds.db_record(con, "demo-a") == "predictions (이상=1, v3)"
    assert ds.db_record(con, "demo-b") == "quarantine unknown_template"
    assert ds.db_record(con, "demo-c") == "기록 없음"
