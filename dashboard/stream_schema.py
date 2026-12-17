"""로그 단위(STREAM) 파이프라인 표 초안 — 대시보드 화면 틀과 예제 자료용.

근거: 로그 단위 조기 탐지 파이프라인 기획안 v4(12/16), 전체 시스템 아키텍처(12/16) 3~5쪽.
②가 api/db.py 에 확정 표를 만들면 이 파일이 아니라 그 정의를 따른다. 이 파일은 운영 DB를 만들지 않는다.
열 이름이 확정 정의와 다르면 stream_monitor.py 의 질의만 맞추면 된다.
"""
import sqlite3
from contextlib import closing
from pathlib import Path

from dashboard.ops_schema import initialize

STREAM_SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_logs (
 ts TEXT NOT NULL, line_no INTEGER NOT NULL UNIQUE, block_id TEXT NOT NULL,
 event_id TEXT NOT NULL, parser_version TEXT NOT NULL, ingested_ts TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_raw_logs_ts ON raw_logs(ts);
CREATE INDEX IF NOT EXISTS idx_raw_logs_ingested ON raw_logs(ingested_ts);
CREATE INDEX IF NOT EXISTS idx_raw_logs_block ON raw_logs(block_id);
CREATE TABLE IF NOT EXISTS block_state (
 block_id TEXT PRIMARY KEY, first_ts TEXT NOT NULL, last_ts TEXT NOT NULL,
 n_lines INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'open', parser_version TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_block_state_open ON block_state(status, last_ts);
CREATE TABLE IF NOT EXISTS block_events (
 block_id TEXT NOT NULL, event_id TEXT NOT NULL, cnt INTEGER NOT NULL, PRIMARY KEY (block_id, event_id));
CREATE TABLE IF NOT EXISTS quarantine (
 ts TEXT NOT NULL, seq INTEGER, line_no INTEGER, reason TEXT NOT NULL, line TEXT);
CREATE INDEX IF NOT EXISTS idx_quarantine_ts ON quarantine(ts);
CREATE TABLE IF NOT EXISTS ops_hourly (
 hour TEXT PRIMARY KEY, predictions INTEGER NOT NULL, anomalies INTEGER NOT NULL,
 anomaly_rate REAL, days TEXT, versions TEXT, updated_at TEXT NOT NULL);
"""

# 기획안: predictions 에 n_events · reason 열 추가. 블록마다 첫 경보 1행 + 종료 때 최종 1행.
PREDICTION_COLUMNS = (('n_events', 'INTEGER'), ('reason', 'TEXT'))


def initialize_stream(path):
    """예제·시험용 DB에 기존 4표 + STREAM 초안 표를 만든다."""
    initialize(path)
    with closing(sqlite3.connect(Path(path), timeout=5)) as db, db:
        db.executescript(STREAM_SCHEMA)
        have = {row[1] for row in db.execute('PRAGMA table_info(predictions)')}
        for name, kind in PREDICTION_COLUMNS:
            if name not in have:
                db.execute(f'ALTER TABLE predictions ADD COLUMN {name} {kind}')
