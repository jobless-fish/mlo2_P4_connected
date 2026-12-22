"""명세서 v1.3 8장 운영 DB 초기화. python -m dashboard.ops_schema"""
import os
import sqlite3
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS predictions (
 ts TEXT NOT NULL, block_id TEXT NOT NULL, batch INTEGER,
 anomaly_prob REAL NOT NULL, is_anomaly INTEGER NOT NULL, model_version TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_predictions_ts ON predictions(ts);
CREATE TABLE IF NOT EXISTS labels (
 block_id TEXT NOT NULL, batch INTEGER, label INTEGER NOT NULL, arrived_ts TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_labels_block ON labels(block_id);
CREATE TABLE IF NOT EXISTS alerts (
 ts TEXT NOT NULL, kind TEXT NOT NULL, message TEXT NOT NULL, sent_to TEXT);
CREATE TABLE IF NOT EXISTS drift (
 ts TEXT NOT NULL, batch TEXT NOT NULL, drift_share REAL, detected INTEGER,
 report_path TEXT, recall REAL, pred_rate REAL, true_rate REAL);
"""


def initialize(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path, timeout=5)
    try:
        # 옛 일차(day) DB 는 바꾸지 않고 멈춘다. 3일차와 배치 3 은 다른 데이터다 (api/db.py 와 같은 규칙)
        for table in ('predictions', 'labels', 'quarantine', 'drift', 'drift_items'):
            if 'day' in [row[1] for row in connection.execute(f'PRAGMA table_info({table})')]:
                raise RuntimeError(f'옛 일차(day) 구조의 DB 입니다: {path}. 이 DB 파일과 -wal·-shm 파일을 다른 폴더로 '
                                   '옮긴 뒤 다시 켜 주세요. 배치 구조의 새 DB 가 자동으로 만들어집니다.')
        connection.execute('PRAGMA journal_mode=WAL')
        connection.execute('PRAGMA busy_timeout=5000')
        connection.executescript(SCHEMA)
    finally:
        connection.close()


if __name__ == '__main__':
    initialize(os.getenv('OPS_DB') or os.getenv('DB_PATH') or 'db/ops.db')
