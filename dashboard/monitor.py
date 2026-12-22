"""한 화면 대시보드용 운영 DB 집계 (읽기 전용).

- 실시간: 기준 시각에서 최근 N분을 분 단위로 집계한다. 기준 시각은 현재이며,
  최근 N분에 판정이 없으면 마지막 판정 시각으로 옮기고 그 사실을 함께 돌려준다.
- 누적: 표 전체를 SQL로 집계한다. 화면 표의 최근 1,000행 제한과 관계없다.
- 미확인 값(판정·정답·시각 형식 오류)은 0이나 정상으로 채우지 않고 따로 센다.
"""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

EPOCH = "CAST(strftime('%s', ts) AS INTEGER)"


def _iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec='seconds')


@contextmanager
def _readonly(path):
    path = Path(path).resolve()
    if not path.exists():
        raise FileNotFoundError(str(path))
    connection = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute('PRAGMA busy_timeout=5000')
        connection.execute('PRAGMA query_only=ON')
        connection.execute('BEGIN')
        yield connection
    finally:
        connection.close()


def _has_table(connection, name):
    return connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def unit_column(connection, table):
    """배치 번호 칸 이름. 새 DB 는 batch, 12/22 이전 DB 는 day(일차, 배치와 다른 값)."""
    if not _has_table(connection, table):
        return None
    columns = [row[1] for row in connection.execute(f'PRAGMA table_info({table})')]
    return 'batch' if 'batch' in columns else ('day' if 'day' in columns else None)  # day-ok: 12/22 이전 일차 DB 를 "일차"로 읽기만 함


UNIT_LABEL = {'batch': '배치', 'day': '일차'}  # day-ok: 12/22 이전 일차 DB 를 "일차"로 읽기만 함


def _rate(part, whole):
    return part / whole if whole else None


def realtime(path, minutes=60, bucket_seconds=60, now=None, feed=50):
    """최근 N분 처리량·이상 판정률·알림. now 는 시험용 epoch(초)."""
    if bucket_seconds not in (30, 60, 300) or not 5 <= minutes <= 1440:
        raise ValueError('집계 간격 또는 조회 범위가 올바르지 않습니다.')
    now = int(now if now is not None else datetime.now(timezone.utc).timestamp())
    with _readonly(path) as db:
        head = db.execute(f"""SELECT MAX({EPOCH}) AS latest, COUNT(*) AS total,
            SUM(CASE WHEN {EPOCH} IS NULL THEN 1 ELSE 0 END) AS invalid FROM predictions""").fetchone()
        result = {'now': _iso(now), 'latest': _iso(head['latest']) if head['latest'] else None,
                  'invalid_timestamps': head['invalid'] or 0, 'total_rows': head['total'],
                  'buckets': [], 'anomalies': [], 'alerts': [], 'alert_error': None, 'anchored_to_latest': False,
                  'labels_in_window': None}
        if head['latest'] is None:
            return result
        anchor = now
        if head['latest'] < now - minutes * 60 or head['latest'] > now + 300:
            anchor = head['latest']           # 최근 구간에 판정이 없거나 시계가 다르면 마지막 판정 기준
            result['anchored_to_latest'] = True
        end = anchor // bucket_seconds * bucket_seconds + bucket_seconds
        start = end - minutes * 60
        result.update(start=_iso(start), end=_iso(end), anchor=_iso(anchor),
                      seconds_since_latest=max(0, now - head['latest']))
        rows = {row['bucket']: row for row in db.execute(f"""
            SELECT ({EPOCH} / ?) * ? AS bucket, COUNT(*) AS total,
                SUM(CASE WHEN is_anomaly IN (0, 1) THEN 1 ELSE 0 END) AS known,
                SUM(CASE WHEN is_anomaly = 1 THEN 1 ELSE 0 END) AS anomalies,
                AVG(CASE WHEN anomaly_prob BETWEEN 0 AND 1 THEN anomaly_prob END) AS mean_prob
            FROM predictions WHERE {EPOCH} >= ? AND {EPOCH} < ? GROUP BY bucket""",
            (bucket_seconds, bucket_seconds, start, end))}
        for epoch in range(start, end, bucket_seconds):
            row = rows.get(epoch)
            known = row['known'] if row else 0
            result['buckets'].append({
                'ts': _iso(epoch), 'total': row['total'] if row else 0, 'known': known,
                'anomalies': row['anomalies'] if known else None,
                'rate': _rate(row['anomalies'], known) if row else None,
                'mean_prob': row['mean_prob'] if row else None})
        unit = unit_column(db, 'predictions')
        result['unit'] = UNIT_LABEL.get(unit)
        result['anomalies'] = [dict(row) for row in db.execute(f"""
            SELECT ts, block_id, {unit or 'NULL'} AS batch, anomaly_prob, model_version FROM predictions
            WHERE is_anomaly = 1 AND {EPOCH} >= ? AND {EPOCH} < ?
            ORDER BY {EPOCH} DESC, rowid DESC LIMIT ?""", (start, end, feed))]
        result['probabilities'] = [row[0] for row in db.execute(f"""
            SELECT anomaly_prob FROM predictions WHERE {EPOCH} >= ? AND {EPOCH} < ?
            AND anomaly_prob BETWEEN 0 AND 1 ORDER BY rowid DESC LIMIT 5000""", (start, end))]
        latest_model = db.execute('SELECT model_version FROM predictions ORDER BY rowid DESC LIMIT 1').fetchone()
        result['latest_model'] = latest_model[0] if latest_model else None
        if _has_table(db, 'alerts'):
            result['alerts'] = [dict(row) for row in db.execute(f"""
                SELECT ts, kind, message FROM alerts WHERE {EPOCH} >= ? AND {EPOCH} < ?
                ORDER BY {EPOCH} DESC, rowid DESC LIMIT ?""", (start, end, feed))]
        else:
            result['alert_error'] = 'alerts 표 없음'
        if _has_table(db, 'labels'):
            result['labels_in_window'] = db.execute(
                "SELECT COUNT(*) FROM labels WHERE CAST(strftime('%s', arrived_ts) AS INTEGER) >= ? "
                "AND CAST(strftime('%s', arrived_ts) AS INTEGER) < ?", (start, end)).fetchone()[0]
        return result


def cumulative(path):
    """표 전체 누적 집계. 정답은 블록별 마지막 판정과 마지막 정답을 연결해 계산한다."""
    with _readonly(path) as db:
        totals = dict(db.execute("""SELECT COUNT(*) AS total,
            SUM(CASE WHEN is_anomaly IN (0, 1) THEN 1 ELSE 0 END) AS known,
            SUM(CASE WHEN is_anomaly = 1 THEN 1 ELSE 0 END) AS anomalies,
            COUNT(DISTINCT block_id) AS blocks, MIN(ts) AS first_ts, MAX(ts) AS last_ts
            FROM predictions""").fetchone())
        unit, label_unit = unit_column(db, 'predictions'), unit_column(db, 'labels')
        result = {'totals': totals, 'by_date': [], 'by_batch': [], 'unit': UNIT_LABEL.get(unit), 'by_model': [],
                  'confusion': None, 'labels': None, 'alerts_by_kind': [], 'alert_error': None}
        result['by_date'] = [dict(row) for row in db.execute("""
            SELECT date(ts, '+9 hours') AS date, COUNT(*) AS total,
                SUM(CASE WHEN is_anomaly IN (0, 1) THEN 1 ELSE 0 END) AS known,
                SUM(CASE WHEN is_anomaly = 1 THEN 1 ELSE 0 END) AS anomalies
            FROM predictions WHERE date(ts) IS NOT NULL GROUP BY 1 ORDER BY 1""")]
        result['by_model'] = [dict(row) for row in db.execute("""
            SELECT COALESCE(model_version, '미확인') AS model_version, COUNT(*) AS total,
                SUM(CASE WHEN is_anomaly IN (0, 1) THEN 1 ELSE 0 END) AS known,
                SUM(CASE WHEN is_anomaly = 1 THEN 1 ELSE 0 END) AS anomalies,
                MIN(ts) AS first_ts, MAX(ts) AS last_ts
            FROM predictions GROUP BY 1 ORDER BY MIN(rowid)""")]
        has_labels = _has_table(db, 'labels')
        if unit:
            joined = has_labels and label_unit == unit
            label_columns = 'l.labelled, l.positives' if joined else 'NULL AS labelled, NULL AS positives'
            label_join = (f"LEFT JOIN (SELECT {unit} AS batch, SUM(CASE WHEN label IN (0, 1) THEN 1 ELSE 0 END) AS labelled, "
                          f"SUM(CASE WHEN label = 1 THEN 1 ELSE 0 END) AS positives "
                          f"FROM labels WHERE {unit} IS NOT NULL GROUP BY {unit}) l ON l.batch = p.batch") if joined else ''
            result['by_batch'] = [dict(row) for row in db.execute(f"""
                WITH p AS (SELECT {unit} AS batch, COUNT(*) AS total,
                        SUM(CASE WHEN is_anomaly IN (0, 1) THEN 1 ELSE 0 END) AS known,
                        SUM(CASE WHEN is_anomaly = 1 THEN 1 ELSE 0 END) AS anomalies
                    FROM predictions WHERE {unit} IS NOT NULL GROUP BY {unit})
                SELECT p.*, {label_columns}
                FROM p {label_join}
                ORDER BY p.batch""")]
        if has_labels:
            labels = dict(db.execute("""SELECT COUNT(*) AS total, COUNT(DISTINCT block_id) AS blocks
                FROM labels""").fetchone())
            # labels(block_id) 색인을 타도록 블록별 마지막 정답은 상관 부분질의로 고른다.
            cells = {(row['pred'], row['label']): row['n'] for row in db.execute("""
                WITH last_p AS (SELECT block_id, is_anomaly FROM predictions
                        WHERE rowid IN (SELECT MAX(rowid) FROM predictions GROUP BY block_id))
                SELECT p.is_anomaly AS pred, l.label AS label, COUNT(*) AS n
                FROM last_p p JOIN labels l ON l.block_id = p.block_id
                    AND l.rowid = (SELECT MAX(l2.rowid) FROM labels l2 WHERE l2.block_id = p.block_id)
                WHERE p.is_anomaly IN (0, 1) AND l.label IN (0, 1) GROUP BY 1, 2""")}
            tp, fp = cells.get((1, 1), 0), cells.get((1, 0), 0)
            fn, tn = cells.get((0, 1), 0), cells.get((0, 0), 0)
            matched = tp + fp + fn + tn
            precision, recall = _rate(tp, tp + fp), _rate(tp, tp + fn)
            if precision is None or recall is None:
                f1 = None                     # 양성 판정 또는 양성 정답이 없으면 계산하지 않는다
            else:
                f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
            labels.update(matched=matched)
            result['labels'] = labels
            result['confusion'] = {'tp': tp, 'fp': fp, 'fn': fn, 'tn': tn, 'matched': matched,
                                   'precision': precision, 'recall': recall,
                                   'f1': f1}
        if _has_table(db, 'alerts'):
            result['alerts_by_kind'] = [dict(row) for row in db.execute(
                "SELECT COALESCE(kind, '미확인') AS kind, COUNT(*) AS n FROM alerts GROUP BY 1 ORDER BY 2 DESC")]
        else:
            result['alert_error'] = 'alerts 표 없음'
        return result
