"""한 화면 대시보드용 운영 DB 집계 (읽기 전용).

- 실시간: 기준 시각에서 최근 N분을 분 단위로 집계한다. 기준 시각은 현재이며,
  최근 N분에 판정이 없으면 마지막 판정 시각으로 옮기고 그 사실을 함께 돌려준다.
- 누적: 표 전체를 SQL로 집계한다. 화면 표의 최근 1,000행 제한과 관계없다.
- 미확인 값(판정·정답·시각 형식 오류)은 0이나 정상으로 채우지 않고 따로 센다.
"""
from __future__ import annotations

import sqlite3
import threading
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


def _min(a, b):
    return b if a is None else (a if b is None else min(a, b))


def _max(a, b):
    return b if a is None else (a if b is None else max(a, b))


def _add(target, row):
    for key in ('total', 'known', 'anomalies'):
        target[key] += row[key] or 0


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
    """표 전체 누적 집계. 정답은 블록별 마지막 판정과 마지막 정답을 연결해 계산한다.

    판정 표는 한 번만 훑는다(날짜 × 모델 × 배치로 묶은 뒤 파이썬에서 다시 합친다). 47만 건 DB 에서
    날짜별·모델별·배치별을 따로 훑으면 PC 에서 13초 넘게 걸렸다 (12/22).
    """
    with _readonly(path) as db:
        unit, label_unit = unit_column(db, 'predictions'), unit_column(db, 'labels')
        groups = db.execute(f"""
            SELECT date(ts, '+9 hours') AS date, COALESCE(model_version, '미확인') AS model_version,
                {unit or 'NULL'} AS batch, COUNT(*) AS total,
                SUM(CASE WHEN is_anomaly IN (0, 1) THEN 1 ELSE 0 END) AS known,
                SUM(CASE WHEN is_anomaly = 1 THEN 1 ELSE 0 END) AS anomalies,
                MIN(ts) AS first_ts, MAX(ts) AS last_ts, MIN(rowid) AS first_row
            FROM predictions GROUP BY 1, 2, 3""").fetchall()
        blocks = db.execute('SELECT COUNT(DISTINCT block_id) FROM predictions').fetchone()[0]
        totals = {'total': 0, 'known': 0, 'anomalies': 0, 'blocks': blocks, 'first_ts': None, 'last_ts': None}
        by_date, by_model, by_batch = {}, {}, {}
        for row in groups:
            for key in ('total', 'known', 'anomalies'):
                totals[key] += row[key] or 0
            totals['first_ts'] = _min(totals['first_ts'], row['first_ts'])
            totals['last_ts'] = _max(totals['last_ts'], row['last_ts'])
            if row['date'] is not None:
                _add(by_date.setdefault(row['date'], {'date': row['date'], 'total': 0, 'known': 0, 'anomalies': 0}), row)
            model = by_model.setdefault(row['model_version'], {'model_version': row['model_version'], 'total': 0, 'known': 0,
                                                               'anomalies': 0, 'first_ts': None, 'last_ts': None, '_row': row['first_row']})
            _add(model, row)
            model['first_ts'], model['last_ts'] = _min(model['first_ts'], row['first_ts']), _max(model['last_ts'], row['last_ts'])
            model['_row'] = min(model['_row'], row['first_row'])
            if row['batch'] is not None:
                _add(by_batch.setdefault(row['batch'], {'batch': row['batch'], 'total': 0, 'known': 0, 'anomalies': 0}), row)
        if not groups:
            totals.update(known=None, anomalies=None)       # 판정이 없으면 0 이 아니라 모름 (예전 SQL 의 SUM 과 같음)
        models = sorted(by_model.values(), key=lambda m: m.pop('_row'))
        result = {'totals': totals, 'by_date': [by_date[k] for k in sorted(by_date)], 'by_batch': [], 'unit': UNIT_LABEL.get(unit),
                  'by_model': models, 'confusion': None, 'labels': None, 'alerts_by_kind': [], 'alert_error': None}
        has_labels = _has_table(db, 'labels')
        if unit:
            labelled = {}
            if has_labels and label_unit == unit:
                labelled = {row[0]: row for row in db.execute(f"""SELECT {unit}, SUM(CASE WHEN label IN (0, 1) THEN 1 ELSE 0 END),
                    SUM(CASE WHEN label = 1 THEN 1 ELSE 0 END) FROM labels WHERE {unit} IS NOT NULL GROUP BY {unit}""")}
            for key in sorted(by_batch):
                found = labelled.get(key)
                result['by_batch'].append({**by_batch[key], 'labelled': found[1] if found else None,
                                           'positives': found[2] if found else None})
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


def alert_counts(path):
    """알림 종류별 건수만 센다 (자동화 탭용 가벼운 조회). alerts 표가 없으면 None."""
    with _readonly(path) as db:
        if not _has_table(db, 'alerts'):
            return None
        return [dict(row) for row in db.execute(
            "SELECT COALESCE(kind, '미확인') AS kind, COUNT(*) AS n FROM alerts GROUP BY 1 ORDER BY 2 DESC")]


def _signature(path):
    """표가 바뀌었는지 싸게 알아보는 값 (표마다 마지막 rowid)."""
    with _readonly(path) as db:
        return tuple(db.execute(f'SELECT MAX(rowid) FROM {name}').fetchone()[0] if _has_table(db, name) else None
                     for name in ('predictions', 'labels', 'alerts'))


_CACHE = {}
_LOCK = threading.Lock()
_RUNNING = set()


def cumulative_cached(path, max_age=60, now=None):
    """누적 집계를 저장해 두고 다시 쓴다. (결과, 계산 시각 epoch, 새로 계산 중인지).

    - 표가 그대로면 저장한 결과를 그대로 쓴다.
    - 표가 바뀌었으면 저장한 결과를 먼저 보여 주고, max_age 초가 지났을 때만 뒤에서 다시 계산한다.
    - 저장한 결과가 없으면 None 을 돌려주고 뒤에서 계산을 시작한다 (화면은 "집계 중"을 보여 준다).
    """
    key = str(Path(path).resolve())
    now = now if now is not None else datetime.now(timezone.utc).timestamp()
    signature = _signature(path)
    with _LOCK:
        cached = _CACHE.get(key)
        if cached and cached[1] == signature:
            return cached[2], cached[0], False
        stale = cached is not None and now - cached[0] < max_age
        running = key in _RUNNING
        if not stale and not running:
            _RUNNING.add(key)
            threading.Thread(target=_refresh, args=(path, key, signature), daemon=True).start()
            running = True
    return (cached[2], cached[0], running) if cached else (None, None, running)


def _refresh(path, key, signature):
    try:
        result = cumulative(path)
        with _LOCK:
            _CACHE[key] = (datetime.now(timezone.utc).timestamp(), signature, result)
    except Exception as error:      # noqa: BLE001 - 화면에서 오류를 보여 줄 수 있게 남긴다
        with _LOCK:
            _CACHE[key] = (datetime.now(timezone.utc).timestamp(), None, {'error': f'{type(error).__name__}: {error}'})
    finally:
        with _LOCK:
            _RUNNING.discard(key)
