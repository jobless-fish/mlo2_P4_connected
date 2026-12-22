"""로그 단위(STREAM) 운영 DB 집계 — 읽기 전용.

시계 두 가지를 구분한다 (기획안 v4 '시계 기준').
- 서버 시각: 수신 처리량, 피드 끊김, 경보가 기록된 시각. 실시간 탭의 가로축.
- 로그 시각: 블록 종료·무로그 판단. "지금" = 받은 로그 중 가장 늦은 ts.

판정 행 규칙(기획안): 블록마다 첫 경보 1행 + 종료 때 최종 1행.
- 종료 행: reason 이 CLOSE_REASONS 중 하나. 블록당 최종 판정은 이 행이다.
- 경보 행: 종료 행이 아니고 is_anomaly = 1 (rule:E7 · model 등).
- 무로그(silence) 종료는 경보이면서 종료다.
②가 확정한 reason 값이 다르면 CLOSE_REASONS 와 reason_group 만 고친다.
"""
from __future__ import annotations

from datetime import datetime, timezone

from dashboard.monitor import _has_table, _iso, _rate, _readonly

CLOSE_REASONS = ('silence', 'after_delete', 'idle', 'end_of_stream')
STREAM_TABLES = ('raw_logs', 'block_state')
CLOSE_SQL = "reason IN ('silence', 'after_delete', 'idle', 'end_of_stream')"
# 블록의 첫 경보 행만: 경보 행이거나, 앞선 경보가 없는 무로그 종료 행
FIRST_ALERT_SQL = """{p}.is_anomaly = 1 AND (({p}.reason NOT IN ('silence', 'after_delete', 'idle', 'end_of_stream'))
    OR ({p}.reason = 'silence' AND NOT EXISTS (SELECT 1 FROM predictions q WHERE q.block_id = {p}.block_id
        AND q.rowid < {p}.rowid AND q.is_anomaly = 1)))"""
EPOCH = "CAST(strftime('%s', {}) AS INTEGER)"
# 블록 진행 단계: 쓰기 완료 = E26 3회, 삭제 완료 = E21 3회 (기획안 '블록 종료 기준')
STAGE_SQL = """CASE WHEN COALESCE(e21.cnt, 0) >= 3 THEN '삭제 완료'
                    WHEN COALESCE(e26.cnt, 0) >= 3 THEN '쓰기 완료'
                    ELSE '쓰기 중' END"""
STAGE_JOIN = """LEFT JOIN block_events e26 ON e26.block_id = s.block_id AND e26.event_id = 'E26'
                LEFT JOIN block_events e21 ON e21.block_id = s.block_id AND e21.event_id = 'E21'"""
# 단계별 무로그 기준(초): 쓰기 중 600초면 이상, 삭제 완료 1,800초면 닫힘, 그 사이 24시간
STAGE_LIMIT = {'쓰기 중': 600, '쓰기 완료': 24 * 3600, '삭제 완료': 1800}


def reason_group(reason):
    if not reason:
        return '미확인'
    if reason.startswith('rule'):
        return '규칙'
    if reason == 'model':
        return '모델'
    if reason == 'silence':
        return '무로그'
    return '종료'


def is_stream(path):
    """STREAM 표(raw_logs·block_state)가 있으면 True. DB가 없거나 읽지 못하면 False."""
    try:
        with _readonly(path) as db:
            return all(_has_table(db, name) for name in STREAM_TABLES)
    except Exception:      # noqa: BLE001 - 판별 실패는 기존 화면으로
        return False


def _columns(db, table):
    return {row[1] for row in db.execute(f'PRAGMA table_info({table})')}


def realtime(path, minutes=60, bucket_seconds=60, now=None, feed=50):
    if bucket_seconds not in (30, 60, 300) or not 5 <= minutes <= 1440:
        raise ValueError('집계 간격 또는 조회 범위가 올바르지 않습니다.')
    now = int(now if now is not None else datetime.now(timezone.utc).timestamp())
    ingested = EPOCH.format('ingested_ts')
    with _readonly(path) as db:
        head = db.execute(f"SELECT MAX({ingested}) AS last_in, MAX(ts) AS log_now, COUNT(*) AS lines FROM raw_logs").fetchone()
        result = {'now': _iso(now), 'last_ingested': _iso(head['last_in']) if head['last_in'] else None,
                  'log_now': head['log_now'], 'total_lines': head['lines'], 'buckets': [], 'alerts_feed': [],
                  'recent_logs': [], 'stages': [], 'anchored_to_latest': False, 'feed_lag': None,
                  'lines_per_sec': None, 'quarantine': None, 'alerts': [], 'has_reason': False}
        if head['last_in'] is None:
            return result
        result['feed_lag'] = max(0, now - head['last_in'])
        anchor = now
        if head['last_in'] < now - minutes * 60 or head['last_in'] > now + 300:
            anchor, result['anchored_to_latest'] = head['last_in'], True
        end = anchor // bucket_seconds * bucket_seconds + bucket_seconds
        start = end - minutes * 60
        result.update(start=_iso(start), end=_iso(end))
        recent = db.execute(f"SELECT COUNT(*) FROM raw_logs WHERE {ingested} > ?", (head['last_in'] - 60,)).fetchone()[0]
        result['lines_per_sec'] = recent / 60
        lines = {r[0]: r[1] for r in db.execute(f"""SELECT ({ingested} / ?) * ? AS b, COUNT(*) FROM raw_logs
            WHERE {ingested} >= ? AND {ingested} < ? GROUP BY b""", (bucket_seconds, bucket_seconds, start, end))}
        has_reason = {'n_events', 'reason'} <= _columns(db, 'predictions')
        result['has_reason'] = has_reason
        alerts = {}
        if has_reason:
            pts = EPOCH.format('ts')
            for row in db.execute(f"""SELECT ({pts} / ?) * ? AS b, reason, COUNT(*) AS n FROM predictions p
                WHERE {FIRST_ALERT_SQL.format(p='p')} AND {pts} >= ? AND {pts} < ?
                GROUP BY b, reason""", (bucket_seconds, bucket_seconds, start, end)):
                group = reason_group(row['reason'])
                alerts.setdefault(row['b'], {}).setdefault(group, 0)
                alerts[row['b']][group] += row['n']
            result['alerts_feed'] = [dict(r) for r in db.execute(f"""
                SELECT p.ts, p.block_id, p.reason, p.n_events, p.anomaly_prob, p.model_version
                FROM predictions p WHERE {FIRST_ALERT_SQL.format(p='p')}
                AND {EPOCH.format('p.ts')} >= ? AND {EPOCH.format('p.ts')} < ?
                ORDER BY p.ts DESC, p.rowid DESC LIMIT ?""", (start, end, feed))]
        for epoch in range(start, end, bucket_seconds):
            groups = alerts.get(epoch, {})
            result['buckets'].append({'ts': _iso(epoch), 'lines': lines.get(epoch, 0),
                                      **{g: groups.get(g, 0) for g in ('규칙', '모델', '무로그')}})
        result['recent_logs'] = [dict(r) for r in db.execute(
            "SELECT ts, ingested_ts, line_no, block_id, event_id FROM raw_logs ORDER BY rowid DESC LIMIT 200")]
        result['stages'] = stages(db, head['log_now'])
        if _has_table(db, 'quarantine'):
            q = db.execute(f"""SELECT COUNT(*) AS n, SUM(CASE WHEN reason = 'E_UNK' THEN 1 ELSE 0 END) AS unk
                FROM quarantine WHERE {EPOCH.format('ts')} >= ? AND {EPOCH.format('ts')} < ?""", (start, end)).fetchone()
            window_lines = sum(lines.values())
            result['quarantine'] = {'n': q['n'], 'e_unk': q['unk'] or 0, 'lines': window_lines,
                                    'e_unk_rate': _rate(q['unk'] or 0, window_lines)}
        if _has_table(db, 'alerts'):
            result['alerts'] = [dict(r) for r in db.execute(f"""SELECT ts, kind, message FROM alerts
                WHERE {EPOCH.format('ts')} >= ? AND {EPOCH.format('ts')} < ? ORDER BY ts DESC LIMIT ?""", (start, end, feed))]
    return result


def stages(db, log_now):
    """열린 블록을 진행 단계별로 세고, 단계 기준 시간에 가까운(80% 넘은) 블록 수를 함께 센다."""
    if log_now is None:
        return []
    rows = db.execute(f"""SELECT {STAGE_SQL} AS stage, COUNT(*) AS n,
            SUM(CASE WHEN {STAGE_SQL} = '쓰기 중' AND (julianday(?) - julianday(s.last_ts)) * 86400 >= 480 THEN 1
                     WHEN {STAGE_SQL} = '삭제 완료' AND (julianday(?) - julianday(s.last_ts)) * 86400 >= 1440 THEN 1
                     ELSE 0 END) AS near
        FROM block_state s {STAGE_JOIN} WHERE s.status = 'open' GROUP BY 1""", (log_now, log_now)).fetchall()
    order = list(STAGE_LIMIT)
    return sorted([dict(r) for r in rows], key=lambda r: order.index(r['stage']) if r['stage'] in order else 9)


def open_blocks(path, limit=500):
    """열린 블록 목록(로그 시각 기준 무로그 시간·단계·경보 여부). 무로그 기준에 가까운 순."""
    with _readonly(path) as db:
        log_now = db.execute('SELECT MAX(ts) FROM raw_logs').fetchone()[0]
        if log_now is None:
            return {'log_now': None, 'blocks': [], 'total_open': 0, 'stage_counts': {}, 'alerted': 0}
        has_reason = {'reason'} <= _columns(db, 'predictions')
        alert_join = (f"""LEFT JOIN (SELECT block_id, MIN(rowid) AS rid FROM predictions WHERE is_anomaly = 1
                         AND NOT {CLOSE_SQL} GROUP BY block_id) a ON a.block_id = s.block_id
                      LEFT JOIN predictions p ON p.rowid = a.rid""" if has_reason else '')
        alert_cols = 'p.reason AS alert_reason, p.n_events AS alert_at, p.anomaly_prob AS alert_prob' if has_reason else \
            'NULL AS alert_reason, NULL AS alert_at, NULL AS alert_prob'
        rows = [dict(r) for r in db.execute(f"""
            SELECT s.block_id, s.first_ts, s.last_ts, s.n_lines, {STAGE_SQL} AS stage,
                CAST((julianday(?) - julianday(s.last_ts)) * 86400 AS INTEGER) AS silent_sec, {alert_cols}
            FROM block_state s {STAGE_JOIN} {alert_join}
            WHERE s.status = 'open'""", (log_now,))]
        for row in rows:
            row['limit_sec'] = STAGE_LIMIT.get(row['stage'])
            row['progress'] = min(1.0, row['silent_sec'] / row['limit_sec']) if row['limit_sec'] else None
        rows.sort(key=lambda r: (r['alert_reason'] is None, -(r['progress'] or 0)))
        counts = {}
        for row in rows:
            counts[row['stage']] = counts.get(row['stage'], 0) + 1
        return {'log_now': log_now, 'blocks': rows[:limit], 'total_open': len(rows), 'stage_counts': counts,
                'alerted': sum(1 for row in rows if row['alert_reason'] is not None)}


def block_detail(path, block_id):
    """블록 하나의 로그 줄과 판정 행. 경보가 몇 번째 줄에서 났는지 대조한다."""
    with _readonly(path) as db:
        lines = [dict(r) for r in db.execute("""SELECT ts, ingested_ts, line_no, event_id FROM raw_logs
            WHERE block_id = ? ORDER BY ts, line_no""", (block_id,))]
        cols = _columns(db, 'predictions')
        extra = ', n_events, reason' if {'n_events', 'reason'} <= cols else ', NULL AS n_events, NULL AS reason'
        decisions = [dict(r) for r in db.execute(f"""SELECT ts, anomaly_prob, is_anomaly, model_version{extra}
            FROM predictions WHERE block_id = ? ORDER BY rowid""", (block_id,))]
        state = db.execute('SELECT * FROM block_state WHERE block_id = ?', (block_id,)).fetchone()
        label = db.execute('SELECT label FROM labels WHERE block_id = ? ORDER BY rowid DESC LIMIT 1', (block_id,)).fetchone() \
            if _has_table(db, 'labels') else None
    return {'lines': lines, 'decisions': decisions, 'state': dict(state) if state else None,
            'label': label[0] if label else None}


def cumulative(path):
    """닫힌 블록 기준 누적. 시간 축은 블록의 마지막 로그 시각(1시간 단위, 기획안 드리프트 검사 단위와 같음)."""
    with _readonly(path) as db:
        totals = dict(db.execute("""SELECT (SELECT COUNT(*) FROM raw_logs) AS lines,
            (SELECT COUNT(*) FROM block_state) AS blocks,
            (SELECT COUNT(*) FROM block_state WHERE status = 'open') AS open_blocks,
            (SELECT MIN(ts) FROM raw_logs) AS log_first, (SELECT MAX(ts) FROM raw_logs) AS log_last""").fetchone())
        result = {'totals': totals, 'hourly': [], 'reasons': [], 'delay': [], 'confusion': None,
                  'quarantine': [], 'has_reason': False}
        if not {'n_events', 'reason'} <= _columns(db, 'predictions'):
            return result
        result['has_reason'] = True
        final = f"""SELECT block_id, is_anomaly, reason FROM predictions WHERE rowid IN (
            SELECT MAX(rowid) FROM predictions WHERE {CLOSE_SQL} GROUP BY block_id)"""
        result['hourly'] = [dict(r) for r in db.execute(f"""
            SELECT strftime('%Y-%m-%d %H:00:00', s.last_ts) AS hour, COUNT(*) AS closed,
                SUM(CASE WHEN f.is_anomaly = 1 THEN 1 ELSE 0 END) AS anomalies,
                SUM(CASE WHEN f.is_anomaly NOT IN (0, 1) OR f.is_anomaly IS NULL THEN 1 ELSE 0 END) AS unknown
            FROM block_state s JOIN ({final}) f ON f.block_id = s.block_id
            WHERE s.status != 'open' GROUP BY 1 ORDER BY 1""")]
        first_alert = f"""SELECT block_id, reason, n_events FROM predictions p WHERE {FIRST_ALERT_SQL.format(p='p')}"""
        reasons = {}
        for row in db.execute(f'SELECT reason, COUNT(*) AS n FROM ({first_alert}) GROUP BY reason'):
            reasons[reason_group(row['reason'])] = reasons.get(reason_group(row['reason']), 0) + row['n']
            if row['reason'] and row['reason'].startswith('rule:'):
                result.setdefault('rules', []).append({'rule': row['reason'][5:], 'n': row['n']})
        result['reasons'] = [{'group': k, 'n': v} for k, v in reasons.items()]
        result['delay'] = [dict(r) for r in db.execute(f"""SELECT reason, n_events FROM ({first_alert})
            WHERE n_events IS NOT NULL""")]
        if _has_table(db, 'labels'):
            cells = {(r['pred'], r['label']): r['n'] for r in db.execute(f"""
                SELECT f.is_anomaly AS pred, l.label AS label, COUNT(*) AS n FROM ({final}) f
                JOIN labels l ON l.block_id = f.block_id
                    AND l.rowid = (SELECT MAX(l2.rowid) FROM labels l2 WHERE l2.block_id = f.block_id)
                WHERE f.is_anomaly IN (0, 1) AND l.label IN (0, 1) GROUP BY 1, 2""")}
            tp, fp, fn, tn = (cells.get(k, 0) for k in ((1, 1), (1, 0), (0, 1), (0, 0)))
            precision, recall = _rate(tp, tp + fp), _rate(tp, tp + fn)
            f1 = None if precision is None or recall is None else (
                2 * precision * recall / (precision + recall) if precision + recall else 0.0)
            result['confusion'] = {'tp': tp, 'fp': fp, 'fn': fn, 'tn': tn, 'matched': tp + fp + fn + tn,
                                   'precision': precision, 'recall': recall, 'f1': f1,
                                   'false_per_1k': _rate(fp * 1000, fp + tn)}
        if _has_table(db, 'quarantine'):
            result['quarantine'] = [dict(r) for r in db.execute(
                "SELECT reason, COUNT(*) AS n FROM quarantine GROUP BY reason ORDER BY n DESC")]
        return result
