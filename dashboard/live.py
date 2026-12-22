"""운영 서비스 읽기 전용 조회. 연결 오류를 빈 정상 상태로 바꾸지 않는다."""
import base64
import json
import os
import re
import sqlite3
import tempfile
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9), name='KST')

TABLES = {'predictions', 'labels', 'alerts', 'drift', 'drift_items', 'alert_delivery', 'retrain_runs', 'alert_timing'}
MODEL_NAME = 'hdfs-anomaly'
METRICS = ('precision', 'recall', 'f1', 'pr_auc', 'alerts_per_1k')
DEFAULT_DAG_IDS = ('monitor_dag', 'train_dag', 'drift_dag', 'export_dag', 'cleanup_dag')


def display_time(value):
    if value is None or str(value).strip() == '':
        return None
    try:
        stamp = datetime.fromisoformat(str(value).strip().replace('Z', '+00:00'))
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return stamp.astimezone(KST).isoformat(timespec='seconds')
    except (ValueError, TypeError):
        return f'{value} (시각 형식 미확인)'


def read_table(path, table, limit=1000):
    if table not in TABLES or not 1 <= limit <= 10000:
        raise ValueError('조회할 표 또는 행 수가 올바르지 않습니다.')
    path = Path(path).resolve()
    connection = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute('PRAGMA busy_timeout=5000')
        connection.execute('PRAGMA query_only=ON')
        connection.execute('BEGIN')
        total = connection.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]
        rows = [dict(row) for row in connection.execute(
            f'SELECT * FROM {table} ORDER BY rowid DESC LIMIT ?', (limit,))]
    finally:
        connection.close()
    for row in rows:
        for key in ('ts', 'arrived_ts', 'alert_ts', 'at', 'started_at', 'checked_at'):
            if key in row:
                row[key] = display_time(row[key])
        for key in ('is_anomaly', 'label', 'detected'):
            if key in row and row[key] in (0, 1):
                row[key] = bool(row[key])
    return total, rows



def read_optional(path, table, limit=1000):
    """③·④ 가 나중에 만든 표(drift_items·alert_delivery·retrain_runs)는 아직 없을 수 있다. 없으면 (None, [])."""
    try:
        return read_table(path, table, limit)
    except sqlite3.OperationalError as error:
        if 'no such table' in str(error):
            return None, []
        raise


def read_alert_history(path, bucket_seconds=60, minutes=60):
    """마지막 판정·롤백 시각 기준 구간 전체 집계. 최근 1,000행 표와 별개다."""
    if bucket_seconds not in (30, 60) or not 1 <= minutes <= 1440:
        raise ValueError('집계 간격 또는 조회 범위가 올바르지 않습니다.')
    path = Path(path).resolve()
    connection = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    result = {'buckets': [], 'rollbacks': [], 'rollback_error': None}
    try:
        connection.execute('PRAGMA busy_timeout=5000')
        connection.execute('PRAGMA query_only=ON')
        connection.execute('BEGIN')
        summary = connection.execute("""SELECT MAX(CAST(strftime('%s', ts) AS INTEGER)) AS latest,
            SUM(CASE WHEN strftime('%s', ts) IS NULL THEN 1 ELSE 0 END) AS invalid
            FROM predictions""").fetchone()
        result['invalid_timestamps'] = summary['invalid'] or 0
        if summary['latest'] is None:
            return result
        latest = summary['latest']
        latest_event = latest
        try:
            rollback_latest = connection.execute("""SELECT MAX(CAST(strftime('%s', ts) AS INTEGER))
                FROM alerts WHERE kind = 'rollback'""").fetchone()[0]
            if rollback_latest is not None:
                latest_event = max(latest, rollback_latest)
        except sqlite3.OperationalError as error:
            result['rollback_error'] = type(error).__name__
        end = latest_event // bucket_seconds * bucket_seconds + bucket_seconds
        start = end - minutes * 60
        stamp = lambda value: datetime.fromtimestamp(value, timezone.utc).isoformat(timespec='seconds')
        result.update(start=stamp(start), end=stamp(end), latest=stamp(latest))
        rows = connection.execute("""WITH timed AS (
            SELECT CAST(strftime('%s', ts) AS INTEGER) AS epoch, is_anomaly, model_version
            FROM predictions)
            SELECT (epoch / ?) * ? AS bucket, COUNT(*) AS total,
                SUM(CASE WHEN is_anomaly IN (0, 1) THEN 1 ELSE 0 END) AS known,
                SUM(CASE WHEN is_anomaly = 1 THEN 1 ELSE 0 END) AS anomalies,
                GROUP_CONCAT(DISTINCT COALESCE(model_version, '미확인')) AS models
            FROM timed WHERE epoch >= ? AND epoch < ? GROUP BY bucket ORDER BY bucket""",
            (bucket_seconds, bucket_seconds, start, end)).fetchall()
        buckets = {row['bucket']: row for row in rows}
        for epoch in range(start, end, bucket_seconds):
            row = buckets.get(epoch)
            known = row['known'] if row else 0
            result['buckets'].append({'ts': stamp(epoch),
                'total': row['total'] if row else 0, 'known': known,
                'anomalies': row['anomalies'] if known else None,
                'rate': row['anomalies'] / known if known else None,
                'models': row['models'] if row else None})
        try:
            result['rollbacks'] = [dict(row) for row in connection.execute("""
                SELECT strftime('%Y-%m-%dT%H:%M:%SZ', ts) AS ts, message
                FROM alerts WHERE kind = 'rollback'
                AND CAST(strftime('%s', ts) AS INTEGER) >= ?
                AND CAST(strftime('%s', ts) AS INTEGER) < ? ORDER BY julianday(ts)""", (start, end))]
        except sqlite3.OperationalError as error:
            result['rollback_error'] = type(error).__name__
        return result
    finally:
        connection.close()


STREAM_METRICS = ('block_recall', 'block_precision', 'block_f1', 'detect_delay_logs_p50', 'detect_delay_sec_p50',
                  'false_alerts_per_1k_normal', 'alerts_per_day', 'cost')   # ① training.config.STREAM_METRICS


def read_models(uri, client=None, limit=100):
    if client is None:
        from mlflow.tracking import MlflowClient
        client = MlflowClient(tracking_uri=uri)
    versions = client.search_model_versions(f"name='{MODEL_NAME}'", max_results=limit)
    truncated = bool(getattr(versions, 'token', None))
    versions = list(versions)
    if not versions:
        return [], False
    # 검색 결과에서 생략될 수 있는 별칭은 등록 모델에서 별도로 조회한다.
    aliases = client.get_registered_model(MODEL_NAME).aliases or {}
    included = {str(version.version) for version in versions}
    for alias in ('champion', 'previous'):
        target = aliases.get(alias)
        if target is not None and str(target) not in included:
            versions.append(client.get_model_version(MODEL_NAME, str(target)))
            included.add(str(target))
    rows = []
    for version in versions:
        tags = version.tags or {}
        run = client.get_run(version.run_id) if version.run_id else None
        metrics = run.data.metrics if run else {}
        run_tags = getattr(run.data, 'tags', {}) if run else {}
        stamp = version.last_updated_timestamp or version.creation_timestamp
        rows.append({
            'model_name': MODEL_NAME, 'model_version': str(version.version),
            'run_id': version.run_id,
            'purpose': run_tags.get('purpose'),
            'alias': ', '.join(key for key, value in aliases.items() if str(value) == str(version.version)),
            'model_type': tags.get('model_type'), 'status': tags.get('status'),
            'bad_model': tags.get('bad_model'),
            'version_reason': tags.get('version_reason'), 'trigger': tags.get('trigger'),
            'data_version': tags.get('data_version'), 'base_champion': tags.get('base_champion'),
            'mcc': metrics.get('mcc'),
            # 로그 단위 모델(① stream_train): 태그 pipeline=stream, 지표는 블록 단위 재생 평가값
            'pipeline': tags.get('pipeline') or run_tags.get('pipeline'),
            'template_dict_version': tags.get('template_dict_version'), 'rules_hash': tags.get('rules_hash'),
            'train_range': tags.get('train_range'),
            **{key: metrics.get(key) for key in STREAM_METRICS},
            'threshold': tags.get('threshold'), 'gate_result': tags.get('gate_result'),
            'reason': tags.get('gate_reason'),
            'ts': display_time(datetime.fromtimestamp(stamp / 1000, timezone.utc).isoformat()) if stamp else None,
            **{key: metrics.get(key) for key in METRICS},
        })
    return rows, truncated


ARTIFACTS = ('confusion_matrix.png', 'feature_importance.png',
             'feature_importance.csv', 'recall_by_anomaly_type.csv',
             'thresholds.csv', 'types.csv', 'error_cases.csv')      # 뒤 3개: 로그 단위 모델 evaluation/


def read_evaluation_artifacts(uri, run_id, client=None, max_bytes=20 * 1024 * 1024):
    """① training/train.py가 저장하는 evaluation/의 알려진 파일만 읽는다."""
    if not run_id:
        return {}
    if client is None:
        from mlflow.tracking import MlflowClient
        client = MlflowClient(tracking_uri=uri)
    available = {item.path: item for item in client.list_artifacts(run_id, 'evaluation') if not item.is_dir}
    result = {}
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        for name in ARTIFACTS:
            key = 'evaluation/' + name
            if key not in available:
                continue
            if available[key].file_size is not None and available[key].file_size > max_bytes:
                raise ValueError('평가 파일이 20MB 상한을 넘었습니다.')
            path = Path(client.download_artifacts(run_id, key, directory)).resolve()
            if not path.is_relative_to(root) or path.stat().st_size > max_bytes:
                raise ValueError('평가 파일 경로나 크기가 올바르지 않습니다.')
            result[name] = path.read_bytes()
    return result


def dag_ids(value=None):
    dags = (os.getenv('AIRFLOW_DAG_IDS', ','.join(DEFAULT_DAG_IDS)) if value is None else value).split(',')
    dags = list(dict.fromkeys(dag.strip() for dag in dags if dag.strip()))
    if not dags or any(not re.fullmatch(r'[A-Za-z0-9_.-]+', dag) for dag in dags):
        raise ValueError('AIRFLOW_DAG_IDS 형식 오류')
    return dags


def _airflow_get(url, path, user, password, timeout):
    token = base64.b64encode(f'{user}:{password}'.encode()).decode()
    request = urllib.request.Request(f'{url.rstrip("/")}{path}',
                                     headers={'Authorization': f'Basic {token}', 'Accept': 'application/json'})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)


def _seconds(start, end):
    try:
        a, b = (datetime.fromisoformat(str(v).replace('Z', '+00:00')) for v in (start, end))
        return max(0.0, (b - a).total_seconds())
    except (TypeError, ValueError):
        return None


def read_dag_runs(url, user, password, timeout=5, limit=100):
    """DAG 마다 최근 실행 limit 회 (감시가 1분마다 돌면 20회는 20분치라 100회로 늘림). 걸린 시간(초) 포함."""
    rows = []
    for dag in dag_ids():
        payload = _airflow_get(url, f'/api/v1/dags/{dag}/dagRuns?limit={int(limit)}&order_by=-execution_date', user, password, timeout)
        for run in payload['dag_runs']:
            rows.append({'dag_id': dag, 'state': run.get('state'),
                         'run_id': run.get('dag_run_id'),
                         'ts': display_time(run.get('end_date') or run.get('start_date') or run.get('execution_date')),
                         'seconds': _seconds(run.get('start_date'), run.get('end_date'))})
    return rows


def read_dag_switches(url, user, password, timeout=5):
    """DAG 별 켜짐(True)/꺼짐(False). 못 읽은 DAG 은 None."""
    return {dag: info['on'] for dag, info in read_dag_info(url, user, password, timeout).items()}


def read_dag_info(url, user, password, timeout=5):
    """DAG 별 {'on': 켜짐 True/꺼짐 False/모름 None, 'schedule': 주기 문자열 또는 None}."""
    result = {}
    for dag in dag_ids():
        try:
            value = _airflow_get(url, f'/api/v1/dags/{dag}', user, password, timeout)
            paused = value.get('is_paused')
            schedule = value.get('schedule_interval')
            if isinstance(schedule, dict):      # {'__type': 'TimeDelta', 'days': 0, 'seconds': 60} 또는 CronExpression
                schedule = schedule.get('value') or (f"{int(schedule.get('days', 0)) * 86400 + int(schedule.get('seconds', 0))}초"
                                                     if schedule.get('__type') == 'TimeDelta' else None)
            result[dag] = {'on': None if paused is None else not paused, 'schedule': schedule}
        except (OSError, ValueError, KeyError, AttributeError, TypeError):
            result[dag] = {'on': None, 'schedule': None}
    return result


def read_airflow_health(url, user, password, timeout=5):
    """Airflow /api/v1/health 의 스케줄러 상태 ('healthy' 등). 못 읽으면 None."""
    try:
        value = _airflow_get(url, '/api/v1/health', user, password, timeout)
        return (value.get('scheduler') or {}).get('status')
    except (OSError, ValueError, AttributeError):
        return None


def read_replay_state(path=None):
    """③의 원자적으로 저장한 재생 상태만 읽는다. 없는/손상된 상태는 표시하지 않는다."""
    try:
        value = json.loads(Path(path or os.getenv('REPLAY_STATE', '/app/reports/replay/state.json')).read_text(encoding='utf-8'))
        if not isinstance(value, dict):
            return None
        required = ('label', 'status', 'slot_start', 'slot_end')
        if any(not isinstance(value.get(key), str) or not value[key] for key in required):
            return None
        if type(value.get('rows')) is not int or value['rows'] < 0:
            return None
        stamps = [datetime.fromisoformat(value[key].replace('Z', '+00:00')) for key in ('slot_start', 'slot_end')]
        if any(stamp.tzinfo is None for stamp in stamps):
            return None
        start, end = [stamp.astimezone(KST) for stamp in stamps]
        if end <= start:
            return None
        state = {'sending': '보내는 중', 'done': '완료', 'failed': '실패'}.get(value['status'], '상태 미확인')
        text = f"지금: {value['label']} {value['rows']:,}건 ({start:%m-%d %H:%M}~{end:%m-%d %H:%M} KST, {state})"
        return text
    except (OSError, ValueError, TypeError, AttributeError, OverflowError):
        return None


HEALTH_KEYS = ('status', 'model_version', 'rules_version', 'template_dict_version', 'threshold', 'mode', 'last_received')


def read_health(url, timeout=3):
    """② API /health 를 읽는다(기획안 v4: status·버전·임계값·mode·마지막 수신 시각). 없는 키는 None 으로 둔다."""
    with urllib.request.urlopen(url, timeout=timeout) as response:
        value = json.loads(response.read(64 * 1024).decode('utf-8'))
    if not isinstance(value, dict):
        raise ValueError('health 응답이 JSON 객체가 아닙니다.')
    return {key: value.get(key) for key in HEALTH_KEYS}
