"""운영 서비스 읽기 전용 조회. 연결 오류를 빈 정상 상태로 바꾸지 않는다."""
import base64
import json
import sqlite3
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

TABLES = {'predictions', 'labels', 'alerts', 'drift'}
MODEL_NAME = 'hdfs-anomaly'
METRICS = ('precision', 'recall', 'f1', 'pr_auc', 'alerts_per_1k')


def display_time(value):
    if value is None or str(value).strip() == '':
        return None
    try:
        stamp = datetime.fromisoformat(str(value).strip().replace('Z', '+00:00'))
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return stamp.astimezone(timezone.utc).isoformat(timespec='seconds')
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
        for key in ('ts', 'arrived_ts'):
            if key in row:
                row[key] = display_time(row[key])
        for key in ('is_anomaly', 'label', 'detected'):
            if key in row and row[key] in (0, 1):
                row[key] = bool(row[key])
    return total, rows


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
        metrics = client.get_run(version.run_id).data.metrics if version.run_id else {}
        stamp = version.last_updated_timestamp or version.creation_timestamp
        rows.append({
            'model_name': MODEL_NAME, 'model_version': str(version.version),
            'alias': ', '.join(key for key, value in aliases.items() if str(value) == str(version.version)),
            'model_type': tags.get('model_type'), 'status': tags.get('status'),
            'threshold': tags.get('threshold'), 'gate_result': tags.get('gate_result'),
            'reason': tags.get('gate_reason'),
            'ts': datetime.fromtimestamp(stamp / 1000, timezone.utc).isoformat() if stamp else None,
            **{key: metrics.get(key) for key in METRICS},
        })
    return rows, truncated


def read_dag_runs(url, user, password, timeout=5):
    token = base64.b64encode(f'{user}:{password}'.encode()).decode()
    rows = []
    for dag in ('monitor_dag', 'train_dag', 'drift_dag'):
        request = urllib.request.Request(
            f'{url.rstrip("/")}/api/v1/dags/{dag}/dagRuns?limit=20&order_by=-execution_date',
            headers={'Authorization': f'Basic {token}', 'Accept': 'application/json'})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            payload = json.load(response)
        for run in payload['dag_runs']:
            rows.append({'dag_id': dag, 'state': run.get('state'),
                         'run_id': run.get('dag_run_id'),
                         'ts': display_time(run.get('end_date') or run.get('start_date') or run.get('execution_date'))})
    return rows
