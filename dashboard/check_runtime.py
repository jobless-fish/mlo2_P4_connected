"""격리된 빈 검증 서버 전용 합성 모델·운영 기록 검증. --synthetic 필수.

공용 서버에 사용하지 않는다. HDFS 모델 성능·팀 통합 시연을 검증하는 시험이 아니다.
"""
import argparse
import json
import os
import sqlite3
import urllib.request
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--synthetic', action='store_true', required=True)
    parser.parse_args()
    import mlflow
    import mlflow.sklearn
    import pandas as pd
    from sklearn.ensemble import RandomForestClassifier
    from dashboard.live import read_models, read_table

    mlflow.set_tracking_uri(os.environ['MLFLOW_TRACKING_URI'])
    client = mlflow.MlflowClient()
    if list(client.search_model_versions("name='hdfs-anomaly'")):
        raise RuntimeError('이미 모델이 있는 서버에서는 검증 데이터를 추가하지 않습니다.')
    mlflow.set_experiment('EXAMPLE_part5_integration')
    features = [f'E{i}' for i in range(1, 30)]
    frame = pd.DataFrame([[0] * 29, [1] * 29, [2] * 29, [3] * 29], columns=features)
    model = RandomForestClassifier(n_estimators=2, random_state=42).fit(frame, [0, 0, 1, 1])
    versions = []
    for index in range(2):
        with mlflow.start_run():
            mlflow.log_metric('alerts_per_1k', 500.0)
            logged = mlflow.sklearn.log_model(model, name=f'EXAMPLE_model_{index}',
                                             registered_model_name='hdfs-anomaly',
                                             skops_trusted_types=['sklearn.tree._tree.Tree'])
            version = str(logged.registered_model_version)
            client.set_model_version_tag('hdfs-anomaly', version, 'threshold', '0.5')
            versions.append(version)
    client.set_registered_model_alias('hdfs-anomaly', 'previous', versions[0])
    client.set_registered_model_alias('hdfs-anomaly', 'champion', versions[1])
    request = urllib.request.Request('http://api:8000/reload', data=b'{}', headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(request, timeout=30) as response:
        reload_result = json.load(response)
    assert reload_result['model_version'] == versions[1], reload_result
    body = {'block_id': 'EXAMPLE_part5_runtime', 'counts': {key: 3 for key in features}, 'batch': 1}
    request = urllib.request.Request('http://api:8000/predict', data=json.dumps(body).encode(),
                                     headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(request, timeout=10) as response:
        prediction = json.load(response)
    path = Path(os.environ['OPS_DB'])
    connection = sqlite3.connect(path, timeout=5)
    try:
        with connection:
            connection.execute("INSERT INTO labels VALUES ('EXAMPLE_part5_runtime',1,1,'2026-12-10 03:00:00')")
            connection.execute("INSERT INTO alerts VALUES ('2026-12-10T03:00:00Z','pipeline','EXAMPLE_connection_check',NULL)")
            connection.execute("INSERT INTO drift VALUES ('2026-12-10T03:00:00+00:00','drift',NULL,NULL,NULL,NULL,NULL,NULL)")
    finally:
        connection.close()
    tables = {table: read_table(path, table)[0] for table in ('predictions', 'labels', 'alerts', 'drift')}
    assert all(value >= 1 for value in tables.values()), tables
    rows, _ = read_models(os.environ['MLFLOW_TRACKING_URI'])
    assert {row['alias'] for row in rows} == {'previous', 'champion'}, rows
    print(json.dumps({'synthetic': True, 'tables': tables, 'aliases': [row['alias'] for row in rows],
                      'prediction_version': prediction['model_version']}, ensure_ascii=False))


if __name__ == '__main__':
    main()
