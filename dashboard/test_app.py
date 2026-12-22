"""외부 서비스 없이 임시 DB·모의 응답으로 대시보드 화면을 확인한다."""
import unittest
import json
import os
import tempfile
import sqlite3
from contextlib import closing
from io import BytesIO
from unittest.mock import patch
from pathlib import Path

from streamlit.testing.v1 import AppTest


class AppTests(unittest.TestCase):
    def test_replay_caption_and_five_dags(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'state.json'
            path.write_text(json.dumps(dict(label='배치 2', rows=648, status='sending',
                slot_start='2026-12-10T12:00:00Z', slot_end='2026-12-10T13:00:00Z')), encoding='utf-8')
            payload = json.dumps({'dag_runs': [{'dag_run_id': 'EXAMPLE_run', 'state': 'success',
                'execution_date': '2026-12-10T12:00:00Z'}]}).encode()
            absent_db = Path(directory) / 'absent.db'
            with patch.dict(os.environ, {'DASHBOARD_PASSWORD': '', 'REPLAY_STATE': str(path),
                'OPS_DB': str(absent_db), 'DB_PATH': str(absent_db),
                'DASHBOARD_DATA_DIR': str(Path(directory) / 'storage'),
                'AIRFLOW_API_URL': 'http://airflow:8080', 'AIRFLOW_DAG_IDS':
                    'monitor_dag,train_dag,drift_dag,export_dag,cleanup_dag'}), \
                patch('dashboard.live.read_models', return_value=([], False)), \
                patch('dashboard.live.read_table', return_value=(0, [])), \
                patch('urllib.request.urlopen', side_effect=lambda *a, **k: BytesIO(payload)):
                app = AppTest.from_file(str(Path(__file__).with_name('app.py')), default_timeout=30).run()
                self.assertFalse(app.exception)
                self.assertTrue(any('배치 2 648건' in item.value for item in app.caption))
                self.assertTrue(any('12-10 21:00~12-10 22:00 KST' in item.value for item in app.caption))
                app.session_state['tab'] = '자동화'
                app.run()
                self.assertFalse(app.exception)
                self.assertFalse(app.error)
                cards = {item.label: item for item in app.metric}   # 12/22: '최근 DAG 실행' 표 대신 DAG 카드(켜짐/꺼짐·성공률)
                self.assertTrue({'monitor_dag', 'train_dag', 'drift_dag', 'export_dag', 'cleanup_dag'} <= set(cards))
                self.assertIn('성공 1/1', cards['monitor_dag'].proto.delta)
                self.assertFalse(absent_db.exists())

    def test_tabs(self):
        from dashboard.ops_schema import initialize
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / 'ops.db'
            initialize(database)
            with closing(sqlite3.connect(database)) as db, db:
                db.execute("INSERT INTO predictions VALUES ('2026-12-10 03:00:00','EXAMPLE_test',1,.9,1,'1')")
                db.execute("INSERT INTO labels VALUES ('EXAMPLE_test',1,1,'2026-12-10 03:00:00')")
                db.execute("INSERT INTO alerts VALUES ('2026-12-10T03:00:00Z','pipeline','EXAMPLE_test',NULL)")
                db.execute("INSERT INTO drift VALUES ('2026-12-10T03:00:00Z','1',.1,0,NULL,NULL,NULL,NULL)")
            model = dict(model_name='hdfs-anomaly', model_version='1', alias='champion',
                         run_id=None, precision=.9, recall=.9, f1=.9, pr_auc=.9, alerts_per_1k=10)
            with patch.dict(os.environ, {
                'DASHBOARD_PASSWORD': '', 'OPS_DB': str(database), 'DB_PATH': str(database),
                'DASHBOARD_DATA_DIR': str(Path(directory) / 'storage'),
                'REPLAY_STATE': str(Path(directory) / 'missing-state.json'),
                'MLFLOW_TRACKING_URI': 'http://mlflow.invalid:5000',
                'AIRFLOW_API_URL': 'http://airflow.invalid:8080',
                'DRIFT_SHARE_THRESHOLD': '0.25', 'ALERT_RATE': '0.04', 'ROLLBACK_RATE': '0.15'}), \
                patch('dashboard.live.read_models', return_value=([model], False)) as models, \
                patch('dashboard.live.read_dag_runs', return_value=[{
                    'dag_id': 'monitor_dag', 'state': 'success', 'run_id': 'EXAMPLE_test',
                    'ts': '2026-12-10T12:00:00+09:00'}]) as dags, \
                patch('dashboard.live.read_dag_info', return_value={'monitor_dag': {'on': True, 'schedule': '*/1 * * * *'}}), \
                patch('dashboard.live.read_airflow_health', return_value='healthy'), \
                patch('dashboard.live.read_health', return_value={'model_version': '1'}), \
                patch('urllib.request.urlopen', side_effect=AssertionError('화면 시험에서 외부 통신은 허용하지 않습니다.')) as network:
                app = AppTest.from_file(str(Path(__file__).with_name('app.py')), default_timeout=30).run()
                self.assertFalse(app.exception)
                self.assertFalse(app.error)
                for tab in ('누적', '모델', '자동화', '드리프트'):
                    app.session_state['tab'] = tab
                    app.run()
                    self.assertFalse(app.exception, tab)
                    self.assertFalse(app.error, tab)
                    self.assertTrue(app.dataframe or tab in ('모델', '자동화'), tab)   # 모델: 버전 표 뺌, 자동화: 최근 실행 표 뺌 (12/22)
                self.assertEqual([tab.label for tab in app.tabs], ['시연', '누적', '모델', '자동화', '드리프트', 'API·송신'])   # 12/22: 실시간→시연, 등록 파일 뺌, ② API·송신 탭 추가
                models.assert_called_with('http://mlflow.invalid:5000')
                dags.assert_called_once()
                network.assert_not_called()


if __name__ == '__main__':
    unittest.main()
