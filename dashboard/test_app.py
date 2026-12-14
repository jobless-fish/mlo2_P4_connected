"""Streamlit AppTest. 실행 중인 검증 MLflow·운영 DB를 대상으로 화면을 확인한다."""
import unittest
import json
import os
import tempfile
from io import BytesIO
from unittest.mock import patch
from pathlib import Path

from streamlit.testing.v1 import AppTest


class AppTests(unittest.TestCase):
    def test_server_replay_and_five_dags(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'state.json'
            path.write_text(json.dumps(dict(label='5일차', rows=648, status='sending',
                slot_start='2026-12-10T12:00:00Z', slot_end='2026-12-10T13:00:00Z',
                next_drift_at='2026-12-10T14:00:00Z')), encoding='utf-8')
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
                patch('dashboard.views.read_alert_history', return_value={
                    'buckets': [], 'rollbacks': [], 'rollback_error': None,
                    'invalid_timestamps': 0}), \
                patch('urllib.request.urlopen', side_effect=lambda *a, **k: BytesIO(payload)):
                app = AppTest.from_file(str(Path(__file__).with_name('app.py')), default_timeout=30).run()
                app.sidebar.radio[0].set_value('automation').run()
                self.assertFalse(app.exception)
                self.assertFalse(app.error)
                self.assertTrue(any('5일차 648건' in item.value for item in app.info))
                self.assertEqual(set(app.dataframe[-1].value['dag_id']),
                    {'monitor_dag', 'train_dag', 'drift_dag', 'export_dag', 'cleanup_dag'})
                self.assertTrue(any('12-10 21:00~12-10 22:00 KST' in item.value for item in app.info))
                self.assertEqual(app.dataframe[-1].value.iloc[0]['ts'], '2026-12-10T21:00:00+09:00')
                self.assertTrue(any('조회 시각(KST)' in item.value for item in app.caption))
                self.assertFalse(absent_db.exists())

    def test_live_menus_and_file_mode(self):
        app = AppTest.from_file(str(Path(__file__).with_name('app.py')), default_timeout=30)
        app.run()
        self.assertFalse(app.exception)
        self.assertFalse(app.error)
        self.assertTrue(app.dataframe)
        for part in ('api', 'automation', 'drift'):
            app.sidebar.radio[0].set_value(part).run()
            self.assertFalse(app.exception)
            self.assertFalse(app.error)
            self.assertTrue(app.dataframe)
        app.sidebar.radio[1].set_value('등록 파일 조회·추가').run()
        self.assertFalse(app.exception)
        self.assertTrue(app.file_uploader)


if __name__ == '__main__':
    unittest.main()
