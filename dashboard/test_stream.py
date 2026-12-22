"""로그 단위(STREAM) 화면 시험. 예제 생성기로 만든 임시 DB만 쓰고 외부 통신은 하지 않는다."""
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

from dashboard import stream_monitor
from dashboard.examples.make_stream_demo import build
from dashboard.ops_schema import initialize


class StreamTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.TemporaryDirectory()
        cls.path = Path(cls.directory.name) / 'stream.db'
        build(cls.path, blocks=600, hours=4, speed=10)

    @classmethod
    def tearDownClass(cls):
        cls.directory.cleanup()

    def test_mode_detection(self):
        self.assertTrue(stream_monitor.is_stream(self.path))
        plain = Path(self.directory.name) / 'plain.db'
        initialize(plain)
        self.assertFalse(stream_monitor.is_stream(plain))
        self.assertFalse(stream_monitor.is_stream(Path(self.directory.name) / 'absent.db'))

    def test_first_alert_counted_once_per_block(self):
        data = stream_monitor.cumulative(self.path)
        with closing(sqlite3.connect(self.path)) as db:
            alerted = db.execute('SELECT COUNT(DISTINCT block_id) FROM predictions WHERE is_anomaly = 1').fetchone()[0]
        self.assertEqual(sum(row['n'] for row in data['reasons']), alerted)
        self.assertEqual(len(data['delay']), alerted)

    def test_open_blocks_counts_are_not_limited_by_list(self):
        data = stream_monitor.open_blocks(self.path, limit=5)
        self.assertEqual(len(data['blocks']), 5)
        self.assertEqual(sum(data['stage_counts'].values()), data['total_open'])

    def test_missing_reason_columns_do_not_fill_zero(self):
        with closing(sqlite3.connect(self.path)) as source:
            copy = Path(self.directory.name) / 'noreason.db'
            with closing(sqlite3.connect(copy)) as target:
                source.backup(target)
        with closing(sqlite3.connect(copy)) as db, db:
            db.execute('ALTER TABLE predictions DROP COLUMN reason')
        data = stream_monitor.cumulative(copy)
        self.assertFalse(data['has_reason'])
        self.assertIsNone(data['confusion'])
        self.assertFalse(stream_monitor.realtime(copy)['has_reason'])

    def test_app_uses_stream_tabs(self):
        env = {'DASHBOARD_PASSWORD': '', 'OPS_DB': str(self.path), 'DB_PATH': str(self.path),
               'DASHBOARD_DATA_DIR': str(Path(self.directory.name) / 'storage'),
               'REPLAY_STATE': str(Path(self.directory.name) / 'none.json'),
               'MLFLOW_TRACKING_URI': 'http://mlflow.invalid:5000', 'AIRFLOW_API_URL': '', 'API_HEALTH_URL': ''}
        with patch.dict(os.environ, env), patch('dashboard.live.read_models', return_value=([], False)), \
                patch('urllib.request.urlopen', side_effect=AssertionError('외부 통신 금지')):
            app = AppTest.from_file(str(Path(__file__).with_name('app.py')), default_timeout=30).run()
            self.assertFalse(app.exception)
            self.assertEqual([tab.label for tab in app.tabs][:3], ['실시간', '블록', '누적'])
            for tab in ('블록', '누적', '모델', '자동화', '드리프트'):
                app.session_state['tab'] = tab
                app.run()
                self.assertFalse(app.exception, tab)


if __name__ == '__main__':
    unittest.main()


class StreamContractTests(unittest.TestCase):
    def test_stage_limits_match_part1_rules(self):
        """① training.block_rules 가 있으면 단계 기준(초)이 대시보드와 같은지 확인한다."""
        try:
            from training import block_rules
        except ImportError:
            self.skipTest('① training.block_rules 가 없는 환경')
        rules = block_rules.DEFAULT_RULES
        self.assertEqual(stream_monitor.STAGE_LIMIT, {
            '쓰기 중': rules.limit_sec(block_rules.STAGE_WRITING),
            '쓰기 완료': rules.limit_sec(block_rules.STAGE_STORED),
            '삭제 완료': rules.limit_sec(block_rules.STAGE_DELETED)})
        self.assertEqual(set(stream_monitor.CLOSE_REASONS), {block_rules.REASON_SILENCE, block_rules.REASON_AFTER_DELETE,
                                                             block_rules.REASON_IDLE, block_rules.REASON_END_OF_STREAM})

    def test_part1_result_files_register(self):
        from dashboard.storage import normalize, validate_mapping
        comparison = [{'config': 'logreg', 'threshold': '0.4', 'block_f1': '0.964',
                       'false_alerts_per_1k_normal': '4.1', 'detect_delay_logs_p50': '13', 'cost': '93',
                       'within_budget': 'True'}]
        mapping = {key: key for key in comparison[0]}
        bools = {'within_budget': {'true': 'True', 'false': 'False'}}
        validate_mapping('stream_comparison', list(comparison[0]), mapping, bools)
        row = normalize(comparison, mapping, bools)[0]
        self.assertEqual((row['false_alerts_per_1k_normal'], row['cost'], row['within_budget']), (4.1, 93.0, True))
        with self.assertRaises(ValueError):
            normalize([{**comparison[0], 'block_f1': '1.5'}], mapping, bools)
        with self.assertRaises(ValueError):
            normalize([{**comparison[0], 'cost': '-1'}], mapping, bools)

    def test_model_tab_shows_stream_metrics(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / 'stream.db'
        build(path, blocks=200, hours=3, speed=10)
        rows = [{'model_name': 'hdfs-anomaly', 'model_version': '4', 'alias': 'champion', 'run_id': None,
                 'pipeline': 'stream', 'block_f1': .964, 'block_recall': 1.0, 'block_precision': .93,
                 'false_alerts_per_1k_normal': 4.1, 'detect_delay_logs_p50': 13, 'detect_delay_sec_p50': 528},
                {'model_name': 'hdfs-anomaly', 'model_version': '2', 'alias': 'previous', 'run_id': None,
                 'f1': .88, 'recall': .85, 'precision': .91, 'pr_auc': .9, 'alerts_per_1k': 30}]
        env = {'DASHBOARD_PASSWORD': '', 'OPS_DB': str(path), 'DB_PATH': str(path),
               'DASHBOARD_DATA_DIR': str(Path(directory.name) / 'storage'), 'REPLAY_STATE': str(Path(directory.name) / 'x.json'),
               'MLFLOW_TRACKING_URI': 'http://mlflow.invalid:5000', 'AIRFLOW_API_URL': '', 'API_HEALTH_URL': ''}
        with patch.dict(os.environ, env), patch('dashboard.live.read_models', return_value=(rows, False)), \
                patch('urllib.request.urlopen', side_effect=AssertionError('외부 통신 금지')):
            app = AppTest.from_file(str(Path(__file__).with_name('app.py')), default_timeout=30).run()
            app.session_state['tab'] = '모델'
            app.run()
            self.assertFalse(app.exception)
            labels = {metric.label: metric.value for metric in app.metric}
            # 로그 단위 champion 은 블록 재생 지표를 같은 칸(정밀도·재현율·F1)에 보인다 (12/22 버전 선택 화면)
            self.assertEqual((labels.get('정밀도'), labels.get('재현율'), labels.get('F1'), labels.get('PR-AUC')),
                             ('0.930', '1.000', '0.964', '—'))
            self.assertEqual(app.selectbox(key='model_version_pick').value, '4')
