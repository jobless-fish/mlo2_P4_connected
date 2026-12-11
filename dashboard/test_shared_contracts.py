"""①·②·③·⑤의 특징·DB 계약을 임시 자료로 연결한다. 운영 DB를 열지 않는다."""
from datetime import datetime, timezone, timedelta
import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from api import db as api_db
from api.features import FEATURES as API_FEATURES
from training.features import FEATURES as TRAIN_FEATURES
from dashboard.live import read_table, read_alert_history
from dashboard.ops_schema import initialize


class SharedContractTests(unittest.TestCase):
    def test_part1_and_part2_use_identical_feature_order(self):
        self.assertEqual(API_FEATURES, TRAIN_FEATURES)
        self.assertEqual(API_FEATURES, [f'E{i}' for i in range(1, 30)])

    def test_api_writes_automation_aggregates_dashboard_reads(self):
        path = Path(__file__).resolve().parents[1] / 'dags/common/opsdb.py'
        name = '_dashboard_test_automation_opsdb'
        spec = importlib.util.spec_from_file_location(name, path)
        automation = importlib.util.module_from_spec(spec)
        sys.modules[name] = automation
        try:
            spec.loader.exec_module(automation)
            with tempfile.TemporaryDirectory() as directory:
                database = Path(directory) / 'ops.db'
                initialize(database)
                api_db.init_db(str(database))
                with patch('api.db.now_utc', return_value='2026-12-11 03:00:00'):
                    api_db.save_predictions([('EXAMPLE_shared_1', 5, .9, True, '4'),
                                             ('EXAMPLE_shared_2', 5, .1, False, '4')], str(database))
                    api_db.save_label('EXAMPLE_shared_1', 5, 1, str(database))
                start = datetime(2026, 12, 11, 3, tzinfo=timezone.utc)
                with automation.opened(database) as connection:
                    automation.ensure_alerts(connection)
                    connection.execute('INSERT INTO alerts VALUES (?,?,?,?)',
                        (automation.iso(start), 'anomaly', 'EXAMPLE_shared_alert', None))
                    connection.commit()
                    buckets = automation.buckets(connection, [(start, start + timedelta(minutes=1))])
                    self.assertEqual((buckets[0].total, buckets[0].anomalies), (2, 1))
                    self.assertEqual(buckets[0].by_version['4'], [2, 1])
                    self.assertEqual(connection.execute('PRAGMA journal_mode').fetchone()[0], 'wal')
                total, predictions = read_table(database, 'predictions')
                self.assertEqual(total, 2)
                self.assertEqual({row['is_anomaly'] for row in predictions}, {True, False})
                self.assertEqual(predictions[0]['ts'], '2026-12-11T03:00:00+00:00')
                self.assertEqual(read_table(database, 'labels')[1][0]['label'], True)
                self.assertEqual(read_table(database, 'alerts')[1][0]['kind'], 'anomaly')
                self.assertEqual(read_alert_history(database)['buckets'][-1]['rate'], .5)
        finally:
            sys.modules.pop(name, None)


if __name__ == '__main__':
    unittest.main()
