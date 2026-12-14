import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import patch
from io import BytesIO

from dashboard.live import display_time, read_table, read_models, read_dag_runs
from dashboard.ops_schema import initialize
from dashboard.storage import Registry


class LiveTests(unittest.TestCase):
    def test_times_display_kst_and_preserve_unknown(self):
        expected = '2026-12-10T12:00:00+09:00'
        for value in ('2026-12-10 03:00:00', '2026-12-10T03:00:00Z',
                      '2026-12-10T03:00:00+00:00', '2026-12-10T12:00:00+09:00'):
            self.assertEqual(display_time(value), expected)
        self.assertEqual(display_time('2026-12-10 18:30:00'), '2026-12-11T03:30:00+09:00')
        self.assertIsNone(display_time(''))
        self.assertIsNone(display_time(None))
        self.assertIn('미확인', display_time('unknown'))

    def test_shared_db_schema_idempotency_and_readonly(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'ops.db'
            initialize(path)
            with closing(sqlite3.connect(path)) as connection, connection:
                connection.execute("INSERT INTO predictions VALUES ('2026-12-10 03:00:00','EXAMPLE_1',1,.9,1,'2')")
                connection.execute("INSERT INTO labels VALUES ('EXAMPLE_1',1,1,'2026-12-10 03:00:00')")
                connection.execute("INSERT INTO alerts VALUES ('2026-12-10T03:00:00Z','pipeline','EXAMPLE_failure',NULL)")
                connection.execute("INSERT INTO drift VALUES ('2026-12-10T03:00:00+00:00','drift',NULL,NULL,NULL,NULL,NULL,NULL)")
            initialize(path)
            for table in ('predictions', 'labels', 'alerts', 'drift'):
                total, rows = read_table(path, table)
                self.assertEqual(total, 1)
                self.assertEqual(len(rows), 1)
            self.assertEqual(read_table(path, 'predictions')[1][0]['ts'], '2026-12-10T12:00:00+09:00')
            self.assertEqual(read_table(path, 'labels')[1][0]['arrived_ts'], '2026-12-10T12:00:00+09:00')
            with closing(sqlite3.connect(path)) as unchanged:
                self.assertEqual(unchanged.execute('SELECT ts FROM predictions').fetchone()[0], '2026-12-10 03:00:00')
            self.assertIsNone(read_table(path, 'drift')[1][0]['detected'])
            self.assertIsNone(read_table(path, 'drift')[1][0]['drift_share'])
            with closing(sqlite3.connect(path)) as connection, connection:
                self.assertEqual(connection.execute('PRAGMA journal_mode').fetchone()[0], 'wal')
                connection.execute("UPDATE predictions SET is_anomaly=7")
            self.assertEqual(read_table(path, 'predictions')[1][0]['is_anomaly'], 7)
            absent = Path(directory) / 'missing.db'
            with self.assertRaises(sqlite3.OperationalError):
                read_table(absent, 'alerts')
            self.assertFalse(absent.exists())
            with self.assertRaises(ValueError):
                read_table(path, 'alerts; DROP TABLE predictions')

    def test_mlflow_metrics_aliases_and_error_not_zero(self):
        version = NS(version='2', tags={'model_type': 'random_forest', 'bad_model': 'true',
                     'version_reason': 'EXAMPLE 비교 실험'}, run_id='run',
                     aliases=['champion'], creation_timestamp=1000, last_updated_timestamp=2000)
        client = NS(search_model_versions=lambda *a, **k: [version],
                    get_registered_model=lambda _: NS(aliases={'champion': '2'}),
                    get_run=lambda _: NS(data=NS(metrics={'alerts_per_1k': 368.4, 'mcc': -.2})))
        rows, truncated = read_models('unused', client)
        self.assertFalse(truncated)
        self.assertEqual(rows[0]['ts'], '1970-01-01T09:00:02+09:00')
        self.assertEqual(rows[0]['alias'], 'champion')
        self.assertEqual(rows[0]['alerts_per_1k'], 368.4)
        self.assertEqual(rows[0]['bad_model'], 'true')
        self.assertEqual(rows[0]['version_reason'], 'EXAMPLE 비교 실험')
        self.assertEqual(rows[0]['mcc'], -.2)
        self.assertIsNone(rows[0]['data_version'])
        self.assertIsNone(rows[0]['f1'])
        with patch.object(client, 'search_model_versions', side_effect=ConnectionError):
            with self.assertRaises(ConnectionError):
                read_models('unused', client)

    def test_airflow_real_response_shape_and_failure(self):
        payload = {'dag_runs': [{'dag_run_id': 'EXAMPLE_run', 'state': 'failed',
                                'execution_date': '2026-12-10T03:00:00Z'}]}
        with patch('urllib.request.urlopen', side_effect=lambda *a, **k: BytesIO(json.dumps(payload).encode())):
            rows = read_dag_runs('http://airflow:8080', 'user', 'test')
        self.assertEqual(len(rows), 5)
        self.assertEqual(rows[0]['state'], 'failed')
        self.assertEqual(rows[0]['ts'], '2026-12-10T12:00:00+09:00')
        with patch('urllib.request.urlopen', side_effect=ConnectionError):
            with self.assertRaises(ConnectionError):
                read_dag_runs('http://airflow:8080', '', '')

    def test_alias_outside_first_model_page_is_included(self):
        class Page(list):
            token = 'next-page'
        def version(number):
            return NS(version=number, tags={}, run_id=None,
                      creation_timestamp=None, last_updated_timestamp=None)
        client = NS(search_model_versions=lambda *a, **k: Page([version('100')]),
                    get_registered_model=lambda _: NS(aliases={'champion': '2', 'previous': '1'}),
                    get_model_version=lambda name, number: version(number))
        rows, truncated = read_models('unused', client)
        self.assertTrue(truncated)
        self.assertEqual({row['alias'] for row in rows}, {'', 'champion', 'previous'})

    def test_exported_experiment_budget_unit_and_missing(self):
        with tempfile.TemporaryDirectory() as directory:
            registry = Registry(directory)
            raw = b'model_name,model_version,precision,recall,f1,pr_auc,alerts_per_1k\nrf,2,1,.9,.95,1,368.4\nlr,1,,,,,\n'
            fields = raw.decode().splitlines()[0].split(',')
            args = dict(part='model', kind='experiments', name='EXAMPLE', filename='experiments.csv',
                        mapping={key: key for key in fields}, bool_values={})
            identifier = registry.save(raw=raw, **args)
            self.assertEqual(registry.load(identifier)[1][0]['alerts_per_1k'], 368.4)
            self.assertIsNone(registry.load(identifier)[1][1]['alerts_per_1k'])
            for invalid in (b'-1', b'1001', b'nan'):
                with self.assertRaises(ValueError):
                    registry.save(raw=raw.replace(b'368.4', invalid), **args)


if __name__ == '__main__':
    unittest.main()
