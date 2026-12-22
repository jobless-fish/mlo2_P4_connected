import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace as NS

from dashboard.charts import prediction_batches, probability_histogram, drift_history, read_report
from dashboard.live import read_evaluation_artifacts
from dashboard.share_lan import configure


class ChartTests(unittest.TestCase):
    def test_unknown_prediction_is_excluded_from_count_and_denominator(self):
        rows = [{'batch': 1, 'is_anomaly': True, 'anomaly_prob': .9},
                {'batch': 1, 'is_anomaly': False, 'anomaly_prob': .1},
                {'batch': 1, 'is_anomaly': 7, 'anomaly_prob': None},
                {'batch': 2, 'is_anomaly': None, 'anomaly_prob': 9}]
        batches = prediction_batches(rows)
        self.assertEqual(batches.loc['1', '전체 행'], 3)
        self.assertEqual(batches.loc['1', '판정 확인 행'], 2)
        self.assertEqual(batches.loc['1', '이상 건수'], 1)
        self.assertTrue(batches.loc['2', '이상 건수'] is None or
                        __import__('pandas').isna(batches.loc['2', '이상 건수']))
        self.assertEqual(probability_histogram(rows).sum(), 2)

    def test_drift_missing_and_duplicate_batches_remain_separate(self):
        rows = [{'batch': '5', 'drift_share': None, 'recall': None},
                {'batch': '5', 'drift_share': .4, 'recall': .8}]
        history = drift_history(rows, .25)
        self.assertEqual(len(history), 2)
        self.assertEqual(history.iloc[0]['드리프트 열 비율'], .4)
        self.assertTrue(__import__('pandas').isna(history.iloc[1]['드리프트 열 비율']))

    def test_shared_report_mapping_and_traversal(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'drift_5.html').write_text('<html>EXAMPLE_report</html>', encoding='utf-8')
            for path in ('reports/drift_5.html', '/opt/project/reports/drift_5.html', str(root/'drift_5.html')):
                self.assertIn('EXAMPLE_report', read_report(path, root))
            for path in ('../drift_5.html', '/etc/passwd', 'reports/other.html', 'reports/../drift_5.html'):
                with self.assertRaises(ValueError):
                    read_report(path, root)
            with self.assertRaises(FileNotFoundError):
                read_report('reports/drift_6.html', root)

    def test_evaluation_artifacts_allowlist_size_and_original_bytes(self):
        def download(run, name, directory):
            path = Path(directory) / Path(name).name
            path.write_bytes(b'EXAMPLE_artifact')
            return str(path)
        client = NS(list_artifacts=lambda *a: [
            NS(path='evaluation/feature_importance.csv', is_dir=False, file_size=16),
            NS(path='evaluation/private.txt', is_dir=False, file_size=16)], download_artifacts=download)
        files = read_evaluation_artifacts('unused', 'run', client)
        self.assertEqual(files, {'feature_importance.csv': b'EXAMPLE_artifact'})
        with self.assertRaises(ValueError):
            read_evaluation_artifacts('unused', 'run', client, max_bytes=2)

    def test_lan_config_preserves_secrets_and_uses_private_address(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root/'compose.yml').touch()
            (root/'.env').write_text('AIRFLOW_DB_PASSWORD=EXAMPLE_secret\nDASHBOARD_PASSWORD=\n',encoding='utf-8')
            url = configure(root, '192.168.0.9', 18501)
            self.assertEqual(url, 'http://192.168.0.9:18501')
            first = (root/'.env').read_text()
            configure(root, '192.168.0.9', 18501)
            self.assertEqual(first, (root/'.env').read_text())
            self.assertIn('AIRFLOW_DB_PASSWORD=EXAMPLE_secret', first)
            for address in ('127.0.0.1', '169.254.1.1', '8.8.8.8'):
                with self.assertRaises(ValueError):
                    configure(root, address, 18501)


if __name__ == '__main__':
    unittest.main()
