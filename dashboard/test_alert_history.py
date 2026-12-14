import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from contextlib import closing

from dashboard.live import read_alert_history


class AlertHistoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'ops.db'
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript('CREATE TABLE predictions(ts TEXT, is_anomaly INTEGER, model_version TEXT);'
                             'CREATE TABLE alerts(ts TEXT, kind TEXT, message TEXT);')
            db.executemany('INSERT INTO predictions VALUES (?,?,?)',
                [('2026-12-11 00:00:01', i % 2, '1') for i in range(1200)])
            db.executemany('INSERT INTO predictions VALUES (?,?,?)', [
                ('2026-12-11T00:00:10Z', 7, '1'),
                ('2026-12-11T09:02:10+09:00', 1, '2'),
                ('2026-12-11T00:03:00+00:00', None, '3'), ('not-a-time', 1, '3')])
            db.executemany('INSERT INTO alerts VALUES (?,?,?)', [
                ('2026-12-11T09:02:30+09:00', 'rollback', 'EXAMPLE actual rollback'),
                ('2026-12-11T00:02:30Z', 'model', 'EXAMPLE not rollback'),
                ('2026-12-10T00:02:30Z', 'rollback', 'EXAMPLE outside range')])

    def tearDown(self):
        self.temp.cleanup()

    def test_complete_window_utc_gaps_unknowns_and_real_rollback(self):
        result = read_alert_history(self.path, minutes=4)
        rows = result['buckets']
        self.assertEqual(len(rows), 4)
        self.assertEqual(rows[0]['total'], 1201)
        self.assertEqual(rows[0]['known'], 1200)
        self.assertEqual(rows[0]['rate'], .5)
        self.assertIsNone(rows[1]['rate'])
        self.assertEqual(rows[2]['rate'], 1)
        self.assertEqual(rows[2]['models'], '2')
        self.assertIsNone(rows[3]['rate'])
        self.assertIsNone(rows[3]['anomalies'])
        self.assertEqual(result['invalid_timestamps'], 1)
        self.assertEqual(result['rollbacks'], [
            {'ts': '2026-12-11T00:02:30Z', 'message': 'EXAMPLE actual rollback'}])
        with closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute('SELECT count(*) FROM predictions').fetchone()[0], 1204)

    def test_refresh_and_missing_alerts(self):
        self.assertEqual(read_alert_history(self.path, 30)['latest'], '2026-12-11T00:03:00+00:00')
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO alerts VALUES ('2026-12-11T00:04:10Z','rollback','EXAMPLE after last prediction')")
        self.assertEqual(len(read_alert_history(self.path, 30)['rollbacks']), 2)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO predictions VALUES ('2026-12-11 00:04:00',0,'1')")
            db.execute('DROP TABLE alerts')
        result = read_alert_history(self.path, 30)
        self.assertEqual(result['latest'], '2026-12-11T00:04:00+00:00')
        self.assertEqual(result['buckets'][-1]['rate'], 0)
        self.assertEqual(result['rollback_error'], 'OperationalError')
        missing = Path(self.temp.name) / 'missing.db'
        with self.assertRaises(sqlite3.OperationalError):
            read_alert_history(missing)
        self.assertFalse(missing.exists())

    def test_hourly_alert_chart_and_registered_source_times(self):
        from streamlit.testing.v1 import AppTest
        source = "from dashboard.views import render_table_charts\nrender_table_charts('alerts', " + repr([
            {'ts': '2026-12-10T23:30:00+09:00', 'kind': 'pipeline'},
            {'ts': '2026-12-11T00:30:00+09:00', 'kind': 'pipeline'}]) + ")"
        app = AppTest.from_string(source).run()
        self.assertFalse(app.exception)
        self.assertTrue(any(item.value == '시간별 알림 건수 (KST)' for item in app.subheader))
        metadata = dict(kind='alerts', name='EXAMPLE', original_name='alerts.csv',
                        uploaded_at='2026-12-10T18:30:00Z', note='', mapping='{}')
        records = [{'ts': '2026-12-10T18:30:00Z', 'kind': 'pipeline', 'message': 'EXAMPLE'}]
        source = 'from dashboard.app import render_dataset\nrender_dataset(' + repr(metadata) + ', ' + repr(records) + ')'
        app = AppTest.from_string(source).run()
        self.assertFalse(app.exception)
        self.assertTrue(any('등록 시각(KST) 2026-12-11T03:30:00+09:00' in item.value for item in app.caption))
        self.assertEqual(app.dataframe[0].value.iloc[0]['ts'], records[0]['ts'])

    def test_chart_actual_marker_and_thresholds(self):
        from streamlit.testing.v1 import AppTest
        source = 'from dashboard.views import render_alert_history\nrender_alert_history(' + repr(str(self.path)) + ')'
        with patch.dict(os.environ, {'ALERT_RATE': '0.04', 'ROLLBACK_RATE': '0.15'}):
            app = AppTest.from_string(source).run()
            self.assertFalse(app.exception)
            self.assertFalse(app.error)
            charts = app.get('vega_lite_chart')
            self.assertEqual(len(charts), 1, str(app))
            layers = json.loads(charts[0].proto.spec)['layer']
            self.assertEqual(layers[1]['data']['values'][0]['rate'], .04)
            self.assertEqual(layers[2]['data']['values'][0]['rate'], .15)
            self.assertEqual(layers[3]['data']['values'][0]['message'], 'EXAMPLE actual rollback')
            self.assertEqual(len(app.dataframe[0].value), 1)
            marker = layers[3]['data']['values'][0]
            self.assertEqual(marker['ts'], '2026-12-11T09:02:30+09:00')
            # UTC scale + shifted graph coordinates fix KST ticks independently of browser TZ.
            from datetime import datetime, timezone
            self.assertEqual(marker['kst_axis'], int(datetime(2026, 12, 11, 9, 2, 30, tzinfo=timezone.utc).timestamp() * 1000))
            self.assertEqual(layers[0]['encoding']['x']['scale']['type'], 'utc')
            self.assertEqual(layers[0]['encoding']['x']['axis']['title'], '기록 시각 (KST)')
            self.assertEqual(app.dataframe[0].value.iloc[0]['ts'], marker['ts'])
            self.assertNotIn('kst_axis', app.dataframe[0].value.columns)
            self.assertEqual(read_alert_history(self.path)['rollbacks'][0]['ts'], '2026-12-11T00:02:30Z')
            app.selectbox[0].set_value(30).run()
            self.assertFalse(app.exception)
            self.assertFalse(app.error)


if __name__ == '__main__':
    unittest.main()
