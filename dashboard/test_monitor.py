"""한 화면 대시보드 집계(monitor) 시험. 임시 DB만 쓰고 외부 통신은 하지 않는다."""
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from dashboard import monitor
from dashboard.ops_schema import initialize

NOW = int(datetime(2026, 12, 10, 3, 0, tzinfo=timezone.utc).timestamp())


def stamp(seconds_before):
    return datetime.fromtimestamp(NOW - seconds_before, timezone.utc).strftime('%Y-%m-%d %H:%M:%S')


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = Path(self.directory.name) / 'ops.db'
        initialize(self.path)

    def tearDown(self):
        self.directory.cleanup()

    def insert(self, sql, rows):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executemany(sql, rows)

    def test_missing_db_is_error_and_not_created(self):
        missing = Path(self.directory.name) / 'absent.db'
        with self.assertRaises(FileNotFoundError):
            monitor.realtime(missing)
        with self.assertRaises(FileNotFoundError):
            monitor.cumulative(missing)
        self.assertFalse(missing.exists())

    def test_empty_db_keeps_unknowns(self):
        live = monitor.realtime(self.path, now=NOW)
        self.assertEqual(live['buckets'], [])
        self.assertIsNone(live['latest'])
        total = monitor.cumulative(self.path)
        self.assertEqual(total['totals']['total'], 0)
        self.assertIsNone(total['confusion']['precision'])
        self.assertIsNone(total['confusion']['f1'])

    def test_realtime_buckets_and_unknown_predictions(self):
        self.insert('INSERT INTO predictions VALUES (?,?,?,?,?,?)', [
            (stamp(30), 'EXAMPLE_a', 1, .9, 1, '2'),
            (stamp(40), 'EXAMPLE_b', 1, .1, 0, '2'),
            (stamp(50), 'EXAMPLE_c', 1, .5, 2, '2'),         # 0/1 이 아닌 판정 = 미확인
            (stamp(200), 'EXAMPLE_d', 1, .2, 0, '2'),
        ])
        self.insert('INSERT INTO alerts VALUES (?,?,?,?)', [(stamp(20), 'anomaly', 'EXAMPLE 알림', None)])
        result = monitor.realtime(self.path, minutes=10, bucket_seconds=60, now=NOW)
        self.assertFalse(result['anchored_to_latest'])
        self.assertEqual(len(result['buckets']), 10)
        last = result['buckets'][-2]               # 기준 시각 직전 1분
        self.assertEqual((last['total'], last['known'], last['anomalies']), (3, 2, 1))
        self.assertAlmostEqual(last['rate'], .5)
        empty = result['buckets'][0]
        self.assertEqual(empty['total'], 0)
        self.assertIsNone(empty['rate'])           # 판정이 없으면 0%가 아니라 미확인
        self.assertEqual([row['block_id'] for row in result['anomalies']], ['EXAMPLE_a'])
        self.assertEqual(len(result['alerts']), 1)
        self.assertEqual(result['latest_model'], '2')
        with self.assertRaises(ValueError):
            monitor.realtime(self.path, bucket_seconds=7, now=NOW)

    def test_realtime_moves_to_latest_when_stream_stopped(self):
        self.insert('INSERT INTO predictions VALUES (?,?,?,?,?,?)', [(stamp(7200), 'EXAMPLE_a', 1, .9, 1, '1')])
        result = monitor.realtime(self.path, minutes=30, now=NOW)
        self.assertTrue(result['anchored_to_latest'])
        self.assertEqual(result['seconds_since_latest'], 7200)
        self.assertEqual(sum(row['total'] for row in result['buckets']), 1)

    def test_cumulative_uses_last_prediction_and_last_label(self):
        self.insert('INSERT INTO predictions VALUES (?,?,?,?,?,?)', [
            (stamp(500), 'EXAMPLE_a', 1, .2, 0, '1'),
            (stamp(400), 'EXAMPLE_a', 2, .9, 1, '2'),      # 마지막 판정 = 이상
            (stamp(300), 'EXAMPLE_b', 2, .8, 1, '2'),
            (stamp(200), 'EXAMPLE_c', 2, .1, 0, '2'),
            (stamp(100), 'EXAMPLE_d', 2, .1, 0, '2'),      # 정답 없음
        ])
        self.insert('INSERT INTO labels VALUES (?,?,?,?)', [
            ('EXAMPLE_a', 2, 0, stamp(90)), ('EXAMPLE_a', 2, 1, stamp(80)),   # 마지막 정답 = 이상
            ('EXAMPLE_b', 2, 0, stamp(80)), ('EXAMPLE_c', 2, 1, stamp(80)),
        ])
        result = monitor.cumulative(self.path)
        conf = result['confusion']
        self.assertEqual((conf['tp'], conf['fp'], conf['fn'], conf['tn']), (1, 1, 1, 0))
        self.assertEqual(conf['matched'], 3)
        self.assertAlmostEqual(conf['precision'], .5)
        self.assertAlmostEqual(conf['recall'], .5)
        self.assertAlmostEqual(conf['f1'], .5)
        self.assertEqual(result['totals']['total'], 5)
        self.assertEqual([row['model_version'] for row in result['by_model']], ['1', '2'])
        day2 = [row for row in result['by_batch'] if row['batch'] == 2][0]
        self.assertEqual((day2['labelled'], day2['positives']), (4, 2))   # 일차별은 도착한 정답 행 기준
        self.assertEqual(result['by_date'][0]['date'], '2026-12-10')   # KST 날짜

    def test_reads_do_not_write(self):
        self.insert('INSERT INTO predictions VALUES (?,?,?,?,?,?)', [(stamp(30), 'EXAMPLE_a', 1, .9, 1, '1')])
        before = self.path.stat().st_mtime_ns
        monitor.realtime(self.path, now=NOW)
        monitor.cumulative(self.path)
        self.assertEqual(self.path.stat().st_mtime_ns, before)


if __name__ == '__main__':
    unittest.main()


class CumulativeCacheTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = Path(self.directory.name) / 'ops.db'
        initialize(self.path)
        monitor._CACHE.clear()

    def tearDown(self):
        self.directory.cleanup()

    def wait(self):
        import time
        for _ in range(100):
            if not monitor._RUNNING:
                return
            time.sleep(.02)

    def test_first_call_starts_and_later_reuses_until_table_changes(self):
        data, _, running = monitor.cumulative_cached(self.path)
        self.assertIsNone(data)
        self.assertTrue(running)
        self.wait()
        data, computed, running = monitor.cumulative_cached(self.path)
        self.assertEqual(data['totals']['total'], 0)
        self.assertFalse(running)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO predictions VALUES ('2026-12-22 01:00:00', 'b1', 1, .9, 1, '1')")
        data, again, _ = monitor.cumulative_cached(self.path, max_age=0)   # 바뀌면 예전 값을 먼저 보여 주고 다시 계산
        self.assertEqual(data['totals']['total'], 0)
        self.wait()
        self.assertEqual(monitor.cumulative_cached(self.path)[0]['totals']['total'], 1)

    def test_alert_counts_is_light_and_none_without_table(self):
        self.assertEqual(monitor.alert_counts(self.path), [])
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute('DROP TABLE alerts')
        self.assertIsNone(monitor.alert_counts(self.path))



class ScreenTextTests(unittest.TestCase):
    def test_drift_ratio_is_already_percent(self):
        from dashboard import screens
        self.assertEqual(screens._ratio_text(0.8134), '0.81%')
        self.assertEqual(screens._ratio_text(1.1452), '1.15%')
        self.assertEqual(screens._ratio_text(None), '—')

    def test_retrain_flow_matches_batch_read_as_float(self):
        from dashboard import screens
        text = screens.retrain_flow({'batch': 1.0, 'reason': 'drift'}, [{'batch': '1', 'ts': '2026-12-22 01:30:19'}])
        self.assertIn('배치 1 <small>', text)
        self.assertNotIn('1.0', text)
        self.assertIn('배치 —', screens.retrain_flow({'batch': float('nan'), 'reason': 'initial'}, []))
