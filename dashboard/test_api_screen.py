"""API·송신 탭 (② 박준범 코드) 화면 시험: 임시 DB · 모의 API 응답, 외부 통신 없음."""
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

from dashboard.ops_schema import initialize


def _database(directory, with_requests=True):
    path = Path(directory) / 'ops.db'
    initialize(path)
    with closing(sqlite3.connect(path)) as db, db:
        for i in range(3):
            db.execute("INSERT INTO predictions VALUES (?,?,1,.1,0,'2')", (f'2026-12-22T01:00:0{i}Z', f'EXAMPLE_b{i}'))
            db.execute("INSERT INTO labels VALUES (?,1,0,'2026-12-22T01:00:05Z')", (f'EXAMPLE_b{i}',))
        db.execute('CREATE TABLE quarantine (ts TEXT, block_id TEXT, batch INTEGER, reason TEXT, detail TEXT, model_version TEXT)')
        db.execute("INSERT INTO quarantine VALUES ('2026-12-22T01:00:03Z','EXAMPLE_q',1,'unknown_template',"
                   "'{\"unknown_templates\": [\"E30\"]}','2')")
        if with_requests:
            db.execute('CREATE TABLE api_requests (ts TEXT, path TEXT, status INTEGER, ms REAL, items INTEGER, held INTEGER, '
                       'model_version TEXT, served_by TEXT)')
            rows = [('2026-12-22T01:00:01Z', '/predict', 200, 12.0, 3, 0), ('2026-12-22T01:00:03Z', '/predict', 202, 15.0, 1, 1),
                    ('2026-12-22T01:00:04Z', '/predict', 422, 3.0, 1, 0)]
            db.executemany("INSERT INTO api_requests VALUES (?,?,?,?,?,?,'2','EXAMPLE_pod')", rows)
    return path


def _api(alive):
    def answer(url, *args, **kwargs):
        if not alive:
            raise OSError('connection refused')
        body = {'/health': {'status': 'ok', 'model_version': '2'}, '/model': {'version': '2', 'alias': 'champion', 'source': 'mlflow'}}
        response = BytesIO(json.dumps(body['/' + str(url).rsplit('/', 1)[-1]]).encode())
        response.status = 200
        return response
    return answer


class ApiTabTests(unittest.TestCase):
    def run_tab(self, directory, database, alive=True):
        env = {'DASHBOARD_PASSWORD': '', 'OPS_DB': str(database), 'DB_PATH': str(database),
               'DASHBOARD_DATA_DIR': str(Path(directory) / 'storage'), 'API_URL': 'http://api.invalid:8000',
               'BATCHES_DIR': str(Path(directory) / 'missing')}
        with patch.dict(os.environ, env), patch('urllib.request.urlopen', side_effect=_api(alive)):
            app = AppTest.from_file(str(Path(__file__).with_name('app.py')), default_timeout=30).run()
            app.session_state['tab'] = 'API·송신'
            app.run()
            self.assertFalse(app.exception)
            return app

    def test_tab_counts_blocks_by_response(self):
        with tempfile.TemporaryDirectory() as directory:
            app = self.run_tab(directory, _database(directory))
            text = ' '.join(item.value for item in app.markdown)
            self.assertIn('응답 종류별 근거', text)
            self.assertIn("<td class='n'>3</td>", text)      # 판정(200) 3블록 = items 3 + 1 - held 1
            cards = {item.label: item for item in app.metric}
            self.assertEqual(cards['격리된 블록'].value, '2')   # 보류 1 + 거절 1
            self.assertIn('정상', cards['API 상태'].value)

    def test_without_api_requests_shows_notice(self):
        with tempfile.TemporaryDirectory() as directory:
            app = self.run_tab(directory, _database(directory, with_requests=False))
            self.assertTrue(any('요청 기록(api_requests)이 아직 없습니다' in item.value for item in app.info))

    def test_api_down_shows_no_response(self):
        with tempfile.TemporaryDirectory() as directory:
            app = self.run_tab(directory, _database(directory), alive=False)
            cards = {item.label: item for item in app.metric}
            self.assertIn('응답 없음', cards['API 상태'].value)


class BatchTableTests(unittest.TestCase):
    def test_unknown_total_keeps_header_blank_and_draws_bar(self):
        from dashboard.api_screen import batch_table
        rows = [{'batch': 1, 'n': 100, 'labels': 100, 'a': 1, 't0': '2026-12-22T00:00:00', 't1': '2026-12-22T00:00:10'},
                {'batch': 5, 'n': 50, 'labels': 0, 'a': 0, 't0': '2026-12-22T00:00:00', 't1': '2026-12-22T00:00:10'}]
        html = batch_table(rows, {1: 100})
        self.assertIn('<th>1<small>100블록</small></th>', html)
        self.assertIn('<th>5<small></small></th>', html)       # 전체 수를 모르면 "블록" 만 남기지 않음
        self.assertIn('height:50%', html)                        # 최대 판정 100 기준 50
        self.assertNotIn('height:0%', html)


class AlertReceiverTests(unittest.TestCase):
    def test_receiver_says_where_alerts_went(self):
        import pandas as pd
        from dashboard.screens import alert_summary
        delivery = pd.DataFrame([
            {'channel': 'email', 'status': 'delivered', 'at': '2026-12-22T01:16:04+00:00', 'elapsed_ms': 6, 'detail': '127.0.0.1:11025 수락'},
            {'channel': 'slack#alerts', 'status': 'delivered', 'at': '2026-12-22T01:16:04+00:00', 'elapsed_ms': 1500, 'detail': 'HTTP 200'}])
        with patch.dict(os.environ, {'ALERT_RECEIVER_SLACK': ''}):
            rows = dict(zip(*alert_summary(None, delivery)[['항목', '값']].T.values))
        self.assertIn('시험 메일함', rows['email 받는 곳'])
        self.assertIn('확인 안 됨', rows['slack#alerts 받는 곳'])
        self.assertEqual(rows['email 보낸 때→받았다는 응답'], '평균 6 ms · 최대 6 ms')
        self.assertIn('1.5초', rows['slack#alerts 보낸 때→받았다는 응답'])
        with patch.dict(os.environ, {'ALERT_RECEIVER_SLACK': '이 PC 안 로컬 수신기'}):
            rows = dict(zip(*alert_summary(None, delivery)[['항목', '값']].T.values))
        self.assertEqual(rows['slack#alerts 받는 곳'], '이 PC 안 로컬 수신기')


if __name__ == '__main__':
    unittest.main()
