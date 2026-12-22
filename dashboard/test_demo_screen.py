import json
import os
import tempfile
import unittest
from unittest import mock

import pandas as pd

from dashboard import demo_screen as D

STATE = {
    'now': '2026-12-22T00:55:09+00:00', 'version': '2', 'busy': None, 'auto': False, 'next': None,
    'sizes': {'1': 120000, '2': 120000}, 'total': 240000,
    'cycles': [{'batch': 1, 'ended': True, 'stages': [{'n': '드리프트 검사', 's': 'warn', 't': '감지 2/4'}],
                'drift_items': [{'name': '쓰기 멈춤', 'distance': .03, 'threshold': .01, 'exceeded': 1},
                                {'name': '삭제 오류', 'distance': .02, 'threshold': .01, 'exceeded': 1},
                                {'name': '복제·여분 삭제', 'distance': .01, 'threshold': .02, 'exceeded': 0},
                                {'name': 'E5', 'distance': .5, 'threshold': None, 'exceeded': None}]}],
    'cm': {'2': {'tp': 1, 'fp': 1, 'fn': 0, 'tn': 8, 'judged': 10, 'flag': 2},
           '1': {'tp': None, 'fp': 0, 'fn': 0, 'tn': 10, 'judged': 10, 'flag': 0}},
    'bad': {'in': '2026-12-22T00:44:25+00:00', 'end': '2026-12-22T00:45:07+00:00', 'bad': '3', 'back': '2'},
    'bins': [{'t': 1797899985, 'n': 50, 'k': 1, 'v': '1', 'd': None}, {'t': 1797900010, 'n': 5000, 'k': 79, 'v': '1', 'd': 1}],
    'alerts': [], 'models': [], 'feed': [],
}


class DemoScreenTest(unittest.TestCase):
    def test_batch_text_turns_day_into_batch_and_drops_run_id(self):
        self.assertEqual(D.batch_text('[드리프트] 3일차 · 2/4 넘음 · 실행 drift_dag/scheduled__x'), '[드리프트] 배치 3 · 2/4 넘음')

    def test_batch_results_sorted_and_unknown_stays_empty(self):
        frame = D.batch_results(STATE['cm'])
        self.assertEqual(list(frame['배치']), ['배치 1', '배치 2', '누계'])
        self.assertTrue(frame.loc[0, ['정밀도', '재현율', 'F1']].isna().all())   # 모르는 값은 0 이 아니라 비움
        self.assertAlmostEqual(frame.loc[1, '정밀도'], 50.0)
        self.assertEqual(frame.loc[2, '판정'], 20)
        self.assertTrue(pd.isna(frame.loc[2, '잡은 이상']))    # 배치 1 의 잡은 이상을 모르면 합계도 모름

    def test_total_row_adds_up_known_batches(self):
        cm = {'1': {'tp': 3340, 'fp': 630, 'fn': 0, 'judged': 120000}, '2': {'tp': 2301, 'fp': 1154, 'fn': 4, 'judged': 120000}}
        total = D.batch_results(cm).iloc[-1]
        self.assertEqual((total['배치'], total['판정'], total['잡은 이상'], total['오경보'], total['놓침']), ('누계', 240000, 5641, 1784, 4))
        self.assertAlmostEqual(total['F1'], 2 * 5641 / (2 * 5641 + 1784 + 4))

    def test_batch_without_result_yet_shows_counting(self):
        frame = D.batch_results({'1': {'tp': 1, 'fp': 0, 'fn': 0, 'judged': 5}, '2': None})
        self.assertEqual(list(frame['배치']), ['배치 1', '배치 2 · 집계 중', '누계'])
        self.assertTrue(pd.isna(frame.loc[1, '판정']))
        self.assertTrue(pd.isna(frame.loc[2, '판정']))    # 집계 중인 배치가 있으면 합계도 모름

    def test_drift_matrix_uses_only_judged_patterns_and_two_of_four_rule(self):
        values, over = D.drift_matrix(STATE['cycles'])
        self.assertNotIn('E5', values.columns)
        self.assertEqual(values.loc[0, '배치'], '배치 1 · 감지')
        self.assertEqual(values.loc[0, '쓰기 멈춤'], '3.0배')
        self.assertFalse(over.loc[0, '복제·여분 삭제'])

    def test_bins_drop_small_buckets_and_mark_non_batch(self):
        frame = D.bins_frame(STATE['bins'])
        self.assertEqual(len(frame), 1)
        self.assertEqual(frame.iloc[0]['구간'], '배치 1')

    def test_rollback_seconds(self):
        self.assertEqual(D.rollback_text(STATE['bad']), '42초')
        self.assertEqual(D.rollback_text({}), '—')

    def test_state_file_without_server_and_no_source(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'state.json')
            with open(path, 'w', encoding='utf-8') as handle:
                json.dump(STATE, handle)
            with mock.patch.dict(os.environ, {'DEMO_URL': '', 'DEMO_STATE_FILE': path}):
                state, source, error = D.load_state()
            self.assertEqual((source, error, state['version']), ('file', None, '2'))
        with mock.patch.dict(os.environ, {'DEMO_URL': '', 'DEMO_STATE_FILE': ''}):
            self.assertEqual(D.load_state(), (None, None, None))

    def test_server_down_is_reported_not_hidden(self):
        with mock.patch.dict(os.environ, {'DEMO_URL': 'http://127.0.0.1:9'}):
            state, source, error = D.load_state()
        self.assertIsNone(state)
        self.assertEqual(source, 'server')
        self.assertIn('연결하지 못했습니다', error)


if __name__ == '__main__':
    unittest.main()
