import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from dashboard.live import read_dag_runs, read_replay_state
from dashboard.server_ops import check, read_env, redact, sync_secret, sync_public_settings, public_settings


class ServerTests(unittest.TestCase):
    def test_public_configmap_shares_settings_without_credentials(self):
        env = {'KEEP_DAYS': '3', 'ALWAYS_ON': '1', 'ALERT_RATE': '0.04',
               'ROLLBACK_RATE': '0.15', 'DRIFT_SHARE_THRESHOLD': '0.25',
               'AIRFLOW_DAG_IDS': 'monitor_dag, export_dag',
               'CF_API_TOKEN': 'EXAMPLE-private-token', 'DASHBOARD_PASSWORD': 'EXAMPLE-private-password'}
        with patch('subprocess.run') as run:
            sync_public_settings(env, ['k3s', 'kubectl'])
        payload = json.loads(run.call_args.kwargs['input'])
        self.assertEqual(payload['kind'], 'ConfigMap')
        self.assertEqual(payload['data'], {'KEEP_DAYS': '3', 'ALWAYS_ON': '1',
            'ALERT_RATE': '0.04', 'ROLLBACK_RATE': '0.15', 'DRIFT_SHARE_THRESHOLD': '0.25',
            'AIRFLOW_DAG_IDS': 'monitor_dag,export_dag'})
        self.assertNotIn('EXAMPLE-private', str(payload))

    def test_invalid_shared_settings_do_not_reach_cluster(self):
        for env in ({'KEEP_DAYS': '-1'}, {'ALERT_RATE': 'nan'}, {'ROLLBACK_RATE': '0.03'},
                    {'DRIFT_SHARE_THRESHOLD': 'bad'}, {'AIRFLOW_DAG_IDS': '../secret'}):
            with self.subTest(env=env), patch('subprocess.run') as run:
                with self.assertRaises(ValueError):
                    sync_public_settings(env, ['k3s', 'kubectl'])
                run.assert_not_called()
        self.assertEqual(public_settings({})['KEEP_DAYS'], '7')

    def test_replay_missing_corrupt_and_unknown(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'state.json'
            self.assertIsNone(read_replay_state(path))
            for content in ('{', 'null', '[]', '{"rows": 0}'):
                path.write_text(content)
                self.assertIsNone(read_replay_state(path))
            state = dict(label='5일차', rows=648, status='sending',
                         slot_start='2026-12-10T12:00:00Z', slot_end='2026-12-10T13:00:00Z',
                         next_drift_at='2026-12-10T14:00:00Z')
            for status, translated in [('sending', '보내는 중'), ('done', '완료'),
                                       ('failed', '실패'), ('unknown', '상태 미확인')]:
                state['status'] = status
                path.write_text(json.dumps(state), encoding='utf-8')
                text = read_replay_state(path)
                self.assertIn(translated, text)
                self.assertIn('648건', text)
                self.assertIn('다음 변형 배치 12-10 14:00 UTC', text)
            state['rows'] = None
            path.write_text(json.dumps(state), encoding='utf-8')
            self.assertIsNone(read_replay_state(path))

    def test_dag_default_override_and_invalid(self):
        from io import BytesIO
        with patch.dict(os.environ, {}, clear=True), patch('urllib.request.urlopen') as opener:
            opener.side_effect = lambda *a, **k: BytesIO(b'{"dag_runs": []}')
            read_dag_runs('http://airflow:8080', 'u', 'p')
            self.assertEqual(opener.call_count, 5)
            self.assertIn('/cleanup_dag/', opener.call_args[0][0].full_url)
            opener.reset_mock()
            with patch.dict(os.environ, {'AIRFLOW_DAG_IDS': 'monitor_dag, export_dag,monitor_dag'}):
                read_dag_runs('http://airflow:8080', 'u', 'p')
                self.assertEqual(opener.call_count, 2)
            with patch.dict(os.environ, {'AIRFLOW_DAG_IDS': '../secret'}):
                with self.assertRaises(ValueError):
                    read_dag_runs('http://airflow:8080', 'u', 'p')

    def test_literal_env_and_partial_d1(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'env'
            path.write_text("# example\nDASHBOARD_PASSWORD='$(never-run)$value'\nX=value # comment\n", encoding='utf-8')
            env = read_env(path)
            self.assertEqual(env['DASHBOARD_PASSWORD'], '$(never-run)$value')
            self.assertEqual(env['X'], 'value')
            with self.assertRaisesRegex(ValueError, '필수 설정 누락'):
                check(env)
            env.update(AIRFLOW_ADMIN_USER='airflow', AIRFLOW_ADMIN_PASSWORD='EXAMPLE-password', EVIDENTLY_VERSION='0.0')
            check(env)
            env['CF_ACCOUNT_ID'] = 'EXAMPLE-account'
            with self.assertRaisesRegex(ValueError, 'D1 설정'):
                check(env)
            self.assertNotIn('$(never-run)', redact('$(never-run)$value', env))

    def test_secret_only_three_keys_and_temporary_cleanup(self):
        env = dict(DASHBOARD_PASSWORD='EXAMPLE-dashboard', AIRFLOW_ADMIN_USER='airflow',
                   AIRFLOW_ADMIN_PASSWORD='EXAMPLE-admin', EVIDENTLY_VERSION='0.0',
                   CF_ACCOUNT_ID='EXAMPLE-account', D1_DATABASE_ID='EXAMPLE-db',
                   CF_API_TOKEN='EXAMPLE-token', SLACK_WEBHOOK_ALERTS='EXAMPLE-webhook')
        files = []
        def run(args, **kwargs):
            if 'create' in args:
                path = Path(next(arg.split('=', 1)[1] for arg in args if arg.startswith('--from-env-file=')))
                files.append(path)
                text = path.read_text()
                self.assertEqual(set(line.split('=')[0] for line in text.splitlines()),
                                 {'DASHBOARD_PASSWORD', 'AIRFLOW_API_USER', 'AIRFLOW_API_PASSWORD'})
                self.assertNotIn(env['CF_API_TOKEN'], text)
                return subprocess.CompletedProcess(args, 0, stdout=b'{"kind":"Secret"}')
            return subprocess.CompletedProcess(args, 0, stdout=b'')
        with patch('subprocess.run', side_effect=run):
            sync_secret(env, ['k3s', 'kubectl'])
        self.assertFalse(files[0].exists())


if __name__ == '__main__':
    unittest.main()
