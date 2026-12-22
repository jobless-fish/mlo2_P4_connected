"""격리된 Linux 컨테이너에서 실행: 외부 명령을 대역으로 두고 ops.sh 제어 흐름 검증.

docker run --rm -v "$PWD:/src:ro" python:3.11-slim python /src/deploy/test_ops_runtime.py
실제 Docker/k3s 설치·배포 검증을 대신하지 않는다.
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import unittest

ROOT = Path('/srv/hdfs-ops')
MOCK = r'''#!/usr/local/bin/python3
import json, os, sys
from pathlib import Path
name = Path(sys.argv[0]).name
args = sys.argv[1:]
with open('/srv/hdfs-ops/.ops/calls', 'a') as f:
    f.write(json.dumps([name] + args) + '\n')
if name == 'docker':
    if args[:2] == ['image', 'inspect']:
        print('sha256:' + args[-1] + ('-new' if Path('.ops/new-image').exists() and 'api' in args[-1] else ''))
    elif args[:1] == ['inspect']: print('healthy')
    elif 'ps' in args and '-q' in args: print('scheduler-id')
    elif args[:1] == ['save']: print('image-data')
    elif 'logs' in args: print('EXAMPLE-password-private')
elif name == 'k3s':
    if args[:4] == ['ctr','images','list','-q']:
        print('\n'.join('docker.io/library/hdfs-'+x+':team' for x in ('api','mlflow','dashboard')))
    elif args[:3] == ['ctr','images','import']: sys.stdin.read()
    elif 'create' in args and 'secret' in args:
        source = next(x.split('=',1)[1] for x in args if x.startswith('--from-env-file='))
        keys = {line.split('=')[0] for line in Path(source).read_text().splitlines()}
        assert keys == {'DASHBOARD_PASSWORD','AIRFLOW_API_USER','AIRFLOW_API_PASSWORD'}
        print('{"kind":"Secret"}')
    elif args[-3:] == ['apply','-f','-']:
        payload=json.loads(sys.stdin.read())
        if payload['kind']=='ConfigMap':
            assert set(payload['data'])=={'ALWAYS_ON','KEEP_DAYS','ALERT_RATE','ROLLBACK_RATE','DRIFT_SHARE_THRESHOLD','AIRFLOW_DAG_IDS'}
            Path('.ops/public.json').write_text(json.dumps(payload['data']))
    elif 'rollout' in args and 'status' in args and Path('.ops/fail-rollout').exists(): sys.exit(1)
elif name == 'curl':
    print('503' if any('30800' in a for a in args) else '200')
'''


class RuntimeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.name != 'posix' or not Path('/src/ops.sh').exists() or ROOT.exists():
            raise unittest.SkipTest('빈 /srv 경로를 가진 전용 Linux 컨테이너에서 실행')
        ROOT.mkdir(parents=True)
        for name in ('dashboard', 'k8s', 'deploy'):
            shutil.copytree('/src/' + name, ROOT / name, ignore=shutil.ignore_patterns('__pycache__'))
        shutil.copy('/src/ops.sh', ROOT)
        (ROOT / '.ops/bin').mkdir(parents=True)
        mock = ROOT / '.ops/bin/mock'
        mock.write_text(MOCK)
        mock.chmod(0o755)
        for name in ('docker', 'k3s', 'curl', 'apt-get', 'setfacl', 'systemctl'):
            (mock.parent / name).symlink_to('mock')
        env = Path('/src/deploy/server.env.example').read_text()
        env = env.replace('DASHBOARD_PASSWORD=\n', 'DASHBOARD_PASSWORD=EXAMPLE-password-private\n')
        env = env.replace('AIRFLOW_ADMIN_PASSWORD=\n', 'AIRFLOW_ADMIN_PASSWORD=EXAMPLE-admin-private\n')
        env = env.replace('EVIDENTLY_VERSION=\n', 'EVIDENTLY_VERSION=0.0\n')
        (ROOT / '.env').write_text(env)
        (ROOT / 'data').mkdir()
        for file in ['occurrence_split/train.csv', 'traces_split/train.csv'] + [
                f'batches/batch_{i:02}{end}.csv' for i in range(1, 5) for end in ('', '_truth')]:
            (ROOT / 'data' / file).parent.mkdir(exist_ok=True)
            (ROOT / 'data' / file).touch()
        cls.env = {**os.environ, 'PATH': str(mock.parent) + ':' + os.environ['PATH']}

    def run_ops(self, *args, success=True):
        result = subprocess.run(['bash', 'ops.sh', *args], cwd=ROOT, env=self.env, capture_output=True, text=True)
        self.assertEqual(result.returncode == 0, success, result.stdout + result.stderr)
        self.assertNotIn('EXAMPLE-password-private', result.stdout + result.stderr)
        calls = [json.loads(line) for line in (ROOT / '.ops/calls').read_text().splitlines()]
        (ROOT / '.ops/calls').write_text('')
        return result.stdout, calls

    def test_install_up_repeat_change_retry_status_and_logs(self):
        self.run_ops('install')
        _, calls = self.run_ops('up')
        self.assertEqual(sum(c[:4] == ['k3s', 'ctr', 'images', 'import'] for c in calls), 3)
        self.assertEqual(sum('restart' in c for c in calls), 3)
        self.assertEqual(sum('unpause' in c for c in calls), 5)
        _, calls = self.run_ops('up')
        self.assertFalse(any('restart' in c or 'import' in c for c in calls))
        env = (ROOT / '.env').read_text().replace('EXAMPLE-admin-private', 'EXAMPLE-admin-changed')
        (ROOT / '.env').write_text(env)
        _, calls = self.run_ops('up')
        self.assertEqual([c[4] for c in calls if 'restart' in c], ['deployment/dashboard'])
        env = (ROOT / '.env').read_text().replace('KEEP_DAYS=7', 'KEEP_DAYS=3')
        (ROOT / '.env').write_text(env)
        _, calls = self.run_ops('up')
        self.assertEqual([c[4] for c in calls if 'restart' in c], ['deployment/dashboard'])
        self.assertEqual(json.loads((ROOT / '.ops/public.json').read_text())['KEEP_DAYS'], '3')
        self.assertFalse(any('import' in c for c in calls))
        (ROOT / '.ops/new-image').touch()
        (ROOT / '.ops/fail-rollout').touch()
        self.run_ops('up', success=False)
        self.assertNotIn('-new', (ROOT / '.ops/api.id').read_text())
        (ROOT / '.ops/fail-rollout').unlink()
        _, calls = self.run_ops('up')
        self.assertEqual(sum('restart' in c for c in calls), 1)
        output, _ = self.run_ops('status')
        self.assertIn('API 503', output)
        self.assertIn('ops.db 아직 없음', output)
        self.assertFalse((ROOT / 'db/ops.db').exists())
        output, _ = self.run_ops('logs', 'airflow')
        self.assertIn('[비밀값 숨김]', output)
        for command, expected in [('train', 'train_dag'), ('bad-model', 'bad-model'), ('d1', 'export')]:
            _, calls = self.run_ops(command)
            self.assertTrue(any(expected in c for c in calls))


if __name__ == '__main__':
    unittest.main(verbosity=2)
