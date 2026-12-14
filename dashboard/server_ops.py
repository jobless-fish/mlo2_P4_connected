"""서버 운영 스크립트의 .env 처리. 값을 셸 코드로 실행하지 않는다."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile

from dashboard.live import DEFAULT_DAG_IDS, dag_ids

REQUIRED = ('DASHBOARD_PASSWORD', 'AIRFLOW_ADMIN_USER', 'AIRFLOW_ADMIN_PASSWORD', 'EVIDENTLY_VERSION')
SECRET_MAP = {'DASHBOARD_PASSWORD': 'DASHBOARD_PASSWORD', 'AIRFLOW_API_USER': 'AIRFLOW_ADMIN_USER',
              'AIRFLOW_API_PASSWORD': 'AIRFLOW_ADMIN_PASSWORD'}
D1 = ('CF_ACCOUNT_ID', 'D1_DATABASE_ID', 'CF_API_TOKEN')
PUBLIC_DEFAULTS = {'ALWAYS_ON': '1', 'KEEP_DAYS': '7', 'ALERT_RATE': '0.04',
                   'ROLLBACK_RATE': '0.15', 'DRIFT_SHARE_THRESHOLD': '0.25',
                   'AIRFLOW_DAG_IDS': ','.join(DEFAULT_DAG_IDS)}


def public_settings(env):
    """③과 공유하는 표시 설정만 허용한다. .env 전체를 ConfigMap에 넣지 않는다."""
    data = {key: env.get(key) or default for key, default in PUBLIC_DEFAULTS.items()}
    for key in ('ALERT_RATE', 'ROLLBACK_RATE', 'DRIFT_SHARE_THRESHOLD'):
        try:
            value = float(data[key])
        except ValueError:
            raise ValueError(f'{key}는 0보다 크고 1 이하인 비율이어야 합니다.') from None
        if not math.isfinite(value) or not 0 < value <= 1:
            raise ValueError(f'{key}는 0보다 크고 1 이하인 비율이어야 합니다.')
    if float(data['ROLLBACK_RATE']) <= float(data['ALERT_RATE']):
        raise ValueError('ROLLBACK_RATE는 ALERT_RATE보다 커야 합니다.')
    if data['ALWAYS_ON'] not in ('0', '1') or not re.fullmatch(r'\d+', data['KEEP_DAYS']):
        raise ValueError('ALWAYS_ON은 0/1, KEEP_DAYS는 0 이상의 정수여야 합니다.')
    data['AIRFLOW_DAG_IDS'] = ','.join(dag_ids(data['AIRFLOW_DAG_IDS']))
    return data


def read_env(path='.env'):
    result = {}
    for number, line in enumerate(Path(path).read_text(encoding='utf-8-sig').splitlines(), 1):
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        match = re.fullmatch(r'([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)', line)
        if not match:
            raise ValueError(f'.env {number}행 형식 오류')
        key, value = match.groups()
        if value.startswith(('"', "'")):
            if len(value) < 2 or value[-1] != value[0]:
                raise ValueError(f'.env {number}행 따옴표 오류')
            value = value[1:-1]
        else:
            value = value.split(' #', 1)[0].rstrip()
        result[key] = value
    return result


def check(env):
    missing = [key for key in REQUIRED if not env.get(key)]
    if missing:
        raise ValueError('필수 설정 누락: ' + ', '.join(missing))
    if any(env.get(key) for key in D1) and not all(env.get(key) for key in D1):
        raise ValueError('D1 설정은 세 키를 모두 입력: ' + ', '.join(D1))
    public_settings(env)


def redact(text, env):
    values = [v for k, v in env.items() if v and any(word in k for word in ('PASSWORD', 'TOKEN', 'WEBHOOK', 'SECRET', 'KEY'))]
    for value in sorted(values, key=len, reverse=True):
        text = text.replace(value, '[비밀값 숨김]')
    return text


def sync_secret(env, kube):
    check(env)
    name = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', delete=False) as handle:
            name = handle.name
            os.chmod(name, 0o600)
            for target, source in SECRET_MAP.items():
                handle.write(f'{target}={env[source]}\n')
        made = subprocess.run(kube + ['-n', 'hdfs', 'create', 'secret', 'generic', 'hdfs-env',
            '--from-env-file=' + name, '--dry-run=client', '-o', 'json'], capture_output=True, check=True)
        subprocess.run(kube + ['apply', '-f', '-'], input=made.stdout, capture_output=True, check=True)
    finally:
        if name:
            Path(name).unlink(missing_ok=True)


def sync_public_settings(env, kube):
    payload = {'apiVersion': 'v1', 'kind': 'ConfigMap',
               'metadata': {'name': 'hdfs-settings', 'namespace': 'hdfs'},
               'data': public_settings(env)}
    subprocess.run(kube + ['apply', '-f', '-'], input=json.dumps(payload).encode(),
                   capture_output=True, check=True)


def status_db():
    path = Path('db/ops.db').resolve()
    if not path.exists():
        print('ops.db 아직 없음')
        return
    with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=5) as db:
        for table in ('predictions', 'labels'):
            try:
                stamp = 'arrived_ts' if table == 'labels' else 'ts'
                count = db.execute(f"SELECT count(*) FROM {table} WHERE datetime({stamp})>=datetime('now','-1 hour')").fetchone()[0]
                print(f'{table}: 최근 1시간 {count}행')
            except sqlite3.Error:
                print(f'{table}: 조회 불가')
        try:
            # 알림 본문에는 외부 시스템의 비밀이 들어갈 수 있어 시각·종류만 출력한다.
            print('최근 알림:', db.execute('SELECT ts,kind FROM alerts ORDER BY rowid DESC LIMIT 1').fetchone())
        except sqlite3.Error:
            print('최근 알림: 조회 불가')
    from dashboard.live import read_replay_state
    print('재생:', read_replay_state('reports/replay/state.json') or '아직 없음')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['check', 'value', 'secret', 'config', 'fingerprint', 'redact', 'status'])
    parser.add_argument('args', nargs='*')
    args = parser.parse_args()
    env = read_env()
    if args.action == 'redact':
        for line in sys.stdin:
            print(redact(line.rstrip('\n'), env), flush=True)
    elif args.action == 'check':
        check(env)
        print('필수 설정 확인. D1:', '설정됨' if all(env.get(k) for k in D1) else '미설정')
    elif args.action == 'secret':
        sync_secret(env, args.args)
    elif args.action == 'config':
        sync_public_settings(env, args.args)
    elif args.action == 'fingerprint':
        settings = {'secret': {key: env.get(key) for key in SECRET_MAP.values()}, 'public': public_settings(env)}
        print(hashlib.sha256(json.dumps(settings, sort_keys=True).encode()).hexdigest())
    elif args.action == 'value':
        key = args.args[0]
        if key not in ('EVIDENTLY_VERSION', 'MAILHOG_IMAGE', 'AIRFLOW_WEB_WORKERS'):
            raise ValueError('출력할 수 없는 설정 키')
        print(env.get(key, ''))
    else:
        status_db()


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        print(str(error) if isinstance(error, ValueError) else '운영 명령 실패: 파일·권한·클러스터 상태를 확인하세요.', file=sys.stderr)
        sys.exit(1)
