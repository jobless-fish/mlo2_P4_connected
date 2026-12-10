"""같은 네트워크 공동 접속 설정. 비밀번호는 실행 폴더 .env에만 저장한다."""
import argparse
import ipaddress
import re
import secrets
import subprocess
from pathlib import Path


def configure(directory, address, port):
    address = ipaddress.ip_address(address)
    if address.version != 4 or not address.is_private or address.is_loopback or address.is_link_local:
        raise ValueError('같은 네트워크에서 사용하는 PC의 내부 IPv4를 지정하세요.')
    if not 1024 <= port <= 65535:
        raise ValueError('포트는 1024~65535 범위여야 합니다.')
    directory = Path(directory).resolve()
    if not (directory / 'compose.yml').is_file():
        raise ValueError('통합 compose.yml이 있는 실행 폴더를 지정하세요.')
    env = directory / '.env'
    text = env.read_text(encoding='utf-8-sig') if env.exists() else ''
    values = dict(line.split('=', 1) for line in text.splitlines()
                  if '=' in line and not line.lstrip().startswith('#'))
    password = values.get('DASHBOARD_PASSWORD', '').strip().strip('\"\'')
    updates = {'DASHBOARD_BIND_ADDRESS': str(address), 'DASHBOARD_PORT': str(port),
               'DASHBOARD_PUBLIC_URL': f'http://{address}:{port}',
               'DASHBOARD_PASSWORD': password or secrets.token_urlsafe(18)}
    for key, value in updates.items():
        pattern = rf'(?m)^{key}=.*$'
        if re.search(pattern, text):
            text = re.sub(pattern, lambda _: f'{key}={value}', text)
        else:
            text = text.rstrip() + f'\n{key}={value}\n'
    env.write_text(text.rstrip() + '\n', encoding='utf-8')
    return updates['DASHBOARD_PUBLIC_URL']


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', required=True)
    parser.add_argument('--address', required=True)
    parser.add_argument('--port', type=int, default=18501)
    parser.add_argument('--project', default='hdfs-part5-check')
    args = parser.parse_args()
    url = configure(args.directory, args.address, args.port)
    subprocess.run(['docker', 'compose', '-p', args.project, 'up', '-d', '--no-deps', 'dashboard'],
                   cwd=args.directory, check=True)
    print('팀 접속 주소: ' + url)
    print('접속 비밀번호는 실행 폴더 .env의 DASHBOARD_PASSWORD에서 확인하세요. .env 전체를 공유하지 마세요.')
