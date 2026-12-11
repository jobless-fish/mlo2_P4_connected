"""파트 소스는 수정하지 않고 Git 제외 폴더에 통합 실행 사본을 준비한다.

git fetch origin 후 python -m dashboard.prepare_integration
실제 .env·데이터·모델은 복사하지 않는다. 매번 새 폴더를 만들어 기존 자료를 보존한다.
"""
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCES = {
    'origin/part1-model': ('training/', 'data_prep/'),
    'origin/part2-api': ('api/', 'streamer/'),
    'origin/part3-automation': ('dags/', 'compose.airflow.yml'),
}


def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT)


def prepare():
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    destination = ROOT / 'tmp' / ('integration-' + stamp)
    destination.mkdir(parents=True, exist_ok=False)
    # 커밋 전 ⑤ 수정도 검증하도록 작업 트리에서 읽는다. 비밀 파일은 제외한다.
    own = git('ls-files', '--cached', '--others', '--exclude-standard', '-z').decode().split('\0')
    for name in own:
        if name and (name.startswith(('dashboard/', 'docs/')) or name in
                     ('compose.yml', 'compose.dashboard.yml', '.env.example', '.gitignore', 'README.md')):
            path = ROOT / name
            if path.is_file():
                target = destination / name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(path.read_bytes())
    revisions = {}
    for ref, prefixes in SOURCES.items():
        commit = git('rev-parse', ref).decode().strip()
        revisions[ref] = commit
        names = git('ls-tree', '-r', '--name-only', '-z', commit).decode().split('\0')
        for name in names:
            if not name or not any(name == prefix or name.startswith(prefix) for prefix in prefixes):
                continue
            if '__pycache__' in Path(name).parts or name.endswith('.pyc'):
                continue
            target = destination / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(git('show', f'{commit}:{name}'))
    (destination / 'sources.json').write_text(json.dumps(revisions, indent=2), encoding='utf-8')
    print(json.dumps({'directory': str(destination), 'sources': revisions}, ensure_ascii=False, indent=2))
    return destination


if __name__ == '__main__':
    prepare()
