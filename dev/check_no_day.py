"""옛 일차(day) 구조가 코드에 다시 들어왔는지 검사한다 (표준 라이브러리만 사용).

    python dev/check_no_day.py        # 있으면 자리를 알려 주고 종료 코드 1

12/22 에 배치 1~4 구조로 바꿨다(PR #54). 옛 브랜치를 합치다가 day 가 섞여 들어오는 것을 막는다.
옛 DB·옛 자료를 알아보고 거절하는 코드처럼 day 라는 이름이 꼭 필요한 줄은 ALLOWED 에 적거나 줄 끝에 `day-ok` 를 적는다.
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SUFFIXES = {".py", ".sh", ".yml", ".yaml", ".example", ".sql", ".bat", ".ps1", ".js", ".html"}
SKIP = ("docs/", "dev/check_no_day.py", "dev/retire_day_data.py", "tests/test_no_day.py")
PATTERNS = {
    "day 파일": re.compile(r"day_(\d|\{|\*|%|XX|drift)"),
    "--day 옵션": re.compile(r"--day\b"),
    "until_day": re.compile(r"\buntil_day\b"),
    "day 칸·필드": re.compile(r"""["']day["']|\bday\s+(INTEGER|TEXT)\b|\bday\s*(=|IS|IN)\s*(\?|NULL|NOT|\()|\.day\b(?!\s*\()"""),
}
ALLOW = "day-ok"
ALLOWED = {   # 옛 DB·옛 등록 자료를 거절하는 코드와 그 시험 (파일 → 그 줄에 있는 글)
    "api/db.py": ('if "day" in [r[1]',),
    "dashboard/ops_schema.py": ("if 'day' in [row[1]",),
    "dashboard/storage.py": ("if 'day' in json.loads(metadata['mapping'])",),
    "dashboard/test_shared_contracts.py": ("CREATE TABLE labels (block_id TEXT, day INTEGER)", "json_set(mapping, '$.day', 'day')"),
    "tests/test_api.py": ("CREATE TABLE predictions (ts TEXT, block_id TEXT, day INTEGER)", "CREATE TABLE drift (ts TEXT, day TEXT)"),
}


def scan_text(name: str, text: str) -> list[str]:
    out = []
    for no, line in enumerate(text.splitlines(), 1):
        if ALLOW in line or any(a in line for a in ALLOWED.get(name, ())):
            continue
        hit = [k for k, p in PATTERNS.items() if p.search(line)]
        if hit:
            out.append(f"{name}:{no}: [{', '.join(hit)}] {line.strip()[:120]}")
    return out


def scan(root: Path = ROOT) -> list[str]:
    names = subprocess.run(["git", "-c", "core.quotepath=off", "ls-files"], cwd=root, capture_output=True,
                           text=True, encoding="utf-8", check=True).stdout.splitlines()
    out = []
    for name in names:
        path = root / name
        if path.suffix in SUFFIXES and not name.startswith(SKIP) and path.exists():
            out += scan_text(name, path.read_text(encoding="utf-8", errors="replace"))
    return out


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    found = scan()
    if not found:
        print("day 구조 없음: 배치 구조만 쓰고 있습니다")
        return 0
    print(f"옛 일차(day) 구조가 {len(found)}곳에 있습니다. batch 로 바꿔 주세요 (배치 번호 1~4).")
    print("\n".join(found))
    return 1


if __name__ == "__main__":
    sys.exit(main())
