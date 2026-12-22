"""내 PC 에 남은 옛 일차(day) 자료를 저장소 밖으로 옮긴다. 지우지 않는다 (표준 라이브러리만 사용).

    python dev/retire_day_data.py            # 무엇을 옮길지 보기만
    python dev/retire_day_data.py --apply    # 실제로 옮기기 (API·Airflow·대시보드를 먼저 끈다)

옮기는 것
- data/ 아래의 day_*.csv (day_01~10.csv, day_drift.csv, 송신용 사본)
- db/ 의 DB 중 표에 day 칸이 있는 것과 그 -wal·-shm 파일
data/batches 의 배치 파일과 배치 구조 DB 는 건드리지 않는다. 기본으로 옮기는 곳은 저장소 옆 old_day_data_<시각>/ 이다.
"""
from __future__ import annotations

import argparse
import re
import shutil
import sqlite3
import sys
from contextlib import closing
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAY_FILE = re.compile(r"day_(\d{1,2}|drift)\.csv")
TABLES = ("predictions", "labels", "quarantine", "drift", "drift_items")


def is_day_db(path: Path) -> bool:
    try:
        with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=5)) as con:
            return any("day" in [r[1] for r in con.execute(f"PRAGMA table_info({t})")] for t in TABLES)
    except sqlite3.DatabaseError:   # SQLite 파일이 아니거나 열 수 없으면 건드리지 않는다
        return False


def find(root: Path) -> list[Path]:
    out = [p for p in sorted((root / "data").rglob("day_*.csv")) if DAY_FILE.fullmatch(p.name)]
    for db in sorted((root / "db").glob("*.db")):
        if is_day_db(db):
            out += [p for p in (db, Path(f"{db}-wal"), Path(f"{db}-shm")) if p.exists()]
    return out


def move(root: Path, files: list[Path], dest: Path) -> None:
    for p in files:
        if not p.exists():   # 마지막 연결이 닫히며 -wal·-shm 이 스스로 없어진 경우
            continue
        target = dest / p.relative_to(root)
        if target.exists():
            raise FileExistsError(f"이미 있는 파일이라 덮어쓰지 않습니다: {target}")
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(p, target)


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description="옛 일차(day) 자료를 저장소 밖으로 옮긴다 (지우지 않음)")
    ap.add_argument("--apply", action="store_true", help="실제로 옮긴다. 없으면 보기만")
    ap.add_argument("--dest", type=Path, help="옮길 폴더 (기본: 저장소 옆 old_day_data_<시각>)")
    ap.add_argument("--root", type=Path, default=ROOT, help=argparse.SUPPRESS)
    a = ap.parse_args(argv)
    root = a.root.resolve()
    files = find(root)
    if not files:
        print("옮길 옛 일차(day) 자료가 없습니다")
        return 0
    dest = (a.dest or root.parent / f"old_day_data_{datetime.now():%Y%m%d_%H%M%S}").resolve()
    for p in files:
        print(f"  {p.relative_to(root)}  ({p.stat().st_size / 1e6:.1f}MB)")
    if not a.apply:
        print(f"{len(files)}개를 {dest} 로 옮길 수 있습니다. 서비스를 끄고 --apply 를 붙여 다시 실행하세요")
        return 0
    try:
        move(root, files, dest)
    except OSError as e:
        print(f"옮기지 못했습니다: {e}\nAPI·Airflow·대시보드와 자동 재생을 끈 뒤 다시 실행하세요")
        return 1
    print(f"옮겼습니다 → {dest}\n서비스를 켜면 배치 구조의 새 DB 가 만들어집니다")
    return 0


if __name__ == "__main__":
    sys.exit(main())
