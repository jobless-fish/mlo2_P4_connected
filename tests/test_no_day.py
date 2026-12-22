"""옛 일차(day) 구조가 다시 들어오지 않는지, 옛 자료를 안전하게 옮기는지."""
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from dev import check_no_day, retire_day_data  # noqa: E402
from streamer import send  # noqa: E402


def test_repo_has_no_day_structure():
    assert check_no_day.scan() == []


@pytest.mark.parametrize("line", [
    'path = data / f"day_{day:02d}.csv"', "python streamer/send.py --day 5", "run(until_day=3)",
    'payload = {"day": 1}', "  day           INTEGER,", "SELECT * FROM drift WHERE day=?", "WHERE day IS NULL",
])
def test_old_structure_is_found(line):
    assert check_no_day.scan_text("x.py", line)
    assert not check_no_day.scan_text("x.py", line + "  # day-ok")


@pytest.mark.parametrize("line", ["timedelta(days=1)", "KEEP_DAYS=7", "now.day()", 'x = {"batch": 1}', "today = 3"])
def test_normal_words_are_not_flagged(line):
    assert not check_no_day.scan_text("x.py", line)


def _db(path, col):
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as con, con:
        con.execute(f"CREATE TABLE predictions (block_id TEXT, {col} INTEGER)")
        con.execute("INSERT INTO predictions VALUES ('b1', 3)")


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    keep = ["data/batches/batch_01.csv", "data/occurrence_split/train.csv", "data/my_day_notes.csv", "db/readme.txt"]
    old = ["data/day_01.csv", "data/day_drift.csv", "data/send/day_02.csv"]
    for name in keep + old:
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(name, encoding="utf-8")
    _db(root / "db/ops.db", "day")
    _db(root / "db/new.db", "batch")
    (root / "db/broken.db").write_text("not sqlite", encoding="utf-8")
    return root, keep + ["db/new.db", "db/broken.db"], old + ["db/ops.db"]


def test_dry_run_moves_nothing(repo, capsys):
    root, keep, old = repo
    assert retire_day_data.main(["--root", str(root)]) == 0
    assert all((root / n).exists() for n in keep + old)
    assert "4개를" in capsys.readouterr().out


def test_apply_moves_only_old_data(repo, tmp_path):
    root, keep, old = repo
    dest = tmp_path / "old"
    assert retire_day_data.main(["--root", str(root), "--dest", str(dest), "--apply"]) == 0
    assert all((root / n).exists() for n in keep)
    assert not any((root / n).exists() for n in old)
    assert (dest / "data/send/day_02.csv").read_text(encoding="utf-8") == "data/send/day_02.csv"
    with closing(sqlite3.connect(dest / "db/ops.db")) as con:
        assert con.execute("SELECT day FROM predictions").fetchone() == (3,)
    assert retire_day_data.main(["--root", str(root), "--apply"]) == 0   # 다시 돌려도 안전


def test_apply_never_overwrites(repo, tmp_path):
    root, _, _ = repo
    dest = tmp_path / "old"
    (dest / "data").mkdir(parents=True)
    (dest / "data/day_01.csv").write_text("먼저 있던 것", encoding="utf-8")
    assert retire_day_data.main(["--root", str(root), "--dest", str(dest), "--apply"]) == 1
    assert (dest / "data/day_01.csv").read_text(encoding="utf-8") == "먼저 있던 것"
    assert (root / "data/day_01.csv").exists()


def test_sender_refuses_day_file(tmp_path):
    p = tmp_path / "day_05.csv"
    p.write_text("block_id\nb1\n", encoding="utf-8")
    with pytest.raises(SystemExit, match="옛 일차 파일"):
        send.load_rows(p, None)
