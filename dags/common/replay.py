"""24시간 재생 — k3s CronJob 이 매시 정각 부른다: 지금 칸(slot)의 일차 파일 한 조각을 ② 송신기로 천천히 보낸다.

    python dags/common/replay.py            # 이번 칸 보내기 (CronJob)
    python dags/common/replay.py --plan     # 보내지 않고 이번 칸·다음 칸 계획만 JSON 으로

칸 정하기 (서버 시계만 보고 정하므로 다시 돌려도 같은 칸, 상태를 따로 기억하지 않는다)
- 칸 번호 n = 지금(초) // REPLAY_SLOT_SEC(3600). 순서 REPLAY_ITEMS("1-10,drift") 에서 n % 11 번째를 보낸다.
- 한 칸에 REPLAY_SLOT_SEC × REPLAY_RATE × REPLAY_FILL 건 (기본 3600 × 0.2 × 0.9 = 648건, 5초에 1건, 54분).
- 바퀴(n // 11)마다 일차 파일의 다음 조각을 보낸다 → 같은 블록이 보관 기간(7일) 안에 거의 다시 나오지 않는다.

보내기는 ② streamer/send.py 를 그대로 부른다 (② 코드를 고치지 않는다).
- 일차: 조각을 임시 폴더의 day_05.csv 로 만들어 --data-dir 임시폴더 --day 5 → predictions.day = 5
- 변형 배치(drift): 조각을 --file 로 → day 없이(NULL) 저장 → ③ 이 "drift" 일차로 드리프트 검사 (④ 와 같은 약속)
- 정답은 REPLAY_LABEL_DELAY_SEC 초 늦게 labels 에 (지연 도착 정답)

지금 칸은 reports/replay/state.json 에도 적는다 (⑤ 대시보드·D1 요약이 "지금 몇 일차·다음 변형 배치" 를 보여 줄 때 쓴다).
"""
from __future__ import annotations

import csv
import json
import logging
import os
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

if __package__ in (None, ""):  # 파일을 직접 실행할 때
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import checks  # noqa: E402
from common import settings as cfg  # noqa: E402

log = logging.getLogger("hdfs.replay")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def source_file(item: str, s: cfg.Settings | None = None) -> Path:
    """칸 이름 → 원본 파일. 5 → data/day_05.csv, drift → data/day_drift.csv."""
    s = s or cfg.S
    return checks.day_file(s.data_dir, item)


def count_rows(path: Path) -> int:
    """머리줄을 뺀 줄 수 (파일이 없으면 0)."""
    if not path.exists():
        return 0
    with path.open(newline="", encoding="utf-8-sig") as f:
        return max(sum(1 for _ in csv.reader(f)) - 1, 0)


def plan(now: datetime | None = None, s: cfg.Settings | None = None, rows_of=None) -> dict:
    """지금 칸과 다음 칸들. rows_of(파일) 은 시험에서 바꿔 끼운다."""
    s = s or cfg.S
    now = now or utcnow()
    rows_of = rows_of or count_rows
    slot = int(s.replay_slot.total_seconds())
    items = s.replay_items
    n = int(now.timestamp()) // slot
    item, cycle = items[n % len(items)], n // len(items)
    src = source_file(item, s)
    total = rows_of(src)
    count = min(s.replay_rows, total) if total else 0
    offset = (cycle * s.replay_rows) % total if total else 0
    start = datetime.fromtimestamp(n * slot, timezone.utc)
    upcoming = [{"item": items[(n + k) % len(items)], "start": _iso(start + timedelta(seconds=slot * k))}
                for k in range(1, 4)]
    drift_at = None
    noday = s.noday_as or "drift"
    for k in range(1, len(items) + 1):
        if items[(n + k) % len(items)] == noday:
            drift_at = _iso(start + timedelta(seconds=slot * k))
            break
    return {"slot": n, "item": item, "label": checks.day_label(item), "cycle": cycle,
            "slot_start": _iso(start), "slot_end": _iso(start + timedelta(seconds=slot)),
            "source": str(src), "source_rows": total, "offset": offset, "rows": count,
            "rate": s.replay_rate, "upcoming": upcoming, "next_drift_at": drift_at}


def cut(src: Path, dst: Path, offset: int, count: int) -> int:
    """src 의 offset 번째 줄부터 count 줄(끝에 닿으면 처음으로 돌아가며)을 dst 에 머리줄과 함께 쓴다."""
    with src.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        header = next(reader)
        rows = list(reader)
    if not rows or count <= 0:
        raise ValueError(f"보낼 줄이 없습니다: {src}")
    picked = [rows[(offset + i) % len(rows)] for i in range(min(count, len(rows)))]
    dst.parent.mkdir(parents=True, exist_ok=True)
    with dst.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(picked)
    return len(picked)


def state_path(s: cfg.Settings | None = None) -> Path:
    s = s or cfg.S
    return s.project_dir / "reports" / "replay" / "state.json"


def write_state(info: dict, s: cfg.Settings | None = None) -> None:
    path = state_path(s)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(info, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)   # 읽는 쪽이 반쯤 쓴 파일을 보지 않게


def sender_command(p: dict, folder: Path, s: cfg.Settings | None = None) -> tuple[list[str], Path]:
    """② 송신기 명령과 조각 파일 경로. 일차는 --day 로(day 기록), 변형 배치는 --file 로(day 없이)."""
    s = s or cfg.S
    send = s.project_dir / "streamer" / "send.py"
    item = p["item"]
    if item.isdigit():
        piece = folder / f"day_{int(item):02d}.csv"
        where = ["--data-dir", str(folder), "--day", str(int(item))]
    else:
        piece = folder / f"replay_{item}.csv"
        where = ["--file", str(piece)]
    cmd = [sys.executable, str(send), *where, "--rate", f"{s.replay_rate:g}", "--api", s.api_url,
           "--label-delay", f"{s.replay_label_delay:g}"]
    return cmd, piece


def run(now: datetime | None = None, s: cfg.Settings | None = None) -> dict:
    """이번 칸 보내기. 송신기 출력은 그대로 흘려보낸다 (kubectl logs 로 본다)."""
    s = s or cfg.S
    p = plan(now, s)
    send = s.project_dir / "streamer" / "send.py"
    if not send.exists():
        raise FileNotFoundError(f"② 송신기가 없습니다: {send} (저장소 폴더가 /opt/project 로 붙었는지 확인)")
    if not p["rows"]:
        raise FileNotFoundError(f"보낼 파일이 없거나 비었습니다: {p['source']} (① split 결과·④ 변형 배치 확인)")
    env = {**os.environ, "OPS_DB": str(s.ops_db), "DB_PATH": str(s.ops_db)}
    with tempfile.TemporaryDirectory(prefix="replay_") as tmp:
        cmd, piece = sender_command(p, Path(tmp), s)
        cut(Path(p["source"]), piece, p["offset"], p["rows"])
        write_state({**p, "status": "sending", "started": _iso(utcnow())}, s)
        log.info("%s 칸: %s %d건(%d번째 줄부터)을 초당 %g건으로 보냅니다", p["slot_start"], p["label"], p["rows"],
                 p["offset"], s.replay_rate)
        r = subprocess.run(cmd, cwd=str(s.project_dir), env=env)
    out = {**p, "status": "done" if r.returncode == 0 else "failed", "returncode": r.returncode,
           "finished": _iso(utcnow())}
    write_state(out, s)
    return out


def main(argv: list[str] | None = None) -> int:
    import argparse

    os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
    logging.basicConfig(level=logging.INFO, format=cfg.LOG_FORMAT)
    ap = argparse.ArgumentParser(description="24시간 재생: 이번 칸의 일차 조각을 ② 송신기로 보낸다 (k3s CronJob)")
    ap.add_argument("--plan", action="store_true", help="보내지 않고 계획만 JSON 으로")
    a = ap.parse_args(argv)
    out = plan() if a.plan else run()
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if a.plan or out.get("returncode") == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
