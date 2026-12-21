"""[이상] 알림 수 모의 계산 (피드백 1: 장애가 몰린 5일차의 첫 알림 지연과 최종 알림 수).

일차 파일 한 개를 운영 속도(기본 0.2건/초)로 들어온다고 보고, monitor_dag 와 **같은 판단 코드**
(checks.decide_alert · checks.incident)로 감시 주기마다 알림을 정한다. Airflow·API 없이 돈다.

    python dags/common/alertsim.py data/day_05.csv                       # 방식 여러 개 비교 (표)
    python dags/common/alertsim.py data/day_0*.csv --only 24h --markdown # 24시간 모드 설정으로 일차별

판정 열은 --column (기본 label: 정답. ① 운영 평가에서 기준값 0.4 모델 판정과 알림 창 수가 같았다).
'장애 시작' 은 ① 운영 평가와 같은 정의: 600블록 창 안에서 처음으로 이상 ≥ 10건·비율 ≥ 4% 를 채운 블록의 도착 시각.
쿨다운은 모의 시각으로 잰다 (운영의 notify 는 실제 시계 — 운영에서는 둘이 같다).
"""
from __future__ import annotations

import argparse
import csv
import dataclasses
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import checks  # noqa: E402
from common import settings as cfg  # noqa: E402
from common.opsdb import Bucket, as_bool  # noqa: E402

T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
DAY = timedelta(hours=24)

# (이름, 감시 주기, 판정 창, 쿨다운, 묶음 간격, 지속 알림 간격) — 초
VARIANTS = {
    "now":    ("지금 24시간 모드 (1분 창, 쿨다운 30분)",            60, 60, 1800, 0, 0),
    "50m":    ("50분(600블록) 창마다 판정, 억제 없음 (① 평가 방식)", 3000, 3000, 0, 0, 0),
    "cd30":   ("감시 1분 · 최근 50분 창 · 쿨다운 30분",            60, 3000, 1800, 0, 0),
    "cd120":  ("감시 1분 · 최근 50분 창 · 쿨다운 2시간",           60, 3000, 7200, 0, 0),
    "group":  ("감시 1분 · 최근 50분 창 · 묶음 (지속 알림 없음)",   60, 3000, 1800, 1800, 0),
    "24h":    ("감시 1분 · 최근 50분 창 · 묶음 + 4시간마다 지속 알림 (새 24시간 모드)", 60, 3000, 1800, 1800, 14400),
}


def read_flags(path: Path, column: str) -> list[bool]:
    with path.open(newline="", encoding="utf-8") as f:
        rows = csv.DictReader(f)
        if column not in (rows.fieldnames or []):
            raise SystemExit(f"{path}: '{column}' 열이 없습니다 (있는 열: {', '.join(rows.fieldnames or [])})")
        return [bool(as_bool(r[column])) for r in rows]


def incident_start(flags: list[bool], step: float, window: int = 600, s=None) -> list[float]:
    """① 정의의 장애 시작들. 600블록 창 전체가 조건(이상 ≥ 10건·비율 ≥ 4%)을 채우면 알림 창이고
    (① 의 '알림 창 수'), 그 창 안에서 처음부터 세어 조건을 처음 채운 블록의 도착 초가 시작이다.
    바로 앞 창도 알림 창이면 같은 장애로 본다."""
    s = s or cfg.S
    out, prev = [], False
    for a in range(0, len(flags), window):
        seg = flags[a:a + window]
        n = k = 0
        met = None
        for i, x in enumerate(seg):
            n, k = n + 1, k + int(x)
            if met is None and k >= s.alert_min and k / n >= s.alert_rate:
                met = (a + i) * step
        total = sum(seg)
        if not (seg and total >= s.alert_min and total / len(seg) >= s.alert_rate):
            met = None
        if met is not None and not prev:
            out.append(met)
        prev = met is not None
    return out


def simulate(flags: list[bool], rate: float, every: int, window: int, cooldown: int, gap: int, remind: int,
             base=None) -> dict:
    s = dataclasses.replace(base or cfg.S, monitor_every=timedelta(seconds=every),
                            alert_window=timedelta(seconds=window), alert_cooldown=timedelta(seconds=cooldown),
                            alert_group_gap=timedelta(seconds=gap), alert_remind=timedelta(seconds=remind))
    step = 1 / rate
    pref = [0]
    for x in flags:
        pref.append(pref[-1] + int(x))
    end_all = len(flags) * step
    met: list[tuple[datetime, datetime | None]] = []
    sent: list[tuple[float, str]] = []
    last_sent = None
    t = every
    while t <= end_all + every:
        a = max(0, int((t - window) // step + (1 if (t - window) % step else 0))) if t > window else 0
        b = min(len(flags), int((t - 1e-9) // step) + 1)   # 도착 시각 < t 인 블록
        now = T0 + timedelta(seconds=t)
        bucket = Bucket(now - s.alert_window, now, b - a, pref[b] - pref[a])
        if checks.decide_alert(bucket, s):
            inc = checks.incident(met, now, s)
            go = inc["state"] in ("new", "remind")
            if inc["state"] == "new" and cooldown and last_sent is not None and t - last_sent < cooldown:
                go = False
            if go:
                sent.append((t, inc["state"]))
                last_sent = t
            met.append((now, now if go else None))
        t += every
    return {"sent": sent, "met": [(m - T0).total_seconds() for m, _ in met], "end": end_all, "step": step}


def report(flags: list[bool], rate: float, keys: list[str]) -> list[dict]:
    step = 1 / rate
    starts = incident_start(flags, step)
    out = []
    for key in keys:
        name, *args = VARIANTS[key]
        r = simulate(flags, rate, *args)
        sent, hours = r["sent"], r["end"] / 3600
        # 첫 알림 지연 = 그날 첫 알림 − ① 정의 첫 장애 시작 (음수면 50분 창이 ① 창보다 먼저 잡음)
        first = (sent[0][0] - starts[0]) / 60 if sent and starts else None
        # 장애마다 시작 뒤 50분 안에 알림 조건을 채웠는지 (묶음으로 안 보낸 감시도 감지로 센다)
        caught = sum(1 for st in starts if any(st <= m <= st + 3000 for m in r["met"]))
        times = [0.0] + [t for t, _ in sent] + [r["end"]]
        silent = max(b - a for a, b in zip(times, times[1:])) / 3600 if sent else hours
        out.append({
            "key": key, "name": name, "alerts": len(sent), "per24": round(len(sent) * 24 / hours, 1),
            "new": sum(1 for _, k in sent if k == "new"), "remind": sum(1 for _, k in sent if k == "remind"),
            "incidents": len(starts), "caught": caught,
            "first_delay_min": None if first is None else round(first, 1),
            "longest_silent_h": round(silent, 1), "hours": round(hours, 1),
        })
    return out


def markdown(rows: list[dict], label: str, budget: float) -> str:
    lines = [f"**{label}**", "",
             "| 방식 | 알림 | 24시간 환산 | 예산(12) | 새 장애 · 지속 | 첫 장애 시작 → 첫 알림 | 장애 감지 (50분 안) "
             "| 가장 긴 무알림 |",
             "| --- | --- | --- | --- | --- | --- | --- | --- |"]
    for r in rows:
        first = "알림 없음" if r["first_delay_min"] is None else f"{r['first_delay_min']}분"
        lines.append(f"| {r['name']} | {r['alerts']} | {r['per24']} | {'안' if r['per24'] <= budget else '**넘음**'} "
                     f"| {r['new']} · {r['remind']} | {first} | {r['caught']}/{r['incidents']} "
                     f"| {r['longest_silent_h']}시간 |")
    return "\n".join(lines)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("files", nargs="+", type=Path)
    p.add_argument("--column", default="label")
    p.add_argument("--rate", type=float, default=0.2, help="초당 블록 (운영 0.2)")
    p.add_argument("--only", default=",".join(VARIANTS), help="비교할 방식: " + ",".join(VARIANTS))
    p.add_argument("--budget", type=float, default=12)
    p.add_argument("--markdown", action="store_true")
    a = p.parse_args(argv)
    keys = [k.strip() for k in a.only.split(",") if k.strip()]
    for f in a.files:
        flags = read_flags(f, a.column)
        rows = report(flags, a.rate, keys)
        label = f"{f.name} · {len(flags):,}블록 · {rows[0]['hours']}시간 (초당 {a.rate}건) · ① 정의 장애 시작 {rows[0]['incidents']}번"
        if a.markdown:
            print(markdown(rows, label, a.budget) + "\n")
        else:
            print(label)
            for r in rows:
                print("  ", r)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
