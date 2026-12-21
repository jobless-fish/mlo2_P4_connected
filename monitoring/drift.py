"""데이터 드리프트 검사. ③ drift_dag 가 부르는 진입점: run_drift(day, current_path) -> bool.

- 입력: Event_traces 형태의 CSV (monitoring.blocks). 확정 패턴이 있는 블록은 뺀다.
  파일을 주지 않으면 그 일차(= 배치 번호)의 배치 파일을 읽는다 (monitoring.batches)
- 기준: champion 이 학습한 블록 (monitoring.baseline)
- 항목: 이벤트별 횟수 분포와 이벤트 묶음 분포. 항목마다 Jensen-Shannon 거리를 잰다 (monitoring.distance)
- 판정: 주요 이벤트 묶음 4개 가운데 2개 이상의 거리가 임계값을 넘으면 드리프트 (settings.JUDGED_ITEMS, MIN_EXCEEDED)
  임계값은 기준에 저장된 항목별 값을 쓴다. 나머지 항목은 임계값 없이 거리만 기록한다
- drift_share = 임계값을 넘은 항목 수 ÷ 임계값이 있는 항목 수
- 기록: drift 표 1행, drift_items 표에 항목마다 1행 (같은 ts·day), reports/drift_{day}.html
  같은 일차를 다시 검사하면 리포트 파일을 덮어쓴다
정답(Label·Type)은 판정에 쓰지 않는다. drift 표의 recall·pred_rate·true_rate 는 따로 계산해 참고로 남긴다.

명령줄:
    python -m monitoring.drift --day 2                 # data/batches/batch_02.csv
    python -m monitoring.drift --day 3 --file 경로.csv
"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import pandas as pd

from monitoring import baseline as B
from monitoring import batches
from monitoring import settings as S
from monitoring.blocks import block_table, exclude_confirmed, parse_events, read_traces
from monitoring.concept import concept_metrics
from monitoring.distance import distances, exceeds
from monitoring.opsdb import connect, write_drift

log = logging.getLogger("monitoring.drift")


def day_label(day) -> str:
    """5 → '5', '05' → '5', 'drift' → 'drift'. 그 밖은 ValueError."""
    s = str(day).strip().lower()
    if s == S.DRIFT_DAY:
        return s
    if s.isdigit() and 1 <= int(s) <= 99:
        return str(int(s))
    raise ValueError(f"day 는 1~99 의 정수 또는 'drift' 입니다: {day!r}")


def default_path(day) -> Path:
    """일차의 배치 파일. 2 → data/batches/batch_02.csv, drift → data/batches/batch_drift.csv."""
    d = day_label(day)
    return batches.drift_file() if d == S.DRIFT_DAY else batches.batch_file(int(d))


def _value(table: pd.DataFrame, name: str) -> float | None:
    """항목의 대표 값: 이벤트는 블록당 평균 횟수, 묶음은 비율(%), 흐름 전체는 None."""
    if name == S.FLOW_ALL:
        return None
    mean = float(table[name].mean())
    return mean if name in S.EVENT_ITEMS else mean * 100


def judge(reference: pd.DataFrame, current: pd.DataFrame, distance: dict[str, float],
          thresholds: dict[str, float | None]) -> list[dict]:
    """항목별 결과 목록. exceeded 는 1/0 이고 임계값이 없으면 None."""
    items = []
    for name in [*S.FLOW_ITEMS, *S.EVENT_ITEMS]:
        d, t = distance[name], thresholds[name]
        items.append({"kind": "event" if name in S.EVENT_ITEMS else "flow", "name": name,
                      "ref_value": _value(reference, name), "cur_value": _value(current, name),
                      "distance": d, "threshold": t, "exceeded": None if t is None else int(exceeds(d, t))})
    return items


def measure(day, current_path=None, base: B.Baseline | None = None, save_report: bool = True) -> dict:
    """DB 에 쓰지 않고 재기만 한다: {'day', 'drift_share', 'detected', 'report_path', 'rows', 'drifted_cols', 'items', …}."""
    d = day_label(day)
    events = exclude_confirmed(parse_events(read_traces(current_path or default_path(d))))
    base = base or B.load_current()
    current = block_table(events, base.known)
    report = S.reports_dir() / f"drift_{d}.html" if save_report else None
    items = judge(base.table, current, distances(base.table, current, base.thresholds, report), base.thresholds)
    judged = [i for i in items if i["exceeded"] is not None]
    if not judged:
        raise ValueError("임계값이 있는 항목이 없어 판정할 수 없습니다. 드리프트 기준을 확인하세요")
    over = [i["name"] for i in judged if i["exceeded"]]
    return {"day": d, "drift_share": len(over) / len(judged), "detected": len(over) >= S.MIN_EXCEEDED,
            "report_path": str(report) if report else None, "rows": len(current), "drifted_cols": over,
            "items": items, "model_version": base.model_version}


def run_drift(day, current_path=None) -> bool:
    """③ 계약: 검사 → 리포트 저장 → drift·drift_items 표 기록 → 감지 여부(bool). current_path 가 None 이면 배치 파일."""
    r = measure(day, current_path)
    con = connect(S.ops_db())
    try:
        write_drift(con, r["day"], r["drift_share"], r["detected"], r["report_path"],
                    concept_metrics(con, r["day"]), items=r["items"])
    finally:
        con.close()
    log.info("drift day=%s 블록=%d 기준=v%s share=%.3f detected=%s 넘은 항목=%s", r["day"], r["rows"],
             r["model_version"], r["drift_share"], r["detected"], ", ".join(r["drifted_cols"]) or "없음")
    return r["detected"]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="④ 데이터 드리프트 검사 (drift·drift_items 표에 기록)")
    ap.add_argument("--day", required=True, help="1~99 또는 drift")
    ap.add_argument("--file", help="검사할 CSV (기본 data/batches/batch_NN.csv · batch_drift.csv)")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    path = Path(a.file) if a.file else default_path(a.day)
    if not path.exists():
        print(f"파일이 없습니다: {path}", file=sys.stderr)
        return 2
    print("감지" if run_drift(a.day, path) else "정상")
    return 0


if __name__ == "__main__":
    sys.exit(main())
