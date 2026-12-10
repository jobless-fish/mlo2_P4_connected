"""데이터 드리프트 검사 (WBS 4.4). ③ drift_dag 가 부르는 진입점: run_drift(day, current_path) -> bool.

규칙 (팀 공통 명세서 10장):
- Evidently Report + DataDriftPreset, 특징 E1~E29
- 기준 = data/train.csv 에서 시간 고르게 20,000건(random_state=42), 비교 = 검사할 일차 파일
- 판정: drift_share ≥ DRIFT_SHARE_THRESHOLD (기본 0.25, 실측 뒤 확정 — monitoring.calibrate)
- 리포트 reports/drift_{day}.html, drift 표에 1행(ts, day, drift_share, detected, report_path, recall, pred_rate, true_rate)

명령줄:
    python -m monitoring.drift --day 5                 # data/day_05.csv
    python -m monitoring.drift --day drift             # data/day_drift.csv (없으면 먼저 make_drift_batch)
    python -m monitoring.drift --day 3 --file 경로.csv
"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import pandas as pd

from monitoring import settings as S
from monitoring.concept import concept_metrics
from monitoring.opsdb import connect, write_drift

log = logging.getLogger("monitoring.drift")
_REF_CACHE: dict[tuple[str, float], pd.DataFrame] = {}


def day_label(day) -> str:
    """5 → '5', '05' → '5', 'drift' → 'drift'. 그 밖은 ValueError."""
    s = str(day).strip().lower()
    if s == S.DRIFT_DAY:
        return s
    if s.isdigit() and 1 <= int(s) <= 99:
        return str(int(s))
    raise ValueError(f"day 는 1~10 의 정수 또는 'drift' 입니다: {day!r}")


def default_path(day) -> Path:
    d = day_label(day)
    name = "day_drift.csv" if d == S.DRIFT_DAY else f"day_{int(d):02d}.csv"
    return S.data_dir() / name


def _features(df: pd.DataFrame, where: str) -> pd.DataFrame:
    missing = [c for c in S.FEATURES if c not in df.columns]
    if missing:
        raise ValueError(f"{where}: 특징 열이 없습니다 {missing[:5]}{'…' if len(missing) > 5 else ''}")
    return df[S.FEATURES].apply(pd.to_numeric, errors="coerce").fillna(0)


def load_reference(train_path: Path | None = None, n: int = S.REFERENCE_ROWS) -> pd.DataFrame:
    """train.csv 에서 n건 무작위(random_state=42) 뽑아 시간(seq) 순으로 둔다. 같은 파일이면 다시 읽지 않는다."""
    p = Path(train_path or S.data_dir() / "train.csv")
    key = (str(p.resolve()), p.stat().st_mtime)
    if key not in _REF_CACHE:
        df = pd.read_csv(p)
        if len(df) > n:
            df = df.sample(n=n, random_state=S.RANDOM_STATE)
        if "seq" in df.columns:
            df = df.sort_values("seq", kind="stable")
        _REF_CACHE.clear()
        _REF_CACHE[key] = _features(df.reset_index(drop=True), p.name)
    return _REF_CACHE[key]


def drift_share(reference: pd.DataFrame, current: pd.DataFrame, report_path: Path | None = None) -> float:
    """Evidently DataDriftPreset 의 '드리프트 열 비율'(0~1). report_path 를 주면 HTML 리포트도 저장."""
    from evidently import Report
    from evidently.presets import DataDriftPreset

    snap = Report([DataDriftPreset()]).run(current_data=current, reference_data=reference)
    share = None
    for m in snap.dict().get("metrics", []):
        v = m.get("value")
        if "DriftedColumnsCount" in str(m.get("metric_name", "")) and isinstance(v, dict) and "share" in v:
            share = float(v["share"])
            break
    if share is None:
        raise RuntimeError("Evidently 결과에서 드리프트 열 비율(DriftedColumnsCount.share)을 찾지 못했습니다")
    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        snap.save_html(str(report_path))
    return share


def measure(day, current_path, train_path: Path | None = None, save_report: bool = True) -> dict:
    """기록 없이 재기만 한다: {'day', 'drift_share', 'detected', 'report_path', 'rows'}."""
    d = day_label(day)
    cur_path = Path(current_path)
    current = _features(pd.read_csv(cur_path), cur_path.name)
    if current.empty:
        raise ValueError(f"{cur_path.name}: 검사할 행이 없습니다")
    report = S.reports_dir() / f"drift_{d}.html" if save_report else None
    share = drift_share(load_reference(train_path), current, report)
    return {"day": d, "drift_share": share, "detected": share >= S.threshold(),
            "report_path": str(report) if report else None, "rows": len(current)}


def run_drift(day, current_path) -> bool:
    """③ 계약: 검사 → 리포트 저장 → drift 표 1행 기록 → 감지 여부(bool)."""
    r = measure(day, current_path)
    con = connect(S.ops_db())
    try:
        concept = concept_metrics(con, r["day"])
        write_drift(con, r["day"], r["drift_share"], r["detected"], r["report_path"], concept)
    finally:
        con.close()
    log.info("drift day=%s share=%.3f (기준 %.2f) detected=%s recall=%s", r["day"], r["drift_share"], S.threshold(),
             r["detected"], concept.get("recall"))
    return bool(r["detected"])


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="④ 데이터 드리프트 검사 (drift 표에 1행 기록)")
    ap.add_argument("--day", required=True, help="1~10 또는 drift")
    ap.add_argument("--file", help="검사할 CSV (기본 data/day_NN.csv · data/day_drift.csv)")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    path = Path(a.file) if a.file else default_path(a.day)
    if not path.exists():
        print(f"파일이 없습니다: {path}", file=sys.stderr)
        return 2
    detected = run_drift(a.day, path)
    print("감지" if detected else "정상")
    return 0


if __name__ == "__main__":
    sys.exit(main())
