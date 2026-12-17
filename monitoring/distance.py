"""두 블록별 값 표의 항목별 거리. Evidently 의 Jensen-Shannon 거리를 쓴다 (같으면 0, 최대 약 0.83).

값은 모두 글자열로 바꿔 범주형으로 비교한다. 그래야 이벤트 횟수도 구간으로 묶지 않고 값 하나하나의 비율을 비교한다.

HTML 리포트의 표시는 판정(monitoring.drift)과 맞춘다.
- 항목별 임계값에 계산 오차(DISTANCE_TOLERANCE)를 더해 넘긴다. Evidently 는 "이상"으로 판정하므로 "초과"와 같아진다
- 임계값이 없는 항목은 거리의 최댓값보다 큰 REPORT_NEVER 를 넘겨 드리프트로 표시되지 않게 한다
- 임계값을 넘은 항목이 MIN_EXCEEDED 개 이상이면 데이터 전체를 드리프트로 표시한다
"""
from __future__ import annotations

import math
from pathlib import Path

import pandas as pd

from monitoring import settings as S

REPORT_NEVER = 1.0


def exceeds(distance: float, threshold: float) -> bool:
    """거리가 임계값을 넘었는가. 같은 분포라도 계산 순서에 따라 생기는 아주 작은 오차는 넘은 것으로 보지 않는다."""
    return distance > threshold + S.DISTANCE_TOLERANCE


def distances(reference: pd.DataFrame, current: pd.DataFrame, thresholds: dict[str, float | None] | None = None,
              report_path: Path | None = None) -> dict[str, float]:
    """{항목: 거리}. report_path 를 주면 HTML 리포트도 저장한다."""
    from evidently import DataDefinition, Dataset, Report
    from evidently.presets import DataDriftPreset

    columns = list(reference.columns)
    limits = {c: (thresholds or {}).get(c) for c in columns}
    definition = DataDefinition(categorical_columns=columns)
    preset = DataDriftPreset(
        columns=columns, method="jensenshannon", drift_share=S.MIN_EXCEEDED / len(columns),
        per_column_threshold={c: REPORT_NEVER if t is None else t + S.DISTANCE_TOLERANCE for c, t in limits.items()})
    snap = Report([preset]).run(
        current_data=Dataset.from_pandas(current[columns].astype(str), data_definition=definition),
        reference_data=Dataset.from_pandas(reference.astype(str), data_definition=definition))

    found = {}
    for m in snap.dict().get("metrics", []):
        cfg = m.get("config") or {}
        if "ValueDrift" in str(cfg.get("type") or "") and cfg.get("column") in limits:
            found[cfg["column"]] = float(m["value"])
    missing = [c for c in columns if not math.isfinite(found.get(c, math.nan))]
    if missing:
        raise RuntimeError(f"Evidently 결과에서 거리를 찾지 못한 항목이 있습니다: {missing}")
    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        snap.save_html(str(report_path))
    return {c: found[c] for c in columns}
