"""④ 설정. 상수는 이 파일에만 둔다 (명세서 3장). 경로·기준값은 환경 변수로 바꿀 수 있다 (명세서 12장)."""
from __future__ import annotations

import os
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]

try:                                    # ① 이 정한 특징 목록을 그대로 쓴다 (명세서 6-2)
    from training.features import FEATURES as _FEATURES
except Exception:                       # part4 브랜치만 단독으로 받았을 때
    _FEATURES = [f"E{i}" for i in range(1, 30)]

FEATURES: list[str] = list(_FEATURES)
REFERENCE_ROWS = 20_000                 # 기준 = train.csv 에서 시간 고르게 20,000건
RANDOM_STATE = 42
DRIFT_DAY = "drift"                     # 드리프트 배치의 day 값
DRIFT_TRANSFORM = {"E5": 3, "E22": 3, "E11": 0}   # day_06 → day_drift: E5·E22 ×3, E11 = 0
DRIFT_BASE_DAY = 6


def _text(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


def project_dir() -> Path:
    return Path(_text("PROJECT_DIR") or _ROOT)


def data_dir() -> Path:
    return Path(_text("DATA_DIR") or project_dir() / "data")


def reports_dir() -> Path:
    return Path(_text("REPORTS_DIR") or project_dir() / "reports")


def ops_db() -> Path:
    """운영 DB: OPS_DB(③) → DB_PATH(②) → <저장소>/db/ops.db (③ settings 와 같은 순서)."""
    raw = _text("OPS_DB") or _text("DB_PATH")
    return Path(raw) if raw else project_dir() / "db" / "ops.db"


def threshold() -> float:
    """판정 기준 drift_share ≥ 이 값. 1~10일차 실측 뒤 확정한다 (python -m monitoring.calibrate)."""
    try:
        return float(_text("DRIFT_SHARE_THRESHOLD", "0.25"))
    except ValueError:
        return 0.25
