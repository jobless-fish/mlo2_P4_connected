"""④ 설정. 상수는 이 파일에만 둔다 (명세서 3장). 경로·기준값은 환경 변수로 바꿀 수 있다 (명세서 12장).

환경 변수
  DRIFT_BASELINE_DIR      비교 기준을 둔 로컬 폴더. 비우면 MLflow 의 champion 버전에서 불러온다
  MLFLOW_TRACKING_URI, MODEL_NAME   MLflow 주소와 모델 이름 (① training.config 와 같은 이름)
  PROJECT_DIR, DATA_DIR, REPORTS_DIR, OPS_DB(→ DB_PATH)   경로
임계값은 비교 기준을 만들 때 함께 저장된다 (monitoring.baseline). MIN_THRESHOLD 를 바꾸면 기준도 다시 만들어야 한다.
"""
from __future__ import annotations

import os
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]

try:                                    # ① 이 정한 특징 목록을 그대로 쓴다 (명세서 6-2)
    from training.features import FEATURES as _FEATURES
except Exception:                       # part4 브랜치만 단독으로 받았을 때
    _FEATURES = [f"E{i}" for i in range(1, 30)]

FEATURES: list[str] = list(_FEATURES)
DRIFT_DAY = "drift"                     # 드리프트 배치의 day 값
CONFIRMED_EVENTS = ["E7", "E8", "E10", "E12", "E13", "E14", "E15", "E17", "E19", "E27"]   # 확정 패턴 (①)
READ_EVENTS = ["E2", "E3", "E4"]        # 읽기. 처음 보는 흐름을 가릴 때 조합에서 뺀다
EVENT_ITEMS = [e for e in FEATURES if e not in CONFIRMED_EVENTS]
FLOW_GROUPS = ["쓰기 멈춤", "복제·여분 삭제", "삭제 오류", "삭제 뒤 저장"]
JUDGED_ITEMS = FLOW_GROUPS              # 판정에 쓰는 항목. 나머지는 거리만 기록한다
MIN_EXCEEDED = 2                        # 판정 항목 가운데 이 개수 이상이 임계값을 넘으면 드리프트
FLOW_ALL = "흐름 전체"
FLOW_NEW = "처음 보는 흐름"
FLOW_NORMAL = "정상 흐름"
FLOW_ITEMS = [*FLOW_GROUPS, FLOW_ALL, FLOW_NEW]
REFERENCE_BLOCKS = 96_000               # train 앞부분 = 모델이 학습한 블록 = 비교 기준
VAL_BLOCKS = 24_000                     # train 뒷부분 = val. 임계값을 구하는 데 쓴다
CHAMPION_ALIAS = "champion"             # ① training.config 와 같은 별칭
BASELINE_ARTIFACT = "drift_baseline"    # MLflow 실행에 붙이는 폴더 이름
MIN_THRESHOLD = 0.01                    # 임계값의 최솟값. 기준과 val 의 거리가 이보다 작은 항목에 쓴다
DISTANCE_TOLERANCE = 1e-9               # 이보다 작은 거리 차이는 소수점 계산 오차로 보고 같다고 본다


def _text(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


def project_dir() -> Path:
    return Path(_text("PROJECT_DIR") or _ROOT)


def data_dir() -> Path:
    return Path(_text("DATA_DIR") or project_dir() / "data")


def traces_train_file() -> Path:
    """비교 기준을 만드는 학습 파일 (Event_traces 형태, 시간순)."""
    return data_dir() / "traces_split" / "train.csv"


def baseline_dir() -> Path | None:
    raw = _text("DRIFT_BASELINE_DIR")
    return Path(raw) if raw else None


def mlflow_uri() -> str:
    return _text("MLFLOW_TRACKING_URI")


def model_name() -> str:
    return _text("MODEL_NAME", "hdfs-anomaly")


def reports_dir() -> Path:
    return Path(_text("REPORTS_DIR") or project_dir() / "reports")


def ops_db() -> Path:
    """운영 DB: OPS_DB(③) → DB_PATH(②) → <저장소>/db/ops.db (③ settings 와 같은 순서)."""
    raw = _text("OPS_DB") or _text("DB_PATH")
    return Path(raw) if raw else project_dir() / "db" / "ops.db"
