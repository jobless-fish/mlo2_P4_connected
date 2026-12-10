"""특징·정답 규칙. ② API, ④ 드리프트도 이 파일을 import 해서 같은 열을 쓴다.

    from training.features import FEATURES      # ["E1", ..., "E29"]
"""
from __future__ import annotations

from collections.abc import Iterable

import pandas as pd

from training import config as C

FEATURES: list[str] = C.FEATURES
FEATURE_COLUMNS = FEATURES          # 이전 이름 (호환용)


def assert_no_leakage(columns: Iterable[str]) -> None:
    """특징 목록에 정답·식별자·누수 열이 섞이면 ValueError."""
    leaked = set(columns) & C.FORBIDDEN_FEATURES
    if leaked:
        raise ValueError(f"특징에 사용할 수 없는 열이 있습니다: {sorted(leaked)}")


def load_split(path) -> pd.DataFrame:
    """train.csv / day_XX.csv 를 읽는다. seq(시간 순서)로 정렬해 돌려준다."""
    df = pd.read_csv(path)
    if C.SEQ_COLUMN in df:
        df = df.sort_values(C.SEQ_COLUMN, kind="stable").reset_index(drop=True)
    return df


def to_xy(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    """(X: E1~E29 int64, y: label int64)."""
    assert_no_leakage(FEATURES)
    return df[FEATURES].astype("int64"), df[C.LABEL_COLUMN].astype("int64")


def time_split(df: pd.DataFrame, valid_ratio: float = C.VALID_RATIO):
    """시간순 학습/검증 분할 (섞지 않음)."""
    cut = int(len(df) * (1 - valid_ratio))
    return df.iloc[:cut], df.iloc[cut:]
