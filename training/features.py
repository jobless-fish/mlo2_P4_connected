"""특징·정답 규칙. ② API, ④ 드리프트도 이 파일을 import 해서 같은 열을 쓴다.

    from training.features import FEATURES      # ["E1", ..., "E29"]
"""
from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path

import pandas as pd

from training import config as C

FEATURES: list[str] = C.FEATURES


def assert_no_leakage(columns: Iterable[str]) -> None:
    """특징 목록에 정답·식별자·누수 열이 섞이면 ValueError."""
    leaked = set(columns) & C.FORBIDDEN_FEATURES
    if leaked:
        raise ValueError(f"특징에 사용할 수 없는 열이 있습니다: {sorted(leaked)}")


def to_team_columns(raw: pd.DataFrame, seq_start: int = 0) -> pd.DataFrame:
    """원본 열(BlockId, Label=Success/Fail, Type) → 팀 열(block_id, seq, label=0/1). Type(정답 누수)은 뺀다.

    seq 는 원본 행 번호(= 시간 순서). 분할 파일이면 seq_start 에 그 파일의 첫 원본 행 번호를 준다.
    """
    df = raw.drop(columns=[C.RAW_TYPE_COLUMN], errors="ignore").rename(columns={C.RAW_ID_COLUMN: C.ID_COLUMN})
    if C.RAW_LABEL_COLUMN in df:
        label = df.pop(C.RAW_LABEL_COLUMN)
        if label.isna().any():
            raise ValueError(f"{C.RAW_LABEL_COLUMN} 열에 빈 값이 있습니다")
        df[C.LABEL_COLUMN] = (label == C.RAW_ANOMALY_VALUE).astype("int8")
    if C.SEQ_COLUMN not in df:
        df.insert(1, C.SEQ_COLUMN, range(seq_start, seq_start + len(df)))
    return df


def _split_row_start(path: Path) -> int:
    """split_summary.json 이 옆에 있으면 이 파일의 첫 원본 행 번호 (test.csv 는 TRAIN_BLOCKS)."""
    summary = path.parent / C.SPLIT_SUMMARY_NAME
    if summary.exists():
        part = json.loads(summary.read_text(encoding="utf-8")).get(path.stem) or {}
        if part.get("row_range"):
            return int(part["row_range"][0])
    return 0


def load_split(path) -> pd.DataFrame:
    """train.csv / test.csv / batch_NN.csv 를 읽는다. seq(시간 순서)로 정렬해 돌려준다.

    data_prep/hdfs/split.py 결과처럼 원본 열이면 팀 열로 바꾼다 (to_team_columns).
    """
    path = Path(path)
    df = pd.read_csv(path)
    if C.RAW_ID_COLUMN in df or C.RAW_LABEL_COLUMN in df:
        df = to_team_columns(df, _split_row_start(path))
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
