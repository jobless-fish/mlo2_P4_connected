"""원본 이벤트 행렬을 시간순으로 나눠 train.csv 와 day_01~10.csv 를 만든다.

실행 (저장소 루트):
    python -m data_prep.split --raw "<HDFS_v1>/preprocessed/Event_occurrence_matrix.csv"
    (--raw 를 생략하면 RAW_MATRIX_PATH 또는 data/raw/Event_occurrence_matrix.csv)
결과: data/train.csv, data/day_01.csv ~ day_10.csv, data/analysis/anomaly_type.csv, data/split_summary.json
"""
from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

import numpy as np
import pandas as pd

from training import config as C

log = logging.getLogger(__name__)


def load_raw(path=C.RAW_MATRIX_PATH) -> tuple[pd.DataFrame, pd.Series]:
    """원본을 읽어 팀 규칙 열 이름으로 바꾼다 (행 순서 유지 = 시간 순서).

    반환: (분할용 표, 이상 유형 Series) — 이상 유형(Type)은 분석 전용으로 따로 돌려준다.
    """
    raw = pd.read_csv(path)
    missing = [c for c in [C.RAW_ID_COLUMN, C.RAW_LABEL_COLUMN, *C.FEATURES] if c not in raw]
    if missing:
        raise ValueError(f"원본에 필요한 열이 없습니다: {missing}")

    df = pd.DataFrame({
        C.ID_COLUMN: raw[C.RAW_ID_COLUMN],
        C.SEQ_COLUMN: np.arange(len(raw), dtype=np.int64),
    })
    df[C.FEATURES] = raw[C.FEATURES].astype(np.int32)
    df[C.LABEL_COLUMN] = (raw[C.RAW_LABEL_COLUMN] == C.RAW_ANOMALY_VALUE).astype(np.int8)
    types = raw[C.RAW_TYPE_COLUMN] if C.RAW_TYPE_COLUMN in raw else pd.Series(dtype=float)
    return df, types


def split(df: pd.DataFrame, train_ratio: float = C.TRAIN_RATIO, n_days: int = C.N_DAYS):
    """앞 train_ratio 는 학습, 나머지는 n_days 개 구간으로 순서대로 자른다 (섞지 않음)."""
    n_train = int(len(df) * train_ratio)
    train = df.iloc[:n_train].copy()
    rest = df.iloc[n_train:]
    bounds = np.linspace(0, len(rest), n_days + 1).round().astype(int)
    days = [rest.iloc[a:b].copy() for a, b in zip(bounds[:-1], bounds[1:])]
    for i, d in enumerate(days, start=1):
        d[C.DAY_COLUMN] = i
    return train, days


def main(argv=None) -> dict:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--raw", default=str(C.RAW_MATRIX_PATH))
    p.add_argument("--out", default=str(C.DATA_DIR))
    args = p.parse_args(argv)

    out = Path(args.out)
    (out / "analysis").mkdir(parents=True, exist_ok=True)

    df, types = load_raw(args.raw)
    train, days = split(df)

    cols = [C.ID_COLUMN, C.SEQ_COLUMN, *C.FEATURES, C.LABEL_COLUMN]
    train[cols].to_csv(out / "train.csv", index=False)
    for d in days:
        day = int(d[C.DAY_COLUMN].iloc[0])
        d[[*cols, C.DAY_COLUMN]].to_csv(out / C.DAY_FILE_PATTERN.format(day=day), index=False)

    if len(types):
        pd.DataFrame({C.ID_COLUMN: df[C.ID_COLUMN], "anomaly_type": types}) \
            .dropna().astype({"anomaly_type": int}).to_csv(out / "analysis" / "anomaly_type.csv", index=False)

    summary = {
        "total_rows": len(df),
        "train": {"rows": len(train), "anomaly_rate": round(float(train[C.LABEL_COLUMN].mean()), 4)},
        "days": {int(d[C.DAY_COLUMN].iloc[0]): {"rows": len(d),
                 "anomaly_rate": round(float(d[C.LABEL_COLUMN].mean()), 4)} for d in days},
    }
    (out / "split_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    log.info("분할 완료: %s", json.dumps(summary, ensure_ascii=False))
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
