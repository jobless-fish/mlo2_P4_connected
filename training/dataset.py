"""재학습 데이터 읽기.

최초 학습은 train.csv 를 쓴다 (training.features.load_split).
드리프트 재학습은 ④ 가 만든 폴더(data/retrain/batch_NN/)를 읽는다 (load_retrain).
learn.csv 로 학습하고 val.csv 로 심사한다. 이미 나뉘어 있으므로 8:2 로 다시 나누지 않는다.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from training import config as C


@dataclass
class RetrainSet:
    learn: pd.DataFrame     # 학습 블록 (block_id, label, E1~E29 …). 행 순서 = 시간 순서
    val: pd.DataFrame       # 심사 블록. 학습에 쓰지 않는다
    learn_range: str        # 예: "test1 전부 + test2 전부 + test3 앞 48,000블록"
    val_range: str
    data_version: str       # learn.csv + val.csv 지문
    name: str               # 버전 태그에 남기는 폴더 이름 (retrain_name)


def retrain_folder(name) -> Path:
    """폴더 이름이나 경로 → 실제 폴더. 상대 경로는 DATA_DIR 기준이다 (PC 와 컨테이너의 경로가 달라도 같은 이름을 쓴다)."""
    path = Path(name)
    return path if path.is_absolute() else C.DATA_DIR / path


def retrain_name(folder) -> str:
    """버전 태그에 남길 이름. DATA_DIR 안이면 상대 경로("retrain/batch_03"), 밖이면 절대 경로."""
    path = retrain_folder(folder).resolve()
    try:
        return path.relative_to(Path(C.DATA_DIR).resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def _retrain_table(path: Path) -> pd.DataFrame:
    """learn.csv / val.csv 한 개. 빈 표, 없는 열, 0·1 이 아닌 라벨은 ValueError (정상으로 채우지 않는다)."""
    df = pd.read_csv(path, usecols=lambda c: c != C.RETRAIN_TRACE_COLUMN)
    missing = [c for c in (C.ID_COLUMN, C.LABEL_COLUMN, *C.FEATURES) if c not in df.columns]
    if missing:
        raise ValueError(f"{path}: 열이 없습니다: {missing}")
    if df.empty:
        raise ValueError(f"{path}: 블록이 없습니다")
    wrong = int((~df[C.LABEL_COLUMN].isin([0, 1])).sum())
    if wrong:
        raise ValueError(f"{path}: {C.LABEL_COLUMN} 이 0·1 이 아닌 블록이 {wrong:,}개 있습니다")
    return df


def load_retrain(folder) -> RetrainSet:
    """④ 가 만든 재학습 폴더를 읽는다. 파일이 없으면 FileNotFoundError, 내용이 잘못됐으면 ValueError."""
    root = retrain_folder(folder)
    paths = [root / n for n in (C.RETRAIN_LEARN_NAME, C.RETRAIN_VAL_NAME, C.RETRAIN_SUMMARY_NAME)]
    missing = [p.name for p in paths if not p.is_file()]
    if missing:
        raise FileNotFoundError(f"재학습 데이터가 없습니다: {root} 에 {missing} 이 없습니다 "
                                "(python -m monitoring.retrain_data --batch N 으로 만듭니다)")
    learn, val = _retrain_table(paths[0]), _retrain_table(paths[1])
    shared = int(val[C.ID_COLUMN].isin(learn[C.ID_COLUMN]).sum())
    if shared:
        raise ValueError(f"{root}: 학습과 심사에 겹치는 블록이 {shared:,}개 있습니다")
    if learn[C.LABEL_COLUMN].nunique() < 2:
        raise ValueError(f"{root}: 학습 블록의 라벨이 한 종류뿐이라 학습할 수 없습니다")
    summary = json.loads(paths[2].read_text(encoding="utf-8"))
    return RetrainSet(learn, val, summary["learn_range"], summary["val_range"],
                      data_version(*paths[:2]), retrain_name(root))


def data_version(*paths) -> str:
    """학습 파일 지문: "행수rows-해시8". 같은 값이면 같은 데이터로 학습한 것."""
    h, rows = hashlib.sha256(), 0
    for path in paths:
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        with open(path, "rb") as f:
            rows += sum(1 for _ in f) - 1
    return f"{rows}rows-{h.hexdigest()[:8]}"
