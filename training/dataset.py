"""재학습용 학습 데이터 범위 (명세서 16장 #16, 6-1 training_funcs v2).

until_day=None  → train.csv 만 (지금까지와 같음)
until_day=5     → train.csv + day_01 ~ day_05 (그 일차 포함, 정답은 day 파일의 label)
어느 일차까지 넣을지는 ③ train_dag 가 정해 넘긴다 (송신이 끝난 일차만 → 미래 데이터 누수 방지).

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
from training.features import load_split


def parse_until_day(until_day) -> int | None:
    """None·""·0 → None, "05"·5 → 5. 숫자가 아니거나 1~N_DAYS 밖이면 ValueError."""
    if until_day is None or str(until_day).strip() in ("", "0", "none", "None"):
        return None
    text = str(until_day).strip()
    if not text.isdigit():
        raise ValueError(f"until_day 는 1~{C.N_DAYS} 사이 일차 숫자여야 합니다: {until_day!r}")
    day = int(text)
    if not 1 <= day <= C.N_DAYS:
        raise ValueError(f"until_day 는 1~{C.N_DAYS} 사이여야 합니다: {day}")
    return day


def training_files(until_day=None, train_path=C.TRAIN_FILE) -> list[Path]:
    day = parse_until_day(until_day)
    files = [Path(train_path)] + [C.DATA_DIR / C.DAY_FILE_PATTERN.format(day=d) for d in range(1, (day or 0) + 1)]
    missing = [str(p) for p in files if not p.exists()]
    if missing:
        raise FileNotFoundError(f"학습 파일이 없습니다: {missing}")
    return files


def load_training_data(until_day=None, train_path=C.TRAIN_FILE) -> pd.DataFrame:
    """train.csv (+ day 파일들) 을 이어 붙여 seq(시간) 순으로. day 열은 뺀다."""
    frames = [load_split(p).drop(columns=[C.DAY_COLUMN], errors="ignore")
              for p in training_files(until_day, train_path)]
    df = pd.concat(frames, ignore_index=True)
    if C.SEQ_COLUMN in df:
        df = df.sort_values(C.SEQ_COLUMN, kind="stable").reset_index(drop=True)
    return df


def describe(until_day=None) -> str:
    day = parse_until_day(until_day)
    return "train.csv" if day is None else f"train.csv + day_01~{day:02d}"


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
