"""재학습용 학습 데이터 범위 (명세서 16장 #16, 6-1 training_funcs v2).

until_day=None  → train.csv 만 (지금까지와 같음)
until_day=5     → train.csv + day_01 ~ day_05 (그 일차 포함, 정답은 day 파일의 label)
어느 일차까지 넣을지는 ③ train_dag 가 정해 넘긴다 (송신이 끝난 일차만 → 미래 데이터 누수 방지).
"""
from __future__ import annotations

import hashlib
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
