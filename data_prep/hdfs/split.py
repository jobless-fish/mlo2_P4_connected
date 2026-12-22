"""블록 단위 원본 파일을 행 순서대로 학습 / 테스트 두 파일로 나눈다.

실행 (저장소 루트):
    python -m data_prep.hdfs.split --raw data/preprocessed/Event_occurrence_matrix.csv --out data/occurrence_split --train-blocks 120000
    python -m data_prep.hdfs.split --raw data/preprocessed/Event_traces.csv --out data/traces_split --train-blocks 120000
    (--raw·--out 을 생략하면 첫 번째 줄과 같다)
결과 (--out 폴더):
    train.csv            앞 train-blocks 개 블록 (기본 120,000)
    test.csv             나머지 블록
    split_summary.json   파일별 행 수·행 범위

- 한 행 = 한 블록. 열은 보지 않고 행 수로만 자르며, 원본 열을 그대로 저장한다.
  그래서 한 행이 한 블록인 파일이면 열 구성이 달라도 같은 방식으로 나뉜다.
- 행을 섞지 않고 앞에서부터 자른다. 원본 행 순서가 시간 순서이면 학습이 항상 테스트보다 과거가 된다.
- 학습 코드는 training.features.load_split 이 읽으면서 팀 열(block_id, seq, label)로 바꾸고 Type 을 뺀다.
"""
from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

import pandas as pd

from training import config as C

log = logging.getLogger(__name__)

DEFAULT_TRAIN_BLOCKS = C.TRAIN_BLOCKS      # --train-blocks 를 생략했을 때의 학습 블록 수
TRAIN_FILE_NAME = C.TRAIN_FILE.name
TEST_FILE_NAME = C.TEST_FILE.name


def split(df: pd.DataFrame, train_blocks: int = DEFAULT_TRAIN_BLOCKS) -> tuple[pd.DataFrame, pd.DataFrame]:
    """앞 train_blocks 개 블록은 학습, 나머지는 테스트 (섞지 않음)."""
    n_train = int(train_blocks)
    if not 0 < n_train < len(df):
        raise ValueError(f"학습 블록 수는 1 ~ {len(df) - 1} 사이여야 합니다: {n_train}")
    return df.iloc[:n_train], df.iloc[n_train:]


def main(argv=None) -> dict:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--raw", default=str(C.RAW_MATRIX_PATH), help="한 행이 한 블록인 원본 CSV 경로")
    p.add_argument("--out", default=str(C.OCCURRENCE_SPLIT_DIR), help="결과 폴더 (기본 data/occurrence_split/)")
    p.add_argument("--train-blocks", type=int, default=DEFAULT_TRAIN_BLOCKS,
                   help=f"학습 블록 수 (기본 {DEFAULT_TRAIN_BLOCKS})")
    args = p.parse_args(argv)

    out = Path(args.out)
    df = pd.read_csv(args.raw)
    train, test = split(df, args.train_blocks)

    out.mkdir(parents=True, exist_ok=True)
    train.to_csv(out / TRAIN_FILE_NAME, index=False)
    test.to_csv(out / TEST_FILE_NAME, index=False)

    summary = {
        "raw": str(args.raw),
        "total_rows": len(df),
        "train_blocks": len(train),
        "train_share": round(len(train) / len(df), 4),
        "train": {"rows": len(train), "row_range": [0, len(train) - 1]},
        "test": {"rows": len(test), "row_range": [len(train), len(df) - 1]},
    }
    (out / C.SPLIT_SUMMARY_NAME).write_text(json.dumps(summary, indent=2), encoding="utf-8")
    log.info("분할 완료: 학습 %d행 / 테스트 %d행 → %s", len(train), len(test), out)
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
