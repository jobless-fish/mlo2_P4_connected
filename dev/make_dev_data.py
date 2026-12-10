"""[개발용 임시] ①의 split.py가 나오기 전에 ② API·송신을 시험하기 위한 분할 파일을 만든다.

기획서 3-2 규칙과 같다: Event_occurrence_matrix.csv의 행 순서(=시간 순서)로 앞 60%는 학습,
뒤 40%는 10등분해 day_01~day_10.csv로 만든다. Type 열은 정답이 새므로 넣지 않는다.
①의 공식 분할 파일이 나오면 그걸 쓰고 이 스크립트는 쓰지 않는다.

    python dev/make_dev_data.py --matrix <HDFS_v1 압축 푼 폴더>/preprocessed/Event_occurrence_matrix.csv
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

FEATURES = [f"E{i}" for i in range(1, 30)]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--matrix", type=Path, required=True)
    ap.add_argument("--out", type=Path, default=Path("data"))
    args = ap.parse_args()

    m = pd.read_csv(args.matrix)
    df = pd.DataFrame({"block_id": m["BlockId"], "seq": np.arange(len(m))})
    df[FEATURES] = m[FEATURES]
    df["label"] = (m["Label"] == "Fail").astype(int)

    args.out.mkdir(parents=True, exist_ok=True)
    cut = int(len(df) * 0.6)
    df.iloc[:cut].to_csv(args.out / "train.csv", index=False)
    print(f"train.csv: {cut}행, 이상 {df['label'][:cut].mean():.2%}")
    for i, idx in enumerate(np.array_split(np.arange(cut, len(df)), 10), 1):
        part = df.iloc[idx]
        part.to_csv(args.out / f"day_{i:02d}.csv", index=False)
        print(f"day_{i:02d}.csv: {len(part)}행, 이상 {part['label'].mean():.2%}")


if __name__ == "__main__":
    main()
