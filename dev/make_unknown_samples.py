"""미지 템플릿 · 깨진 입력 시연 파일을 만든다 (평가서 2-5 · 3-2, 장애·복구 시연).

일차 파일 앞부분을 복사해 일부 블록에
  - 학습에 없던 템플릿 열(E30, E31)을 넣고 → API 가 202 보류, quarantine(unknown_template)
  - broken=1 표시를 붙여 → 송신기가 음수 값을 보내 422 거절, quarantine(invalid_input)
나머지는 원래 블록 그대로라 정상 판정된다.

사용 예 (저장소 루트, ① data_prep.split 으로 data/day_XX.csv 가 있는 상태)
    python dev/make_unknown_samples.py --day 3 --rows 600 --unknown 0.10 --broken 0.03
    python streamer/send.py --file data/day_unknown.csv --rate 20
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd


def make(src: Path, rows: int, unknown: float, broken: float, seed: int) -> pd.DataFrame:
    df = pd.read_csv(src)
    if "seq" in df.columns:
        df = df.sort_values("seq", kind="stable")
    df = df.head(rows).reset_index(drop=True)
    rng = np.random.default_rng(seed)
    n = len(df)
    idx = rng.permutation(n)
    n_unknown, n_broken = int(round(n * unknown)), int(round(n * broken))
    unknown_idx, broken_idx = idx[:n_unknown], idx[n_unknown:n_unknown + n_broken]
    df["E30"] = 0
    df["E31"] = 0
    df.loc[unknown_idx, "E30"] = rng.integers(1, 5, size=len(unknown_idx))
    df.loc[unknown_idx[: len(unknown_idx) // 2], "E31"] = 1  # 절반은 새 템플릿 두 개
    df["broken"] = 0
    df.loc[broken_idx, "broken"] = 1
    return df


def main() -> None:
    ap = argparse.ArgumentParser(description="미지 템플릿·깨진 입력 시연 파일 만들기")
    ap.add_argument("--day", type=int, default=3, help="바탕이 될 일차 (조용한 날 3·7·8 권장)")
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--rows", type=int, default=600)
    ap.add_argument("--unknown", type=float, default=0.10, help="미지 템플릿을 넣을 블록 비율")
    ap.add_argument("--broken", type=float, default=0.03, help="깨진 입력으로 보낼 블록 비율")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", type=Path, default=None, help="기본 data/day_unknown.csv")
    args = ap.parse_args()
    df = make(args.data_dir / f"day_{args.day:02d}.csv", args.rows, args.unknown, args.broken, args.seed)
    out = args.out or args.data_dir / "day_unknown.csv"
    df.to_csv(out, index=False)
    print(f"{out}: {len(df)}건 · 미지 템플릿 {(df['E30'] > 0).sum()}건 · 깨진 입력 {int(df['broken'].sum())}건")


if __name__ == "__main__":
    main()
