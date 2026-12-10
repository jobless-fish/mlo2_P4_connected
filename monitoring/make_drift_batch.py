"""드리프트 배치 만들기: data/day_06.csv 복사 → E5·E22 ×3, E11 = 0, label 그대로, day="drift" (명세서 4-2·10장).

    python -m monitoring.make_drift_batch            # data/day_drift.csv
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

from monitoring import settings as S


def make_drift_batch(src: Path | None = None, dst: Path | None = None) -> Path:
    src = Path(src or S.data_dir() / f"day_{S.DRIFT_BASE_DAY:02d}.csv")
    dst = Path(dst or S.data_dir() / "day_drift.csv")
    df = pd.read_csv(src)
    for col, k in S.DRIFT_TRANSFORM.items():
        df[col] = 0 if k == 0 else df[col] * k
    df["day"] = S.DRIFT_DAY
    dst.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(dst, index=False)
    return dst


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="day_06 → day_drift.csv")
    ap.add_argument("--src"), ap.add_argument("--dst")
    a = ap.parse_args(argv)
    print(make_drift_batch(a.src, a.dst))
    return 0


if __name__ == "__main__":
    sys.exit(main())
