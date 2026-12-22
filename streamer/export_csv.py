"""운영 DB(db/ops.db)의 predictions, labels 표를 대시보드 등록용 CSV로 내보낸다.

현재 대시보드는 파일 등록 방식이므로, 송신 후 이 스크립트로 만든 CSV를
"API·송신 → 블록 판정 결과", "API·송신 → 지연 도착 정답"으로 등록한다.
시각은 대시보드 예시와 같은 ISO 형식(UTC, 끝에 Z)으로 바꾼다.

    python streamer/export_csv.py --out reports/part2
    python streamer/export_csv.py --out reports/part2 --batch 1
"""

import argparse
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from api import db  # noqa: E402


def to_iso(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=Path("reports/part2"))
    ap.add_argument("--batch", type=int, default=None, help="이 배치만 내보냄")
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    where, params = ("WHERE batch = ?", (args.batch,)) if args.batch is not None else ("", ())

    with db.connect() as conn:
        pred = pd.read_sql_query(
            f"SELECT ts, block_id, batch, anomaly_prob, is_anomaly, model_version FROM predictions {where} ORDER BY ts",
            conn, params=params)
        lab = pd.read_sql_query(
            f"SELECT block_id, batch, label, arrived_ts FROM labels {where} ORDER BY arrived_ts",
            conn, params=params)
    for df in (pred, lab):   # 빈 배치(샘플)가 섞여도 1.0 이 아니라 1 로 적는다. 빈 값은 그대로 비운다
        df["batch"] = pd.to_numeric(df["batch"]).astype("Int64")
    if not pred.empty:
        pred["ts"] = to_iso(pred["ts"])
    if not lab.empty:
        lab["arrived_ts"] = to_iso(lab["arrived_ts"])

    suffix = f"_batch{args.batch:02d}" if args.batch is not None else ""
    p1, p2 = args.out / f"predictions{suffix}.csv", args.out / f"labels{suffix}.csv"
    pred.to_csv(p1, index=False, encoding="utf-8")
    lab.to_csv(p2, index=False, encoding="utf-8")
    print(f"{p1}: {len(pred)}행 · {p2}: {len(lab)}행")


if __name__ == "__main__":
    main()
