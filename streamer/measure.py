"""Day 4 실측: day_01~10(운영용 40%)을 API에 보내 일차별 성능과 알림 기준을 표로 뽑는다.

사용 예 (저장소 루트에서, API·MLflow가 떠 있는 상태)
    python streamer/measure.py                       # day 1~10 전부, 빠른 묶음 모드, DB에 안 남김
    python streamer/measure.py --days 1 5 8          # 골라서
    python streamer/measure.py --mode single         # 실제 송신기처럼 /predict 1건씩 (느림, 응답시간 측정용)
                                                     #  /predict 는 API가 항상 predictions 에 기록한다
    python streamer/measure.py --save                # predictions·labels 표에도 기록 (③이 돌고 있으면 알림이 울릴 수 있음)

동작
  1. GET /model 로 지금 판정하는 모델 버전·기준값을 기록한다.
  2. 일차 파일에서 정답(label)은 빼고 E1~E29만 보낸다. 기본은 /predict/batch 로 1,000건씩 (save=false).
  3. 돌아온 판정과 파일의 정답을 비교해 일차별 지표를 계산한다.
  4. 알림 기준(ALERT_RATE, ALERT_MIN_ANOMALIES)·롤백 기준(ROLLBACK_RATE)에 걸리는 일차를 표시한다.
     기준값은 ③과 같은 환경 변수를 읽고, 없으면 명세서 9-3 기본값(0.04, 10, 0.15)을 쓴다.
  5. 결과를 reports/part2/measure.csv 와 measure.md 로 저장하고 화면에 표를 찍는다.

이 스크립트는 판정만 요청한다. 모델·DB·다른 파트 설정은 바꾸지 않는다 (--save 를 줄 때만 DB 기록).
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Callable

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from api import db  # noqa: E402
from api.features import FEATURES  # noqa: E402
from streamer.send import load_rows, post_with_retry  # noqa: E402

log = logging.getLogger("measure")
BATCH_SIZE = 1000  # api/schemas.py BatchRequest 최대값


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    try:
        return float(raw) if raw not in (None, "") else default
    except ValueError:
        return default


@dataclass
class DayResult:
    day: int
    rows: int
    failed: int
    true_anomalies: int
    pred_anomalies: int
    tp: int
    fp: int
    fn: int
    true_rate: float
    pred_rate: float
    precision: float
    recall: float
    f1: float
    alerts_per_1k: float
    alert: bool       # 알림 기준에 걸리는가
    rollback: bool    # 롤백 기준에 걸리는가 (한 주기 기준)
    p50_ms: float
    p95_ms: float
    model_version: str


def score(day: int, labels: list[int], preds: list[int | None], latencies: list[float], version: str,
          alert_rate: float, alert_min: int, rollback_rate: float) -> DayResult:
    """판정(None=실패)과 정답으로 지표를 계산한다. 실패 건은 지표 계산에서 뺀다."""
    pairs = [(y, p) for y, p in zip(labels, preds) if p is not None]
    n = len(pairs)
    tp = sum(1 for y, p in pairs if y == 1 and p == 1)
    fp = sum(1 for y, p in pairs if y == 0 and p == 1)
    fn = sum(1 for y, p in pairs if y == 1 and p == 0)
    pred_pos = tp + fp
    true_pos = tp + fn
    precision = tp / pred_pos if pred_pos else 0.0
    recall = tp / true_pos if true_pos else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    pred_rate = pred_pos / n if n else 0.0
    lat = pd.Series(latencies, dtype=float) if latencies else pd.Series([float("nan")])
    return DayResult(
        day=day, rows=n, failed=len(preds) - n, true_anomalies=true_pos, pred_anomalies=pred_pos,
        tp=tp, fp=fp, fn=fn, true_rate=true_pos / n if n else 0.0, pred_rate=pred_rate,
        precision=precision, recall=recall, f1=f1, alerts_per_1k=pred_rate * 1000,
        alert=pred_rate >= alert_rate and pred_pos >= alert_min,
        rollback=pred_rate >= rollback_rate,
        p50_ms=float(lat.quantile(0.5)), p95_ms=float(lat.quantile(0.95)), model_version=version,
    )


def _payload(rec: dict, day: int) -> dict:
    return {"block_id": str(rec["block_id"]), "day": day, "counts": {f: int(rec[f]) for f in FEATURES}}


def run_day(post: Callable[[str, dict], tuple[dict | None, float | None]], df: pd.DataFrame, day: int,
            mode: str, save: bool) -> tuple[list[int | None], list[float], set[str]]:
    """한 일차를 보낸다. 반환: (건별 판정 0/1/None, 요청별 응답시간 ms, 응답에 나온 모델 버전들)."""
    records = df.to_dict("records")
    preds: list[int | None] = []
    latencies: list[float] = []
    versions: set[str] = set()
    if mode == "single":
        for rec in records:
            res, ms = post("/predict", _payload(rec, day))
            if res is None or res.get("status") == "held":  # 실패·보류는 판정이 없다
                preds.append(None)
                continue
            preds.append(int(res["is_anomaly"]))
            latencies.append(ms)
            versions.add(str(res["model_version"]))
        return preds, latencies, versions

    for start in range(0, len(records), BATCH_SIZE):
        chunk = records[start:start + BATCH_SIZE]
        res, ms = post("/predict/batch", {"items": [_payload(r, day) for r in chunk], "save": save})
        if res is None:
            preds.extend([None] * len(chunk))
            continue
        preds.extend(None if r.get("status") == "held" else int(r["is_anomaly"]) for r in res["results"])
        versions.update(str(r["model_version"]) for r in res["results"])
        latencies.append(ms)
    return preds, latencies, versions


def to_markdown(results: list[DayResult], info: dict, alert_rate: float, alert_min: int,
                rollback_rate: float) -> str:
    lines = [
        "# ② Day 4 실측 결과",
        "",
        f"- 측정 시각(UTC): {info['measured_at']}",
        f"- 모델: {info['name']} v{info['version']} (기준값 {info['threshold']}, 출처 {info['source']})",
        f"- 방식: {info['mode']}, DB 기록 {'함' if info['save'] else '안 함'}",
        f"- 알림 기준: 판정 비율 ≥ {alert_rate:.1%} 그리고 이상 판정 ≥ {alert_min}건 · 롤백 기준: ≥ {rollback_rate:.0%}",
        "",
        "| 일차 | 건수 | 실제 이상 | 판정 이상 | precision | recall | f1 | 1천건당 경보 | 알림 | 롤백 | 실패 |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in results:
        lines.append(
            f"| {r.day} | {r.rows:,} | {r.true_rate:.2%} | {r.pred_rate:.2%} | {r.precision:.3f} | "
            f"{r.recall:.3f} | {r.f1:.3f} | {r.alerts_per_1k:.1f} | {'●' if r.alert else ''} | "
            f"{'●' if r.rollback else ''} | {r.failed} |"
        )
    if results:
        tp = sum(r.tp for r in results)
        fp = sum(r.fp for r in results)
        fn = sum(r.fn for r in results)
        n = max(sum(r.rows for r in results), 1)
        p = tp / (tp + fp) if tp + fp else 0.0
        rc = tp / (tp + fn) if tp + fn else 0.0
        f = 2 * p * rc / (p + rc) if p + rc else 0.0
        rates = [r.pred_rate for r in results]
        lines += [
            f"| 전체 | {n:,} | {(tp + fn) / n:.2%} | {(tp + fp) / n:.2%} | {p:.3f} | {rc:.3f} | {f:.3f} | "
            f"{(tp + fp) / n * 1000:.1f} | {sum(r.alert for r in results)}일 | "
            f"{sum(r.rollback for r in results)}일 | {sum(r.failed for r in results)} |",
            "",
            "## 알림 기준 참고",
            f"- 일차별 판정 비율: 최소 {min(rates):.2%}, 최대 {max(rates):.2%}",
            f"- 지금 기준({alert_rate:.1%})에 걸리는 일차: "
            + (", ".join(str(r.day) for r in results if r.alert) or "없음"),
            f"- 롤백 기준({rollback_rate:.0%})에 정상 모델이 걸리는 일차: "
            + (", ".join(str(r.day) for r in results if r.rollback) or "없음 (정상 모델이 잘못 롤백되지 않음)"),
        ]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> list[DayResult]:
    ap = argparse.ArgumentParser(description="day_01~10을 API에 보내 일차별 성능·알림 기준을 측정한다")
    ap.add_argument("--days", type=int, nargs="+", default=list(range(1, 11)))
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--api", default=os.getenv("API_URL", "http://localhost:8000"))
    ap.add_argument("--mode", choices=["batch", "single"], default="batch")
    ap.add_argument("--save", action="store_true", help="predictions·labels 표에도 기록")
    ap.add_argument("--limit", type=int, default=None, help="일차마다 앞에서부터 이 건수만")
    ap.add_argument("--timeout", type=float, default=30.0)
    ap.add_argument("--out", type=Path, default=Path("reports/part2"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    alert_rate = _env_float("ALERT_RATE", 0.04)
    alert_min = int(_env_float("ALERT_MIN_ANOMALIES", 10))
    rollback_rate = _env_float("ROLLBACK_RATE", 0.15)

    base = args.api.rstrip("/")
    session = requests.Session()
    try:
        info = session.get(base + "/model", timeout=args.timeout).json()
    except (requests.RequestException, ValueError) as e:
        raise SystemExit(f"API({base}/model)에 연결하지 못했습니다: {e}")
    if "version" not in info:
        raise SystemExit(f"API가 모델을 불러오지 않았습니다: {info}")
    info.update(mode=args.mode, save=args.save, measured_at=db.now_utc())
    log.info("모델 %s v%s (기준값 %s) 로 측정합니다", info["name"], info["version"], info["threshold"])

    def post(path: str, payload: dict):
        res, ms, _ = post_with_retry(session, base + path, payload, args.timeout)
        return res, ms

    if args.mode == "single" and not args.save:
        log.warning("single 방식은 /predict 가 predictions 표에 항상 기록합니다 (정답은 --save 일 때만)")
    if args.save:
        db.init_db()
    results: list[DayResult] = []
    for day in args.days:
        path = args.data_dir / f"day_{day:02d}.csv"
        df = load_rows(path, args.limit)
        if "label" not in df.columns:
            raise SystemExit(f"{path}에 정답(label) 열이 없어 성능을 계산할 수 없습니다")
        t0 = time.perf_counter()
        preds, latencies, versions = run_day(post, df, day, args.mode, args.save)
        if versions - {str(info["version"])}:
            log.warning("%d일차 도중 모델 버전이 바뀌었습니다: %s (측정 시작 v%s)", day, versions, info["version"])
        labels = df["label"].astype(int).tolist()
        if args.save:
            for b, lab in zip(df["block_id"].astype(str), labels):
                db.save_label(b, day, lab)
        r = score(day, labels, preds, latencies, str(info["version"]), alert_rate, alert_min, rollback_rate)
        results.append(r)
        log.info("%d일차: %d건 %.1f초 · 판정 %.2f%% (실제 %.2f%%) · recall %.3f · 실패 %d",
                 day, r.rows, time.perf_counter() - t0, r.pred_rate * 100, r.true_rate * 100, r.recall, r.failed)

    args.out.mkdir(parents=True, exist_ok=True)
    pd.DataFrame([asdict(r) for r in results]).to_csv(args.out / "measure.csv", index=False)
    md = to_markdown(results, info, alert_rate, alert_min, rollback_rate)
    (args.out / "measure.md").write_text(md, encoding="utf-8")
    print("\n" + md)
    print(f"저장: {args.out / 'measure.csv'}, {args.out / 'measure.md'}")
    return results


if __name__ == "__main__":
    main()
