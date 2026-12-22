"""운영 기준값 검증 (평가 1-1·1-4·1-5): 기준값별 장애 검출률·24시간 환산 알림 수·판정 지연·운영 비용, 오탐·미탐 사례.

    python -m training.ops_eval                       # 결과: reports/part1/ops_eval/ + MLflow run "ops-threshold-eval"
    python -m training.ops_eval --thresholds 0.3 0.5 0.7 --ops-db db/ops.db

조건 (모두 실제 계산, 추정값 없음)
  판정      운영 DB(predictions)에 남은 실제 확률. 배치마다 그때의 champion 이 판정한 값이라 재학습·교체가 반영된다.
            배치 1~4 를 모두 보낸 뒤에 돌린다. 판정이 없는 블록이 있으면 멈춘다
  평가 구간 운영 배치 1~4 (data/occurrence_split/test.csv 를 120,000블록씩, 학습에 안 쓴 미래 구간), 파일 순서 = 송신 순서
  판정 단위 HDFS 블록 1개 (정답 = 블록 라벨)
  알림 규칙 ③ 과 같음: 창 안 이상 판정 비율 ≥ ALERT_RATE(0.04) 그리고 이상 판정 ≥ ALERT_MIN_ANOMALIES(10)
  판정 창   WINDOW 블록 (기본 600 = 운영 송신 0.2건/초 기준 50분)
  판정 지연 창 안에서 "정답 기준으로 알림 조건이 처음 채워진 블록" → "모델 판정으로 처음 채워진 블록" 사이 블록 수 × 5초.
            모델 쪽 지연만 잰다. 감시 주기·발송까지의 파이프라인 지연은 ③ alert_timing (sent_at − rule_met_ts) 으로 따로 잼
  운영 비용 가정 (16장): 미탐 장애 블록 1건 = 10, 오탐 블록 1건 = 1 (놓친 장애 대응이 오경보 확인보다 10배 비쌈)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sqlite3
import tempfile
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import mlflow  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from training import config as C  # noqa: E402
from training.features import FEATURES, load_split, to_xy  # noqa: E402

log = logging.getLogger(__name__)

THRESHOLDS = (0.3, 0.4, 0.5, 0.6, 0.7)
WINDOW = 600                 # 블록
SEC_PER_BLOCK = 5            # 운영 송신 0.2건/초
BLOCKS_PER_24H = 24 * 3600 // SEC_PER_BLOCK   # 24시간에 들어오는 블록 수 (17,280)
ALERT_RATE = 0.04            # ③ 과 같은 값 (명세서 9-3, 16장 #9)
ALERT_MIN = 10
COST_MISS, COST_FALSE = 10, 1


def rule_index(flags: np.ndarray) -> int | None:
    """창 처음부터 세어 알림 조건을 처음 채운 위치 (0부터). 못 채우면 None."""
    cum = np.cumsum(flags)
    ok = (cum >= ALERT_MIN) & (cum / np.arange(1, len(flags) + 1) >= ALERT_RATE)
    hit = np.flatnonzero(ok)
    return int(hit[0]) if hit.size else None


def window_alert(flags: np.ndarray) -> bool:
    """③ 은 창이 끝난 뒤 창 전체로 판정한다."""
    return flags.sum() >= ALERT_MIN and flags.mean() >= ALERT_RATE


def evaluate_batch(y: np.ndarray, proba: np.ndarray, t: float) -> dict:
    pred = (proba >= t).astype(int)
    tp = int(((pred == 1) & (y == 1)).sum()); fp = int(((pred == 1) & (y == 0)).sum())
    fn = int(((pred == 0) & (y == 1)).sum())
    inc_total = inc_found = false_alerts = alerts = 0
    delays = []
    for s in range(0, len(y), WINDOW):
        yw, pw = y[s:s + WINDOW], pred[s:s + WINDOW]
        truth, fired = window_alert(yw), window_alert(pw)
        alerts += fired
        if truth:
            inc_total += 1
            inc_found += fired
            ti, pi = rule_index(yw), rule_index(pw)
            if fired and ti is not None and pi is not None:
                delays.append((pi - ti) * SEC_PER_BLOCK)
        elif fired:
            false_alerts += 1
    return {"tp": tp, "fp": fp, "fn": fn, "incidents": inc_total, "incidents_found": inc_found,
            "alerts": alerts, "false_alerts": false_alerts, "delays": delays}


def load_batches() -> dict[int, pd.DataFrame]:
    """테스트를 시간순으로 BATCH_BLOCKS 씩 잘라 {배치 번호: 블록 표}. ④ 배치 파일과 같은 블록이다."""
    test = load_split(C.TEST_FILE)
    return {n: test.iloc[a:a + C.BATCH_BLOCKS].reset_index(drop=True)
            for n, a in enumerate(range(0, len(test), C.BATCH_BLOCKS), 1)}


def load_probs(ops_db, batches: dict[int, pd.DataFrame]) -> dict[int, np.ndarray]:
    """배치마다 운영 판정 확률을 블록 순서대로. 같은 블록이 여러 번 판정됐으면 마지막 것. 빠진 블록이 있으면 ValueError."""
    if not Path(ops_db).exists():
        raise FileNotFoundError(f"운영 DB 가 없습니다: {ops_db}")
    con = sqlite3.connect(ops_db)
    try:
        out = {}
        for n, df in batches.items():
            prob = dict(con.execute("SELECT block_id, anomaly_prob FROM predictions WHERE batch = ? ORDER BY rowid", (n,)))
            got = df[C.ID_COLUMN].map(prob)
            if got.isna().any():
                raise ValueError(f"배치 {n}: 판정이 없는 블록이 {int(got.isna().sum()):,}개 있습니다 (배치를 끝까지 보낸 뒤 실행하세요)")
            out[n] = got.to_numpy(dtype=float)
        return out
    finally:
        con.close()


def run(thresholds=THRESHOLDS, out_dir=C.REPORT_DIR / "ops_eval", case_threshold=C.DEFAULT_THRESHOLD,
        ops_db=None) -> dict:
    ops_db = ops_db or os.getenv("OPS_DB") or os.getenv("DB_PATH") or C.PROJECT_DIR / "db" / "ops.db"
    batches = load_batches()
    probs = load_probs(ops_db, batches)
    labels = {d: to_xy(df)[1].to_numpy() for d, df in batches.items()}

    rows, per_batch = [], []
    for t in thresholds:
        agg = {"tp": 0, "fp": 0, "fn": 0, "incidents": 0, "incidents_found": 0, "alerts": 0,
               "false_alerts": 0, "delays": []}
        for d in batches:
            r = evaluate_batch(labels[d], probs[d], t)
            per_batch.append({"threshold": t, "batch": d, "blocks": len(labels[d]), "alerts": r["alerts"],
                            "alerts_per_24h": round(r["alerts"] * BLOCKS_PER_24H / len(labels[d]), 1),
                            "false_alerts": r["false_alerts"],
                            "incidents": r["incidents"], "incidents_found": r["incidents_found"],
                            "block_recall": round(r["tp"] / max(r["tp"] + r["fn"], 1), 4),
                            "false_blocks": r["fp"], "missed_blocks": r["fn"]})
            for k in agg:
                agg[k] += r[k]
        n = sum(len(y) for y in labels.values()) / BLOCKS_PER_24H      # 전체 구간이 24시간의 몇 배인가
        delays = np.array(agg["delays"]) if agg["delays"] else np.array([np.nan])
        rows.append({
            "threshold": t,
            "block_recall": round(agg["tp"] / max(agg["tp"] + agg["fn"], 1), 4),
            "block_precision": round(agg["tp"] / max(agg["tp"] + agg["fp"], 1), 4),
            "missed_blocks_per_24h": round(agg["fn"] / n, 1),
            "false_blocks_per_24h": round(agg["fp"] / n, 1),
            "incident_recall": round(agg["incidents_found"] / max(agg["incidents"], 1), 4),
            "alerts_per_24h": round(agg["alerts"] / n, 1),
            "max_batch_alerts_per_24h": max(p["alerts_per_24h"] for p in per_batch if p["threshold"] == t),
            "false_alerts_per_24h": round(agg["false_alerts"] / n, 2),
            "delay_median_s": float(np.nanmedian(delays)),
            "delay_p90_s": float(np.nanpercentile(delays, 90)),
            "cost_per_24h": round((COST_MISS * agg["fn"] + COST_FALSE * agg["fp"]) / n, 1),
        })
    table = pd.DataFrame(rows)
    batch_table = pd.DataFrame(per_batch)
    truth_alerts = [sum(window_alert(labels[d][s:s + WINDOW]) for s in range(0, len(labels[d]), WINDOW))
                    for d in batches]

    cases, case_summary = error_cases(batches, probs, labels, case_threshold)

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    table.to_csv(out_dir / "threshold_table.csv", index=False)
    batch_table.to_csv(out_dir / "threshold_by_batch.csv", index=False)
    cases.to_csv(out_dir / "error_cases.csv", index=False)
    _plot(table, out_dir / "threshold_table.png")
    summary = {"window_blocks": WINDOW, "sec_per_block": SEC_PER_BLOCK, "alert_rate": ALERT_RATE,
               "alert_min": ALERT_MIN, "cost_miss": COST_MISS, "cost_false": COST_FALSE,
               "truth_alert_windows_per_batch": truth_alerts, **case_summary}
    (out_dir / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=lambda o: o.item() if hasattr(o, "item") else str(o)), encoding="utf-8")

    mlflow.set_tracking_uri(C.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(C.EXPERIMENT_NAME)
    with mlflow.start_run(run_name="ops-threshold-eval",
                          description="운영 배치 1~4 에서 기준값별 장애 검출률·24시간 환산 알림 수·판정 지연·비용") as r:
        mlflow.set_tags({"purpose": "ops_eval", "model_type": "operated"})
        mlflow.log_params({"window_blocks": WINDOW, "sec_per_block": SEC_PER_BLOCK, "alert_rate": ALERT_RATE,
                           "alert_min": ALERT_MIN, "cost_miss": COST_MISS, "cost_false": COST_FALSE,
                           "thresholds": ",".join(map(str, thresholds)), "eval_batches": ",".join(map(str, batches))})
        for row in rows:
            mlflow.log_metrics({f"{k}_t{row['threshold']}": v for k, v in row.items()
                                if k != "threshold" and pd.notna(v)})
        with tempfile.TemporaryDirectory() as tmp:
            for f in out_dir.iterdir():
                (Path(tmp) / f.name).write_bytes(f.read_bytes())
            mlflow.log_artifacts(tmp, artifact_path="ops_eval")
        summary["mlflow_run_id"] = r.info.run_id
    return {"table": table, "batches": batch_table, "summary": summary, "cases": cases}


def error_cases(batches, probs, labels, t: float):
    """기준값 t 에서 놓친 장애(미탐)·잘못 울린 블록(오탐)을 이상 유형·이벤트 패턴과 함께."""
    types = pd.read_csv(C.ANOMALY_TYPE_FILE) if C.ANOMALY_TYPE_FILE.exists() else None
    frames = []
    for d, df in batches.items():
        f = df[[C.ID_COLUMN, *FEATURES]].copy()
        f["batch"], f["label"], f["proba"] = d, labels[d], probs[d]
        frames.append(f)
    allb = pd.concat(frames, ignore_index=True)
    allb["pred"] = (allb.proba >= t).astype(int)
    if types is not None:
        allb = allb.merge(types, on=C.ID_COLUMN, how="left")
    fn = allb[(allb.label == 1) & (allb.pred == 0)]
    fp = allb[(allb.label == 0) & (allb.pred == 1)]
    tp = allb[(allb.label == 1) & (allb.pred == 1)]
    nz = lambda g: [e for e in FEATURES if g[e].mean() > 0]  # noqa: E731
    # 놓친 블록과 잡은 블록의 이벤트 평균 차이가 큰 것
    diff = (fn[FEATURES].mean() - tp[FEATURES].mean()).abs().sort_values(ascending=False)
    pattern = fn.assign(pattern=fn[FEATURES].gt(0).apply(lambda r: "+".join(r.index[r]), axis=1))
    summary = {
        "threshold": t,
        "missed_blocks": len(fn), "false_blocks": len(fp),
        "missed_by_batch": fn.groupby("batch").size().to_dict(),
        "missed_by_type": fn.groupby("anomaly_type").size().sort_values(ascending=False).head(5).to_dict()
        if "anomaly_type" in fn else {},
        "caught_by_type": tp.groupby("anomaly_type").size().sort_values(ascending=False).head(5).to_dict()
        if "anomaly_type" in tp else {},
        "missed_proba_median": round(float(fn.proba.median()), 3) if len(fn) else None,
        "missed_proba_share_ge_0.3": round(float((fn.proba >= 0.3).mean()), 3) if len(fn) else None,
        "missed_top_patterns": pattern.pattern.value_counts().head(3).to_dict(),
        "missed_vs_caught_top_events": {k: round(float(v), 2) for k, v in diff.head(5).items()},
        "missed_mean_events": {e: round(float(fn[e].mean()), 2) for e in nz(fn)},
        "caught_mean_events": {e: round(float(tp[e].mean()), 2) for e in nz(tp)},
        "false_examples": fp[[C.ID_COLUMN, "batch", "proba"]].head(5).to_dict("records"),
    }
    sample = pd.concat([fn.assign(case="미탐").sort_values("proba", ascending=False).head(15),
                        fp.assign(case="오탐").head(15)])
    cols = ["case", "batch", C.ID_COLUMN, "proba", "label", "pred"] + \
           (["anomaly_type"] if "anomaly_type" in sample else []) + FEATURES
    return sample[cols], summary


def _plot(table: pd.DataFrame, path: Path) -> None:
    fig, axes = plt.subplots(1, 3, figsize=(14, 4))
    t = table.threshold
    axes[0].plot(t, table.block_recall, marker="o", label="block recall")
    axes[0].plot(t, table.block_precision, marker="o", label="block precision")
    axes[0].plot(t, table.incident_recall, marker="o", label="incident(window) recall")
    axes[0].set(title="detection", xlabel="threshold", ylim=(0.8, 1.01)); axes[0].legend(fontsize=8)
    axes[1].bar(t.astype(str), table.alerts_per_24h, label="alerts/24h")
    axes[1].bar(t.astype(str), table.false_alerts_per_24h, label="false alerts/24h")
    axes[1].set(title=f"alerts per 24h ({WINDOW}-block window)", xlabel="threshold"); axes[1].legend(fontsize=8)
    axes[2].plot(t, table.cost_per_24h, marker="o", color="tab:red")
    axes[2].set(title=f"cost/24h (miss={COST_MISS}, false={COST_FALSE})", xlabel="threshold")
    fig.tight_layout(); fig.savefig(path, dpi=120); plt.close(fig)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--thresholds", nargs="+", type=float, default=list(THRESHOLDS))
    p.add_argument("--window", type=int, default=WINDOW, help="판정 창 블록 수 (③ 실제 창과 맞출 때)")
    p.add_argument("--case-threshold", type=float, default=C.DEFAULT_THRESHOLD, help="오탐·미탐 사례를 볼 기준값")
    p.add_argument("--ops-db", help="운영 DB (기본 OPS_DB → DB_PATH → db/ops.db)")
    a = p.parse_args(argv)
    globals()["WINDOW"] = a.window
    res = run(tuple(a.thresholds), case_threshold=a.case_threshold, ops_db=a.ops_db)
    with pd.option_context("display.width", 250, "display.max_columns", 30):
        print(res["table"].to_string(index=False))
    print(json.dumps(res["summary"], ensure_ascii=False, indent=1, default=str))


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    main()
