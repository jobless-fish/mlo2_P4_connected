"""운영 기준값 검증 (평가 1-1·1-4·1-5): 기준값별 장애 검출률·일일 알림 수·판정 지연·운영 비용, 오탐·미탐 사례.

    python -m training.ops_eval                       # 결과: reports/part1/ops_eval/ + MLflow run "ops-threshold-eval"
    python -m training.ops_eval --thresholds 0.3 0.5 0.7

조건 (모두 실제 계산, 추정값 없음)
  모델      운영 champion 과 같은 방식: random_forest 기본 설정, train.csv 앞 80% 로 학습 (시드 42 → v2 와 같은 모델)
  평가 구간 운영 10일치 day_01 ~ day_10 (학습에 안 쓴 미래 구간), 파일 순서 = 송신 순서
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
import tempfile
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import mlflow  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from training import config as C  # noqa: E402
from training.features import FEATURES, load_split, time_split, to_xy  # noqa: E402
from training.train import build_model  # noqa: E402

log = logging.getLogger(__name__)

THRESHOLDS = (0.3, 0.4, 0.5, 0.6, 0.7)
WINDOW = 600                 # 블록
SEC_PER_BLOCK = 5            # 운영 송신 0.2건/초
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


def evaluate_day(y: np.ndarray, proba: np.ndarray, t: float) -> dict:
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


def run(thresholds=THRESHOLDS, out_dir=C.REPORT_DIR / "ops_eval", case_threshold=C.DEFAULT_THRESHOLD) -> dict:
    tr, _ = time_split(load_split(C.TRAIN_FILE))
    model, _ = build_model("random_forest")
    model.fit(*to_xy(tr))

    days = {d: load_split(C.DATA_DIR / C.DAY_FILE_PATTERN.format(day=d)) for d in range(1, C.N_DAYS + 1)}
    probs = {d: model.predict_proba(to_xy(df)[0])[:, 1] for d, df in days.items()}
    labels = {d: to_xy(df)[1].to_numpy() for d, df in days.items()}

    rows, per_day = [], []
    for t in thresholds:
        agg = {"tp": 0, "fp": 0, "fn": 0, "incidents": 0, "incidents_found": 0, "alerts": 0,
               "false_alerts": 0, "delays": []}
        for d in days:
            r = evaluate_day(labels[d], probs[d], t)
            per_day.append({"threshold": t, "day": d, "alerts": r["alerts"], "false_alerts": r["false_alerts"],
                            "incidents": r["incidents"], "incidents_found": r["incidents_found"],
                            "block_recall": round(r["tp"] / max(r["tp"] + r["fn"], 1), 4),
                            "false_blocks": r["fp"], "missed_blocks": r["fn"]})
            for k in agg:
                agg[k] += r[k]
        n = len(days)
        delays = np.array(agg["delays"]) if agg["delays"] else np.array([np.nan])
        rows.append({
            "threshold": t,
            "block_recall": round(agg["tp"] / max(agg["tp"] + agg["fn"], 1), 4),
            "block_precision": round(agg["tp"] / max(agg["tp"] + agg["fp"], 1), 4),
            "missed_blocks_per_day": round(agg["fn"] / n, 1),
            "false_blocks_per_day": round(agg["fp"] / n, 1),
            "incident_recall": round(agg["incidents_found"] / max(agg["incidents"], 1), 4),
            "alerts_per_day": round(agg["alerts"] / n, 1),
            "max_alerts_day": max(p["alerts"] for p in per_day if p["threshold"] == t),
            "false_alerts_per_day": round(agg["false_alerts"] / n, 2),
            "delay_median_s": float(np.nanmedian(delays)),
            "delay_p90_s": float(np.nanpercentile(delays, 90)),
            "cost_per_day": round((COST_MISS * agg["fn"] + COST_FALSE * agg["fp"]) / n, 1),
        })
    table = pd.DataFrame(rows)
    days_table = pd.DataFrame(per_day)
    truth_alerts = [sum(window_alert(labels[d][s:s + WINDOW]) for s in range(0, len(labels[d]), WINDOW))
                    for d in days]

    cases, case_summary = error_cases(days, probs, labels, case_threshold)

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    table.to_csv(out_dir / "threshold_table.csv", index=False)
    days_table.to_csv(out_dir / "threshold_by_day.csv", index=False)
    cases.to_csv(out_dir / "error_cases.csv", index=False)
    _plot(table, out_dir / "threshold_table.png")
    summary = {"window_blocks": WINDOW, "sec_per_block": SEC_PER_BLOCK, "alert_rate": ALERT_RATE,
               "alert_min": ALERT_MIN, "cost_miss": COST_MISS, "cost_false": COST_FALSE,
               "truth_alert_windows_per_day": truth_alerts, **case_summary}
    (out_dir / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=lambda o: o.item() if hasattr(o, "item") else str(o)), encoding="utf-8")

    mlflow.set_tracking_uri(C.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(C.EXPERIMENT_NAME)
    with mlflow.start_run(run_name="ops-threshold-eval",
                          description="운영 10일치에서 기준값별 장애 검출률·일일 알림 수·판정 지연·비용") as r:
        mlflow.set_tags({"purpose": "ops_eval", "model_type": "random_forest"})
        mlflow.log_params({"window_blocks": WINDOW, "sec_per_block": SEC_PER_BLOCK, "alert_rate": ALERT_RATE,
                           "alert_min": ALERT_MIN, "cost_miss": COST_MISS, "cost_false": COST_FALSE,
                           "thresholds": ",".join(map(str, thresholds)), "eval_days": "1-10"})
        for row in rows:
            mlflow.log_metrics({f"{k}_t{row['threshold']}": v for k, v in row.items()
                                if k != "threshold" and pd.notna(v)})
        with tempfile.TemporaryDirectory() as tmp:
            for f in out_dir.iterdir():
                (Path(tmp) / f.name).write_bytes(f.read_bytes())
            mlflow.log_artifacts(tmp, artifact_path="ops_eval")
        summary["mlflow_run_id"] = r.info.run_id
    return {"table": table, "days": days_table, "summary": summary, "cases": cases}


def error_cases(days, probs, labels, t: float):
    """기준값 t 에서 놓친 장애(미탐)·잘못 울린 블록(오탐)을 이상 유형·이벤트 패턴과 함께."""
    types = pd.read_csv(C.ANOMALY_TYPE_FILE) if C.ANOMALY_TYPE_FILE.exists() else None
    frames = []
    for d, df in days.items():
        f = df[[C.ID_COLUMN, *FEATURES]].copy()
        f["day"], f["label"], f["proba"] = d, labels[d], probs[d]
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
        "missed_by_day": fn.groupby("day").size().to_dict(),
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
        "false_examples": fp[[C.ID_COLUMN, "day", "proba"]].head(5).to_dict("records"),
    }
    sample = pd.concat([fn.assign(case="미탐").sort_values("proba", ascending=False).head(15),
                        fp.assign(case="오탐").head(15)])
    cols = ["case", "day", C.ID_COLUMN, "proba", "label", "pred"] + \
           (["anomaly_type"] if "anomaly_type" in sample else []) + FEATURES
    return sample[cols], summary


def _plot(table: pd.DataFrame, path: Path) -> None:
    fig, axes = plt.subplots(1, 3, figsize=(14, 4))
    t = table.threshold
    axes[0].plot(t, table.block_recall, marker="o", label="block recall")
    axes[0].plot(t, table.block_precision, marker="o", label="block precision")
    axes[0].plot(t, table.incident_recall, marker="o", label="incident(window) recall")
    axes[0].set(title="detection", xlabel="threshold", ylim=(0.8, 1.01)); axes[0].legend(fontsize=8)
    axes[1].bar(t.astype(str), table.alerts_per_day, label="alerts/day")
    axes[1].bar(t.astype(str), table.false_alerts_per_day, label="false alerts/day")
    axes[1].set(title=f"alerts per day ({WINDOW}-block window)", xlabel="threshold"); axes[1].legend(fontsize=8)
    axes[2].plot(t, table.cost_per_day, marker="o", color="tab:red")
    axes[2].set(title=f"cost/day (miss={COST_MISS}, false={COST_FALSE})", xlabel="threshold")
    fig.tight_layout(); fig.savefig(path, dpi=120); plt.close(fig)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--thresholds", nargs="+", type=float, default=list(THRESHOLDS))
    p.add_argument("--window", type=int, default=WINDOW, help="판정 창 블록 수 (③ 실제 창과 맞출 때)")
    p.add_argument("--case-threshold", type=float, default=C.DEFAULT_THRESHOLD, help="오탐·미탐 사례를 볼 기준값")
    a = p.parse_args(argv)
    globals()["WINDOW"] = a.window
    res = run(tuple(a.thresholds), case_threshold=a.case_threshold)
    with pd.option_context("display.width", 250, "display.max_columns", 30):
        print(res["table"].to_string(index=False))
    print(json.dumps(res["summary"], ensure_ascii=False, indent=1, default=str))


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    main()
