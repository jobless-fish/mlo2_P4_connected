"""기준선 A·B 와 후보 비교, 임계값별 비교표 (기획안 「평가 지표, 기준선, 임계값」, ① 작업 6번).
(기존 training/compare.py 는 완성 블록 모델 4종 비교라 이름을 따로 둔다.)

| 구성          | 내용                                                                  |
| baseline_a    | 규칙만: 즉시 경보 규칙(rules.json) + 무로그 규칙. 모델 없음               |
| baseline_b    | 규칙 + 완성 블록 모델(학습 96,000블록의 E1~E29 최종 개수로 학습)을 로그 단위로 적용 |
| candidate_*   | 규칙 + 중간 시점 모델(스냅샷 learn, STREAM_FEATURES, weight)             |

모두 같은 검증 24,000블록을 로그 단위로 재생하고(stream_eval), 같은 종료 규칙·같은 지표로 잰다.
임계값은 0.1~0.9 를 모두 재고, 오경보 예산(정상 1,000개당 40건) 안에서 비용이 가장 낮은 값을 고른다.

    python -m training.stream_compare                    # 결과: reports/part1/stream/
    python -m training.stream_compare --mlflow           # 같은 실험에 구성별 run 기록 (등록은 안 함)
    python -m training.stream_compare --models logreg    # 후보 일부만

결과 파일: comparison.csv(구성별 선택 임계값의 지표), thresholds.csv(구성×임계값 전체),
          thresholds.png, types.csv(최종 선택 구성의 Type 별), error_cases.csv, summary.json
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import tempfile
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from training import config as C  # noqa: E402
from training.block_rules import block_rules_params  # noqa: E402
from training.error_cases import build_error_cases, learn_normal_combo_set  # noqa: E402
from training.features import FEATURES, load_split, time_split, to_xy  # noqa: E402
from training.snapshot import latest_snapshot, load_snapshot, snapshot_summary  # noqa: E402
from training.stream_eval import build_replay, choose_threshold, evaluate_stream, type_table  # noqa: E402
from training.train import build_model  # noqa: E402

log = logging.getLogger(__name__)

CANDIDATE_TYPES = ("logreg", "random_forest")
BASELINE_B_TYPE = "random_forest"     # 지금 운영 champion 과 같은 방식
# 중간 시점 모델은 class_weight 를 쓰지 않는다. 블록 첫 로그 시점은 정상·이상이 같은 모양(E22=1 등)이라
# balanced 로 이상 가중을 키우면 그 시점 확률이 0.5 를 넘어 모든 블록이 첫 줄에서 경보된다 (12/16 비교에서 확인).
STREAM_PARAMS = {"logreg": {"class_weight": None}, "random_forest": {"class_weight": None, "min_samples_leaf": 5}}


def fit_candidate(model_type: str, snapshot_path, params: dict | None = None):
    """스냅샷 learn 구간으로 중간 시점 모델 학습 (weight = sample_weight)."""
    X, y, w = load_snapshot(snapshot_path, C.SPLIT_LEARN)
    model, used = build_model(model_type, {**STREAM_PARAMS.get(model_type, {}), **(params or {})})
    model.fit(X, y, clf__sample_weight=w.to_numpy())
    return model, used


def fit_baseline_b(model_type: str, train: pd.DataFrame, params: dict | None = None):
    """완성 블록 모델: 학습 구간 블록의 최종 E1~E29 개수로 학습 (지금 train.py 와 같은 방식)."""
    learn, _ = time_split(train)
    X, y = to_xy(learn)
    model, used = build_model(model_type, params)
    model.fit(X, y)
    return model, used


def common_params(snapshot_path, rules_path=None) -> dict:
    """MLflow 에 함께 남길 설정 (기획안 「MLflow 에 남기는 것」)."""
    rules_path = rules_path or C.RULES_FILE
    s = snapshot_summary(snapshot_path)
    rules = json.loads(Path(rules_path).read_text(encoding="utf-8"))
    return {C.TAG_TEMPLATE_DICT_VERSION: s.get("template_dict_version"), C.PARAM_PREFIX_CUTS: C.PREFIX_CUTS,
            C.TAG_TRAIN_RANGE: s.get("train_range"), "snapshot_date": s.get("date"),
            "rules_hash": rules.get("rules_hash"), "rules_events": ",".join(rules.get("events", [])),
            "cost_fn_weight": C.COST_FN_WEIGHT, **block_rules_params()}


def run_compare(snapshot_path=None, events_path=None, train_path=None, rules_path=None, out_dir=None,
                model_types=CANDIDATE_TYPES, baseline_b_type: str | None = BASELINE_B_TYPE,
                use_mlflow: bool = False) -> dict:
    """경로 생략 시 config 값(호출 시점). out_dir 기본 reports/part1/stream/."""
    snapshot_path = Path(snapshot_path) if snapshot_path else latest_snapshot(C.SNAPSHOT_DIR)
    events_path, train_path = events_path or C.TRAIN_EVENTS_FILE, train_path or C.TRAIN_FILE
    rules_path = rules_path or C.RULES_FILE
    out_dir = Path(out_dir or C.REPORT_DIR / "stream")
    out_dir.mkdir(parents=True, exist_ok=True)
    train = load_split(train_path)
    replay = build_replay(events_path, train_path, rules_path)
    log.info("검증 재생 준비: 블록 %d, 줄 %d", len(replay.blocks), len(replay.rows))

    configs: list[tuple[str, str | None, object, list[str], dict]] = [("baseline_a", None, None, [], {})]
    if baseline_b_type:
        m, p = fit_baseline_b(baseline_b_type, train)
        configs.append(("baseline_b", baseline_b_type, m, FEATURES, p))
    for mt in model_types:
        log.info("후보 학습: %s", mt)
        m, p = fit_candidate(mt, snapshot_path)
        configs.append((f"candidate_{mt}", mt, m, C.STREAM_FEATURES, p))

    tables, chosen, probas = [], [], {}
    for name, mt, model, feats, used in configs:
        tab, proba = evaluate_stream(replay, model, feats or C.STREAM_FEATURES)
        tab.insert(0, "config", name)
        tab.insert(1, "model_type", mt)
        tables.append(tab)
        probas[name] = proba
        pick = choose_threshold(tab)
        sens = {f"w{w}": choose_threshold(tab, fn_weight=w)["threshold"] for w in C.COST_FN_WEIGHTS_SENSITIVITY}
        if model is None:
            row, thr = tab.iloc[0], None
        elif pick["threshold"] is not None:
            row, thr = tab[tab["threshold"] == pick["threshold"]].iloc[0], pick["threshold"]
        else:   # 예산 안에 드는 임계값이 없음: 오경보가 가장 적은 값을 보여 주고 예산 초과로 표시
            row = tab.sort_values(["false_alerts_per_1k_normal", "cost"]).iloc[0]
            thr = float(row["threshold"])
        within = bool(row["false_alerts_per_1k_normal"] <= C.GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL)
        chosen.append({"config": name, "model_type": mt, "features": "none" if model is None else
                       ("STREAM_FEATURES" if feats == C.STREAM_FEATURES else "FEATURES"),
                       "threshold": thr, "within_budget": within, "choice": pick["reason"], "sensitivity": sens,
                       "params": used, **{k: row[k] for k in tab.columns if k not in ("config", "model_type",
                                                                                     "threshold")}})
    thresholds = pd.concat(tables, ignore_index=True)
    comparison = pd.DataFrame(chosen)

    # 최종 선택: 예산 안에 든 구성 중 비용 최소 → 지연 짧은 것
    ok = comparison[comparison["within_budget"]]
    best = ok.sort_values(["cost", "detect_delay_logs_p50"]).iloc[0] if len(ok) else None

    summary = {"snapshot": snapshot_path.as_posix(), "validation": {
        "blocks": int(len(replay.blocks)), "anomaly_blocks": int(replay.blocks[C.LABEL_COLUMN].sum()),
        "lines": int(len(replay.rows)), "span_days": replay.span_days},
        "budget_false_alerts_per_1k_normal": C.GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL,
        "best": None if best is None else {"config": best["config"], "threshold": best["threshold"]},
        "configs": json.loads(comparison.to_json(orient="records", force_ascii=False))}

    types = pd.DataFrame()
    cases = pd.DataFrame()
    if best is not None:
        name = best["config"]
        thr = None if pd.isna(best["threshold"]) else float(best["threshold"])
        b = replay.block_results(probas[name], thr)
        types = type_table(b)
        cases = build_error_cases(replay, b, probas[name], thr, learn_normal_combo_set(train))

    comparison.drop(columns=["params", "sensitivity"]).to_csv(out_dir / "comparison.csv", index=False)
    thresholds.to_csv(out_dir / "thresholds.csv", index=False)
    types.to_csv(out_dir / "types.csv")
    cases.to_csv(out_dir / "error_cases.csv", index=False, encoding="utf-8-sig")
    _plot(thresholds, out_dir / "thresholds.png")
    (out_dir / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str),
                                          encoding="utf-8")
    if use_mlflow:
        summary["mlflow_runs"] = _log_mlflow(comparison, thresholds, out_dir, common_params(snapshot_path, rules_path))
        (out_dir / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str),
                                              encoding="utf-8")
    return summary


def _plot(thresholds: pd.DataFrame, path: Path) -> None:
    t = thresholds[thresholds["threshold"].notna()]
    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for name, g in t.groupby("config", sort=False):
        axes[0].plot(g["threshold"], g["cost"], marker="o", label=name)
        axes[1].plot(g["threshold"], g["false_alerts_per_1k_normal"], marker="o", label=name)
        axes[2].plot(g["threshold"], g["detect_delay_logs_p50"], marker="o", label=name)
    a = thresholds[thresholds["config"] == "baseline_a"]
    for ax, col in zip(axes, ("cost", "false_alerts_per_1k_normal", "detect_delay_logs_p50")):
        if len(a):
            ax.axhline(float(a[col].iloc[0]), color="gray", linestyle="--", label="baseline_a")
        ax.set_xlabel("threshold")
    axes[0].set_title(f"cost (FN x {C.COST_FN_WEIGHT} + FP)")
    axes[1].set_title("false alerts per 1k normal")
    axes[1].axhline(C.GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL, color="red", linewidth=0.8)
    axes[2].set_title("detect delay p50 (logs)")
    axes[0].legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)


def _log_mlflow(comparison: pd.DataFrame, thresholds: pd.DataFrame, out_dir: Path, params: dict) -> dict:
    import mlflow
    mlflow.set_tracking_uri(C.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(C.EXPERIMENT_NAME)
    runs = {}
    with mlflow.start_run(run_name="stream-compare") as parent:
        mlflow.set_tags({"purpose": "stream_comparison", C.TAG_PIPELINE: "stream"})
        mlflow.log_params({k: v for k, v in params.items() if v is not None})
        for f in ("comparison.csv", "thresholds.csv", "thresholds.png", "types.csv", "error_cases.csv", "summary.json"):
            if (out_dir / f).exists():
                mlflow.log_artifact(str(out_dir / f))
        for rec in comparison.to_dict(orient="records"):
            with mlflow.start_run(run_name=rec["config"], nested=True) as r:
                role = "baseline" if rec["config"].startswith("baseline") else "candidate"
                mlflow.set_tags({"purpose": "stream_comparison", "role": role, "config": rec["config"],
                                 C.TAG_PIPELINE: "stream"})
                mlflow.log_params({"config": rec["config"], "model_type": rec["model_type"] or "none",
                                   "features": rec["features"], "threshold": rec["threshold"],
                                   **{f"clf__{k}": v for k, v in (rec["params"] or {}).items()}})
                mlflow.log_metrics({k: float(rec[k]) for k in C.STREAM_METRICS
                                    if k in rec and rec[k] == rec[k]})
                with tempfile.TemporaryDirectory() as tmp:
                    p = Path(tmp) / "thresholds.csv"
                    thresholds[thresholds["config"] == rec["config"]].to_csv(p, index=False)
                    mlflow.log_artifact(str(p))
                runs[rec["config"]] = r.info.run_id
        runs["parent"] = parent.info.run_id
    return runs


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--snapshot", default=None, help="기본: data/snapshots 의 가장 최근")
    p.add_argument("--models", nargs="*", default=list(CANDIDATE_TYPES), choices=C.SERVING_MODEL_TYPES)
    p.add_argument("--out", default=None, help="기본 reports/part1/stream/")
    p.add_argument("--mlflow", action="store_true", help="MLflow 에 구성별 run 기록 (모델 등록은 안 함)")
    args = p.parse_args(argv)
    s = run_compare(args.snapshot, out_dir=args.out, model_types=args.models, use_mlflow=args.mlflow)
    show = ["config", "threshold", "within_budget", "block_f1", "block_recall", "block_precision", "detect_delay_logs_p50",
            "detect_delay_sec_p50", "false_alerts_per_1k_normal", "alerts_per_day", "cost", "sensitivity"]
    print(pd.DataFrame(s["configs"])[show].to_string(index=False))
    print("최종 선택:", s["best"])
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.exit(main())
