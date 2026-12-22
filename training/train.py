"""모델 학습 → 평가 → MLflow 기록 → 레지스트리 등록(challenger).

계약 (명세서 6-1, ③ train_dag 가 부름):
    training.train.run(model_type="random_forest") -> str   # 새 버전 번호
    training.train.run("auto", retrain_dir=폴더) -> str     # 드리프트 재학습 (④ 의 learn.csv·val.csv). auto = 비교해서 더 좋은 종류

실행 예 (저장소 루트):
    python -m training.train --model logreg
    python -m training.train --model random_forest --promote   # 게이트 → 승격/거부까지
    python -m training.train --model xgboost --reason "부스팅 비교"   # 비교 전용 (게이트가 자동 거부)

최초 모델 고르기(같은 구간에서 4종 비교 → 등록·승격): python -m training.compare --promote
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import platform
import tempfile
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import mlflow  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import sklearn  # noqa: E402
from mlflow.exceptions import MlflowException  # noqa: E402
from mlflow.models import infer_signature  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402
from sklearn.ensemble import RandomForestClassifier  # noqa: E402
from sklearn.linear_model import LogisticRegression  # noqa: E402
from sklearn.metrics import (  # noqa: E402
    ConfusionMatrixDisplay,
    average_precision_score,
    confusion_matrix,
    matthews_corrcoef,
    precision_recall_curve,
    precision_recall_fscore_support,
)
from sklearn.pipeline import Pipeline  # noqa: E402
from sklearn.preprocessing import FunctionTransformer, StandardScaler  # noqa: E402

from training import config as C  # noqa: E402
from training.dataset import (  # noqa: E402,F401
    data_version, describe, load_retrain, load_training_data, parse_until_day, training_files,
)
from training.features import FEATURES, time_split, to_xy  # noqa: E402

log = logging.getLogger(__name__)

DEFAULT_PARAMS = {
    "logreg": {"C": 1.0, "max_iter": 2000, "class_weight": "balanced"},
    "random_forest": {"n_estimators": 200, "min_samples_leaf": 1,
                      "class_weight": "balanced", "n_jobs": -1},
    "xgboost": {"n_estimators": 300, "max_depth": 6, "learning_rate": 0.1,
                "tree_method": "hist", "eval_metric": "aucpr", "n_jobs": -1},
    "isolation_forest": {"n_estimators": 200, "contamination": "auto", "n_jobs": -1},
}
# MLflow 3.18 은 sklearn 모델을 skops 로 저장한다. 트리 모델의 Tree 객체는 신뢰 지정이 필요하며,
# 우리가 직접 학습한 모델이므로 이 타입 하나만 신뢰한다.
SKOPS_TRUSTED_TYPES = {
    "random_forest": ["sklearn.tree._tree.Tree"],
    "xgboost": ["xgboost.core.Booster", "xgboost.sklearn.XGBClassifier"],
    "isolation_forest": ["training.models.IsolationForestScorer", "sklearn.tree._tree.Tree"],
}


def build_model(model_type: str, params: dict | None = None):
    """model_type 에 맞는 sklearn Pipeline 과 실제 사용한 파라미터를 돌려준다."""
    if model_type not in C.MODEL_TYPES:
        raise ValueError(f"model_type 은 {C.MODEL_TYPES} 중 하나: {model_type}")
    p = {**DEFAULT_PARAMS[model_type], **(params or {})}
    if model_type == "logreg":
        # 이벤트 개수는 0 이 많고 꼬리가 길다 → log1p 후 표준화
        est = Pipeline([
            ("log1p", FunctionTransformer(np.log1p, feature_names_out="one-to-one")),
            ("scale", StandardScaler()),
            ("clf", LogisticRegression(random_state=C.RANDOM_STATE, **p)),
        ])
    elif model_type == "random_forest":
        est = Pipeline([("clf", RandomForestClassifier(random_state=C.RANDOM_STATE, **p))])
    elif model_type == "xgboost":
        try:
            from xgboost import XGBClassifier
        except ImportError as e:   # 팀 공용 이미지에는 없음 (training/requirements-extra.txt)
            raise ImportError("xgboost 가 없습니다: pip install -r training/requirements-extra.txt") from e
        est = Pipeline([("clf", XGBClassifier(random_state=C.RANDOM_STATE, **p))])
    else:
        from training.models import IsolationForestScorer
        est = Pipeline([("clf", IsolationForestScorer(random_state=C.RANDOM_STATE, **p))])
    return est, p


def with_cost(metrics: dict, y_true, proba, threshold: float) -> dict:
    """지표에 오경보 수(fp)·놓친 이상 수(fn)·비용(놓친 이상 × 10 + 오경보)을 더한다."""
    pred, truth = np.asarray(proba) >= threshold, np.asarray(y_true) == 1
    fp, fn = int((pred & ~truth).sum()), int((~pred & truth).sum())
    return {**metrics, "fp": fp, "fn": fn, "cost": C.COST_FN_WEIGHT * fn + fp}


def pick(table: pd.DataFrame) -> tuple[str, str]:
    """비교표에서 비용이 가장 낮은 서빙 가능 모델을 고른다. 비용이 같으면 F1, PR-AUC 순 → (모델 종류, 고른 이유)."""
    usable = table[table["serving"]]
    if usable.empty:
        raise ValueError("비교표에 서빙할 수 있는 모델이 없습니다")
    ranked = usable.sort_values(["cost", "f1", "pr_auc"], ascending=[True, False, False])
    best = ranked.iloc[0]
    scores = ", ".join(f"{r.model_type} {r.cost:,.0f}" for r in table.sort_values("cost").itertuples())
    return str(best["model_type"]), (
        f"모델 {len(table)}종 비교로 선택: {best['model_type']} 비용 {best['cost']:,.0f} "
        f"(미탐 {best['fn']:.0f} × {C.COST_FN_WEIGHT} + 오경보 {best['fp']:.0f}), F1 {best['f1']:.4f} [비용: {scores}]")


def compare_serving(X_tr, y_tr, X_va, y_va, threshold: float = C.DEFAULT_THRESHOLD) -> pd.DataFrame:
    """② 가 불러올 수 있는 종류(C.SERVING_MODEL_TYPES)를 같은 데이터로 학습·채점한 비교표 (model_type="auto" 가 쓴다)."""
    rows = []
    for name in C.SERVING_MODEL_TYPES:
        proba = build_model(name)[0].fit(X_tr, y_tr).predict_proba(X_va)[:, 1]
        rows.append({"model_type": name, **with_cost(evaluate(y_va, proba, threshold), y_va, proba, threshold),
                     "serving": True})
    return pd.DataFrame(rows)


def evaluate(y_true, proba, threshold: float = C.DEFAULT_THRESHOLD) -> dict:
    """불균형 데이터용 지표.

    alerts_per_1k = 1,000건당 이상 판정 수 (맞힌 경보도 포함, 기록용).
    false_alerts_per_1k_normal = 정상 블록 1,000개당 오경보 (게이트의 경보 예산). 정상 블록이 없으면 NaN.
    """
    y_true = np.asarray(y_true)
    pred = (np.asarray(proba) >= threshold).astype(int)
    prec, rec, f1, _ = precision_recall_fscore_support(y_true, pred, average="binary", zero_division=0)
    return {
        "precision": float(prec),
        "recall": float(rec),
        "f1": float(f1),
        "pr_auc": float(average_precision_score(y_true, proba)) if y_true.any() else 0.0,
        "alerts_per_1k": float(pred.mean() * 1000),
        "false_alerts_per_1k_normal": float(pred[y_true == 0].mean() * 1000) if (y_true == 0).any() else float("nan"),
        "mcc": float(matthews_corrcoef(y_true, pred)) if len(set(y_true)) > 1 else 0.0,
    }


def _feature_importance(model) -> pd.Series:
    clf = model.named_steps["clf"]
    values = clf.feature_importances_ if hasattr(clf, "feature_importances_") else np.abs(clf.coef_[0])
    return pd.Series(values, index=FEATURES).sort_values(ascending=False)


def _log_artifacts(model, y_va, proba, threshold, valid_df) -> None:
    pred = (proba >= threshold).astype(int)
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)

        fig, ax = plt.subplots(figsize=(4, 4))
        ConfusionMatrixDisplay(confusion_matrix(y_va, pred, labels=[0, 1]),
                               display_labels=["normal", "anomaly"]).plot(ax=ax, colorbar=False)
        ax.set_title(f"threshold={threshold}")
        fig.tight_layout(); fig.savefig(tmp / "confusion_matrix.png", dpi=120); plt.close(fig)

        imp = _feature_importance(model)
        fig, ax = plt.subplots(figsize=(6, 5))
        imp.head(15)[::-1].plot.barh(ax=ax)
        ax.set_title("feature importance (top 15)")
        fig.tight_layout(); fig.savefig(tmp / "feature_importance.png", dpi=120); plt.close(fig)
        imp.to_csv(tmp / "feature_importance.csv", header=["importance"])

        # threshold 를 바꾸면 precision·recall·경보량이 어떻게 변하는지 (threshold 근거 자료)
        y_arr, p_arr = np.asarray(y_va), np.asarray(proba)
        if 0 < y_arr.sum() < len(y_arr):
            prec, rec, thr = precision_recall_curve(y_arr, p_arr)
            fig, axes = plt.subplots(1, 2, figsize=(10, 4))
            axes[0].plot(rec, prec)
            cur = evaluate(y_arr, p_arr, threshold)
            axes[0].scatter([cur["recall"]], [cur["precision"]], color="red", zorder=3,
                            label=f"threshold={threshold}")
            axes[0].set(xlabel="recall", ylabel="precision", title="precision-recall curve")
            axes[0].legend(loc="lower left")
            grid = np.round(np.linspace(0.05, 0.95, 19), 2)
            rows = pd.DataFrame([{"threshold": t, **evaluate(y_arr, p_arr, t)} for t in grid])
            for col in ("precision", "recall", "f1"):
                axes[1].plot(rows.threshold, rows[col], label=col)
            axes[1].axvline(threshold, color="red", linestyle="--")
            axes[1].set(xlabel="threshold", title="metrics by threshold"); axes[1].legend()
            fig.tight_layout(); fig.savefig(tmp / "pr_curve.png", dpi=120); plt.close(fig)
            rows.to_csv(tmp / "threshold_curve.csv", index=False)

            # 정상·이상 블록의 점수 분포: 둘이 잘 갈라질수록 좋은 모델
            fig, ax = plt.subplots(figsize=(6, 4))
            bins = np.linspace(0, 1, 41)
            ax.hist(p_arr[y_arr == 0], bins=bins, alpha=0.6, label="normal", log=True)
            ax.hist(p_arr[y_arr == 1], bins=bins, alpha=0.6, label="anomaly", log=True)
            ax.axvline(threshold, color="red", linestyle="--")
            ax.set(xlabel="anomaly score", ylabel="blocks (log)", title="score distribution"); ax.legend()
            fig.tight_layout(); fig.savefig(tmp / "score_distribution.png", dpi=120); plt.close(fig)

        # 놓친 이상 블록을 이상 유형(Type)별로 집계 — 분석 전용, 학습에는 쓰지 않음
        if C.ANOMALY_TYPE_FILE.exists():
            types = pd.read_csv(C.ANOMALY_TYPE_FILE)
            v = valid_df[[C.ID_COLUMN]].assign(label=y_va.values, pred=pred) \
                .merge(types, on=C.ID_COLUMN, how="left")
            anomalies = v[v.label == 1]
            by_type = anomalies.groupby("anomaly_type").agg(total=("label", "size"), caught=("pred", "sum"))
            by_type["missed"] = by_type.total - by_type.caught
            by_type["recall"] = (by_type.caught / by_type.total).round(3)
            by_type.sort_values("total", ascending=False).to_csv(tmp / "recall_by_anomaly_type.csv")

        mlflow.log_artifacts(str(tmp), artifact_path="evaluation")


def _trigger() -> str:
    """누가 학습을 시작했나. Airflow 태스크 안이면 DAG 이름, 아니면 manual."""
    dag = os.getenv("AIRFLOW_CTX_DAG_ID")
    return f"airflow:{dag}" if dag else os.getenv("TRAIN_TRIGGER", "manual")


def _version_reason(model_type, shuffle_labels, data_ver, base, base_tags, reason, data_desc="train.csv") -> str:
    """새 버전이 생긴 이유를 한 줄로. reason 을 주면 앞에 붙인다."""
    if shuffle_labels:
        auto = "게이트 시험: 정답을 섞어 학습한 나쁜 모델"
    elif base is None:
        auto = "첫 학습 (비교할 champion 없음)"
    elif model_type not in C.SERVING_MODEL_TYPES:
        auto = f"모델 비교 실험 ({model_type}, 서빙 미지원 → 승격 대상 아님)"
    elif base_tags.get(C.TAG_DATA_VERSION) and base_tags[C.TAG_DATA_VERSION] != data_ver:
        auto = f"새 데이터로 재학습 ({data_desc}, champion v{base} 데이터 {base_tags[C.TAG_DATA_VERSION]} → {data_ver})"
    elif base_tags.get(C.TAG_MODEL_TYPE) != model_type:
        auto = f"모델 종류 비교 (champion v{base} {base_tags.get(C.TAG_MODEL_TYPE)} → {model_type})"
    else:
        auto = f"같은 데이터·같은 모델 재학습 (champion v{base} 와 비교)"
    return f"{reason} — {auto}" if reason else auto


def train_and_register(model_type: str = C.DEFAULT_MODEL_TYPE, *, params: dict | None = None,
                       threshold: float = C.DEFAULT_THRESHOLD, shuffle_labels: bool = False,
                       train_path=C.TRAIN_FILE, run_name: str | None = None,
                       reason: str | None = None, until_day=None, retrain_dir=None) -> dict:
    """학습·기록·등록 후 challenger 지정. 자세한 결과를 돌려준다.

    반환: {"run_id", "version"(str), "model_type", "threshold", "metrics", "version_reason"}
    shuffle_labels=True 는 게이트 시험용 '나쁜 모델'(정답을 섞어 학습)이다.
    model_type="auto" 는 서빙할 수 있는 종류를 같은 학습·검증 데이터로 비교해 비용이 가장 낮은 종류를 쓴다.
    reason 은 사람이 남기는 메모 (예: "Day 4 드리프트 후 재학습"). 자동 사유 앞에 붙는다.
    until_day 를 주면 train.csv + day_01~until_day 로 학습한다 (16장 #16). 분할 규칙(시간순 8:2)은 같다.
    retrain_dir 를 주면 ④ 가 만든 폴더의 learn.csv 로 학습하고 val.csv 로 평가한다. until_day 와 함께 쓸 수 없다.
    둘 다 없으면 최초 학습과 같다 (train.csv 를 시간순 8:2).
    """
    mlflow.set_tracking_uri(C.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(C.EXPERIMENT_NAME)
    client = MlflowClient()

    day = parse_until_day(until_day)
    retrain = None
    if retrain_dir:
        if day is not None:
            raise ValueError("until_day 와 retrain_dir 는 함께 쓸 수 없습니다")
        retrain = load_retrain(retrain_dir)
        tr, va = retrain.learn, retrain.val
        data_ver, data_desc = retrain.data_version, f"{retrain.name}: {retrain.learn_range}"
        split_params = {"split": "retrain learn.csv/val.csv",
                        "train_range": retrain.learn_range, "valid_range": retrain.val_range}
    else:
        tr, va = time_split(load_training_data(day, train_path))
        data_ver, data_desc = data_version(*training_files(day, train_path)), describe(day)
        split_params = {"split": f"time_ordered train{1 - C.VALID_RATIO:.0%}/valid{C.VALID_RATIO:.0%}",
                        "train_seq_range": f"{tr[C.SEQ_COLUMN].iloc[0]}-{tr[C.SEQ_COLUMN].iloc[-1]}",
                        "valid_seq_range": f"{va[C.SEQ_COLUMN].iloc[0]}-{va[C.SEQ_COLUMN].iloc[-1]}"}
    X_tr, y_tr = to_xy(tr)
    X_va, y_va = to_xy(va)
    if shuffle_labels:
        y_tr = pd.Series(np.random.default_rng(C.RANDOM_STATE).permutation(y_tr.values), index=y_tr.index)

    try:
        base_mv = client.get_model_version_by_alias(C.MODEL_NAME, C.ALIAS_CHAMPION)
        base, base_tags = str(base_mv.version), dict(base_mv.tags or {})
    except MlflowException:
        base, base_tags = None, {}
    candidates = None
    if model_type == C.MODEL_TYPE_AUTO:
        candidates = compare_serving(X_tr, y_tr, X_va, y_va, threshold)
        model_type, picked = pick(candidates)
        reason = f"{reason} — {picked}" if reason else picked
        log.info(picked)
    why = _version_reason(model_type, shuffle_labels, data_ver, base, base_tags, reason, data_desc)

    model, used_params = build_model(model_type, params)
    run_name = run_name or f"{model_type}{'-shuffled' if shuffle_labels else ''}"

    with mlflow.start_run(run_name=run_name, description=why) as r:
        log.info("학습 시작: %s (train=%d, valid=%d) — %s", run_name, len(tr), len(va), why)
        model.fit(X_tr, y_tr)
        proba = model.predict_proba(X_va)[:, 1]
        metrics = evaluate(y_va, proba, threshold)

        mlflow.log_params({
            "model_type": model_type, **{f"clf__{k}": v for k, v in used_params.items()},
            "threshold": threshold, "shuffle_labels": shuffle_labels,
            "train_data": data_desc, "train_until_day": day or "none",
            **split_params, "train_rows": len(tr), "valid_rows": len(va),
            "n_features": len(FEATURES), "random_state": C.RANDOM_STATE,
            "sklearn_version": sklearn.__version__, "python_version": platform.python_version(),
        })
        mlflow.log_metrics(metrics)                     # precision, recall, f1, pr_auc, alerts_per_1k, mcc
        mlflow.set_tags({"model_type": model_type, "purpose": "gate_test" if shuffle_labels else "train",
                         C.TAG_VERSION_REASON: why, C.TAG_TRIGGER: _trigger(),
                         C.TAG_DATA_VERSION: data_ver, C.TAG_BASE_CHAMPION: base or "none",
                         C.TAG_TRAIN_UNTIL_DAY: day or "none",
                         C.TAG_RETRAIN_DIR: retrain.name if retrain else "none"})
        mlflow.log_dict({"features": FEATURES}, "features.json")
        _log_artifacts(model, y_va, proba, threshold, va)
        if candidates is not None:
            mlflow.log_text(candidates.to_csv(index=False), "evaluation/model_candidates.csv")

        sample = X_va.head(200)
        signature = infer_signature(sample, model.predict_proba(sample)[:, 1])
        trusted = SKOPS_TRUSTED_TYPES.get(model_type)
        info = mlflow.sklearn.log_model(model, name="model", signature=signature,
                                        registered_model_name=C.MODEL_NAME,
                                        **({"skops_trusted_types": trusted} if trusted else {}))
        version = str(info.registered_model_version)

    _tag_new_version(client, version, why, threshold=threshold, model_type=model_type,
                     data_ver=data_ver, base=base, metrics=metrics, day=day, data_desc=data_desc, retrain=retrain)
    client.set_registered_model_alias(C.MODEL_NAME, C.ALIAS_CHALLENGER, version)

    log.info("등록 완료: v%s %s", version, json.dumps(metrics))
    return {"run_id": r.info.run_id, "version": version, "model_type": model_type,
            "threshold": threshold, "metrics": metrics, "version_reason": why}


def _tag_new_version(client, version, why, *, threshold, model_type, data_ver, base, metrics,
                     day=None, data_desc="train.csv", retrain=None) -> None:
    """버전 태그 + MLflow 화면에 보이는 버전 설명(description)."""
    tags = {C.TAG_THRESHOLD: threshold, C.TAG_MODEL_TYPE: model_type, C.TAG_VERSION_REASON: why,
            C.TAG_TRIGGER: _trigger(), C.TAG_DATA_VERSION: data_ver, C.TAG_BASE_CHAMPION: base or "none",
            C.TAG_TRAIN_UNTIL_DAY: day or "none", C.TAG_RETRAIN_DIR: retrain.name if retrain else "none"}
    if retrain:
        tags[C.TAG_TRAIN_RANGE] = retrain.learn_range
    for key, value in tags.items():
        client.set_model_version_tag(C.MODEL_NAME, version, key, str(value))
    summary = " · ".join(f"{k} {metrics[k]:.4f}" for k in ("f1", "precision", "recall", "pr_auc", "mcc"))
    client.update_model_version(C.MODEL_NAME, version, description=(
        f"왜 만들었나: {why}\n모델: {model_type} (threshold {threshold})\n"
        f"데이터: {data_desc} ({data_ver})\n검증: {summary} · 1,000건당 경보 {metrics['alerts_per_1k']:.1f} · "
        f"정상 1,000개당 오경보 {metrics['false_alerts_per_1k_normal']:.1f}"))


def run(model_type: str = C.DEFAULT_MODEL_TYPE, until_day=None, retrain_dir=None) -> str:
    """[계약 v2] 학습·기록·등록 후 challenger 지정. 새 버전 번호(str)를 돌려준다. 실패 시 예외.

    model_type: C.MODEL_TYPES 중 하나 또는 "auto"(서빙할 수 있는 종류를 비교해 더 좋은 쪽, 재학습용).
    until_day: None(기본) → train.csv 만 (v1 과 같음) / 5 또는 "05" → train.csv + day_01~05.
    1~10 밖이거나 숫자가 아니면 ValueError, 파일이 없으면 FileNotFoundError.
    retrain_dir: 드리프트 재학습에서만 준다. ④ retrain_data.save() 가 돌려준 폴더 (또는 DATA_DIR 기준 "retrain/batch_03").
    learn.csv 로 학습하고, gate(버전)가 같은 폴더의 val.csv 로 champion 과 비교한다.
    """
    return train_and_register(model_type, until_day=until_day, retrain_dir=retrain_dir)["version"]


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--model", choices=(*C.MODEL_TYPES, C.MODEL_TYPE_AUTO), default=C.DEFAULT_MODEL_TYPE)
    p.add_argument("--threshold", type=float, default=C.DEFAULT_THRESHOLD)
    p.add_argument("--shuffle-labels", action="store_true", help="게이트 시험용 나쁜 모델")
    p.add_argument("--promote", action="store_true", help="학습 후 검증 게이트 → 승격/거부")
    p.add_argument("--reason", help="버전을 만드는 이유 메모 (자동 사유 앞에 붙음)")
    p.add_argument("--until-day", help="train.csv + day_01~이 일차까지로 학습 (예: 5)")
    p.add_argument("--retrain-dir", help="드리프트 재학습 폴더: learn.csv 로 학습, val.csv 로 심사 (예: retrain/batch_03)")
    args = p.parse_args(argv)

    res = train_and_register(args.model, threshold=args.threshold, shuffle_labels=args.shuffle_labels,
                             reason=args.reason, until_day=args.until_day, retrain_dir=args.retrain_dir)
    if args.promote:
        from training.registry import evaluate_and_promote
        res["gate"] = evaluate_and_promote(res["version"])
    print(json.dumps(res, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
