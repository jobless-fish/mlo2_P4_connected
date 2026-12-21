"""최초 모델 고르기: 같은 학습·검증 구간에서 모델 4종을 비교하고, 가장 좋은 모델을 champion 으로 올린다.

고르는 기준: ② API 가 불러올 수 있는 종류(C.SERVING_MODEL_TYPES) 중 검증 비용(미탐 × 10 + 오경보)이 가장 낮은 모델.
비용이 같으면 F1, 그다음 PR-AUC 가 높은 쪽. xgboost·isolation_forest 는 비교표에는 남지만 고르지 않는다.

    python -m training.compare                 # 비교만 (등록 없음). 설치된 모델 전부
    python -m training.compare --register      # 4종 비교 → 고른 모델 등록 (challenger)
    python -m training.compare --promote       # 4종 비교 → 등록 → 게이트 → champion
    python -m training.compare --models logreg random_forest

결과
    MLflow 실행 "model-comparison" (모델별 하위 실행 + 아래 파일)
    reports/part1/model_comparison.csv   모델별 지표·학습 시간·1,000건 예측 시간·서빙 가능 여부
    reports/part1/model_comparison.png   지표 막대 + PR 곡선 겹쳐 보기
xgboost 가 없으면 비교만 할 때는 건너뛰고, --register·--promote 는 멈춘다 (pip install -r training/requirements-extra.txt).
"""
from __future__ import annotations

import argparse
import json
import logging
import pickle
import tempfile
import time
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import mlflow  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from sklearn.metrics import precision_recall_curve  # noqa: E402

from training import config as C  # noqa: E402
from training.features import load_split, time_split, to_xy  # noqa: E402
from training.train import build_model, data_version, evaluate, train_and_register  # noqa: E402

log = logging.getLogger(__name__)

ROLE = {   # 왜 후보에 넣었나 (발표·대시보드 설명용)
    "logreg": "기준선: 가장 단순한 선형 모델. 이보다 못하면 복잡한 모델을 쓸 이유가 없다",
    "random_forest": "운영 후보: 이벤트 개수 조합(비선형)을 잡고, sklearn 만으로 서빙 가능",
    "xgboost": "부스팅 비교: 표 데이터에서 흔히 가장 강한 계열. RF 보다 나은지 확인",
    "isolation_forest": "비지도 비교: 정답 없이 '평소와 다른 블록'만 찾을 때 성능. 정답 라벨의 가치 확인",
}


def pick(table: pd.DataFrame) -> tuple[str, str]:
    """비교표에서 최초 모델을 고른다 → (모델 종류, 고른 이유)."""
    usable = table[table["serving"]]
    if usable.empty:
        raise ValueError("비교표에 서빙할 수 있는 모델이 없습니다")
    ranked = usable.sort_values(["cost", "f1", "pr_auc"], ascending=[True, False, False])
    best = ranked.iloc[0]
    scores = ", ".join(f"{r.model_type} {r.cost:,.0f}" for r in table.sort_values("cost").itertuples())
    return str(best["model_type"]), (
        f"모델 {len(table)}종 비교로 선택: {best['model_type']} 비용 {best['cost']:,.0f} "
        f"(미탐 {best['fn']:.0f} × {C.COST_FN_WEIGHT} + 오경보 {best['fp']:.0f}), F1 {best['f1']:.4f} [비용: {scores}]")


def select_initial(promote: bool = False, train_path=C.TRAIN_FILE, out_dir=C.REPORT_DIR) -> dict:
    """4종 비교 → 고른 모델을 같은 데이터로 학습·등록 (challenger). promote=True 면 게이트까지 거쳐 승격·거부한다.

    반환: train_and_register 결과 + {"selected_from": 비교 run_id, "gate": 승격 결과(promote 일 때)}
    """
    table = compare(train_path=train_path, out_dir=out_dir)
    missing = sorted(set(C.MODEL_TYPES) - set(table["model_type"]))
    if missing:
        raise RuntimeError(f"비교하지 못한 모델이 있습니다: {missing} (pip install -r training/requirements-extra.txt)")
    model_type, why = pick(table)
    log.info(why)
    res = train_and_register(model_type, train_path=train_path, reason=why)
    res["selected_from"] = table.attrs["run_id"]
    mlflow.MlflowClient().set_model_version_tag(C.MODEL_NAME, res["version"], C.TAG_SELECTED_FROM, res["selected_from"])
    if promote:
        from training.registry import evaluate_and_promote
        res["gate"] = evaluate_and_promote(res["version"])
    return res


def compare(models=None, train_path=C.TRAIN_FILE, out_dir=C.REPORT_DIR) -> pd.DataFrame:
    df = load_split(train_path)
    tr, va = time_split(df)
    X_tr, y_tr = to_xy(tr)
    X_va, y_va = to_xy(va)

    mlflow.set_tracking_uri(C.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(C.EXPERIMENT_NAME)
    rows, curves = [], {}
    with mlflow.start_run(run_name="model-comparison",
                          description="같은 시간순 검증 구간에서 모델 후보 비교 (등록 없음)") as parent:
        mlflow.set_tags({"purpose": "model_comparison", C.TAG_DATA_VERSION: data_version(train_path)})
        for model_type in models or C.MODEL_TYPES:
            try:
                model, params = build_model(model_type)
            except ImportError as e:
                log.warning("건너뜀 %s: %s", model_type, e)
                continue
            t0 = time.perf_counter()
            model.fit(X_tr, y_tr)
            fit_s = time.perf_counter() - t0
            t0 = time.perf_counter()
            proba = model.predict_proba(X_va)[:, 1]
            pred_ms = (time.perf_counter() - t0) / len(X_va) * 1000 * 1000   # 1,000건당 ms
            m = evaluate(y_va, proba, C.DEFAULT_THRESHOLD)
            pred, truth = proba >= C.DEFAULT_THRESHOLD, y_va.to_numpy() == 1
            fp, fn = int((pred & ~truth).sum()), int((~pred & truth).sum())
            m.update(fp=fp, fn=fn, cost=C.COST_FN_WEIGHT * fn + fp)
            with mlflow.start_run(run_name=f"compare-{model_type}", nested=True):
                mlflow.set_tags({"purpose": "model_comparison", "model_type": model_type})
                mlflow.log_params({"model_type": model_type, **{f"clf__{k}": v for k, v in params.items()}})
                mlflow.log_metrics({**m, "fit_seconds": fit_s, "predict_ms_per_1k": pred_ms})
            rows.append({"model_type": model_type, **m, "fit_seconds": round(fit_s, 2),
                         "predict_ms_per_1k": round(pred_ms, 3),
                         "model_kb": round(len(pickle.dumps(model)) / 1024, 1),
                         "serving": model_type in C.SERVING_MODEL_TYPES, "role": ROLE.get(model_type, "")})
            prec, rec, _ = precision_recall_curve(y_va, proba)
            curves[model_type] = (rec, prec)
            log.info("%s %s", model_type, json.dumps(m))

        table = pd.DataFrame(rows).sort_values(["cost", "f1"], ascending=[True, False])
        table.attrs["run_id"] = parent.info.run_id
        if table["serving"].any():
            chosen, why = pick(table)
            mlflow.set_tags({"selected_model": chosen, "selection_reason": why})
        out_dir = Path(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        table.to_csv(out_dir / "model_comparison.csv", index=False, encoding="utf-8")
        _plot(table, curves, out_dir / "model_comparison.png")
        with tempfile.TemporaryDirectory() as tmp:
            for name in ("model_comparison.csv", "model_comparison.png"):
                (Path(tmp) / name).write_bytes((out_dir / name).read_bytes())
            mlflow.log_artifacts(tmp, artifact_path="comparison")
        log.info("비교 실행 %s", parent.info.run_id)
    return table


COLORS = {"logreg": "#2ca02c", "random_forest": "#ff7f0e", "xgboost": "#1f77b4", "isolation_forest": "#d62728"}


def _plot(table: pd.DataFrame, curves: dict, path: Path) -> None:
    metrics = ["precision", "recall", "f1", "pr_auc", "mcc"]
    fig, axes = plt.subplots(1, 2, figsize=(13, 4.5))
    x = np.arange(len(metrics))
    w = 0.8 / max(len(table), 1)
    for i, row in enumerate(table.itertuples()):
        axes[0].bar(x + i * w, [getattr(row, k) for k in metrics], w, color=COLORS.get(row.model_type),
                    label=f"{row.model_type}{'' if row.serving else ' (compare only)'}")
    axes[0].set_xticks(x + w * (len(table) - 1) / 2, metrics)
    axes[0].set(ylim=(0, 1.05), title=f"validation metrics (threshold {C.DEFAULT_THRESHOLD})")
    axes[0].legend(fontsize=8, loc="lower left")
    for name, (rec, prec) in curves.items():
        axes[1].plot(rec, prec, label=name, color=COLORS.get(name))
    axes[1].set(xlabel="recall", ylabel="precision", title="precision-recall curve", xlim=(0, 1), ylim=(0, 1.05))
    axes[1].legend(fontsize=8, loc="lower left")
    fig.tight_layout(); fig.savefig(path, dpi=120); plt.close(fig)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--models", nargs="+", choices=C.MODEL_TYPES)
    p.add_argument("--out", default=str(C.REPORT_DIR))
    act = p.add_mutually_exclusive_group()
    act.add_argument("--register", action="store_true", help="4종 비교로 고른 모델을 등록 (challenger)")
    act.add_argument("--promote", action="store_true", help="등록한 뒤 게이트를 거쳐 champion 으로 올림")
    a = p.parse_args(argv)
    if a.register or a.promote:
        if a.models:
            p.error("--register·--promote 는 4종을 모두 비교하므로 --models 와 함께 쓸 수 없습니다")
        print(json.dumps(select_initial(a.promote, out_dir=a.out), indent=2, ensure_ascii=False))
        return
    table = compare(a.models, out_dir=a.out)
    with pd.option_context("display.width", 200, "display.max_columns", 20):
        print(table.drop(columns="role").to_string(index=False))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
