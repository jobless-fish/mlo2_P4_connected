"""모델 선택 근거 자료: 같은 학습·검증 구간에서 모델 4종을 비교한다 (레지스트리 등록 없음).

    python -m training.compare                 # 설치된 모델 전부
    python -m training.compare --models logreg random_forest

결과
    MLflow 실행 "model-comparison" (모델별 하위 실행 + 아래 파일)
    reports/part1/model_comparison.csv   모델별 지표·학습 시간·1,000건 예측 시간·서빙 가능 여부
    reports/part1/model_comparison.png   지표 막대 + PR 곡선 겹쳐 보기
xgboost 가 없으면 건너뛴다 (pip install -r training/requirements-extra.txt).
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
from training.train import build_model, data_version, evaluate  # noqa: E402

log = logging.getLogger(__name__)

ROLE = {   # 왜 후보에 넣었나 (발표·대시보드 설명용)
    "logreg": "기준선: 가장 단순한 선형 모델. 이보다 못하면 복잡한 모델을 쓸 이유가 없다",
    "random_forest": "운영 champion: 이벤트 개수 조합(비선형)을 잡고, sklearn 만으로 서빙 가능",
    "xgboost": "부스팅 비교: 표 데이터에서 흔히 가장 강한 계열. RF 보다 나은지 확인",
    "isolation_forest": "비지도 비교: 정답 없이 '평소와 다른 블록'만 찾을 때 성능. 정답 라벨의 가치 확인",
}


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

        table = pd.DataFrame(rows).sort_values("f1", ascending=False)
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
    a = p.parse_args(argv)
    table = compare(a.models, out_dir=a.out)
    with pd.option_context("display.width", 200, "display.max_columns", 20):
        print(table.drop(columns="role").to_string(index=False))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
