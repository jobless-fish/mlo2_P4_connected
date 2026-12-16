"""[개발용 임시] ①의 모델이 나오기 전에 API를 시험하기 위한 임시 모델을 MLflow에 등록한다.

①의 train.py가 하는 일(기록·등록·champion 지정)을 최소한으로 흉내 낸다. 실험 비교용이 아니다.
①의 진짜 모델이 등록되면 이 스크립트로 만든 버전은 쓰지 않는다.

    # MLflow 서버를 띄운 뒤 (예: http://localhost:5000)
    set MLFLOW_TRACKING_URI=http://localhost:5000          (Windows cmd)
    $env:MLFLOW_TRACKING_URI="http://localhost:5000"       (PowerShell)
    python dev/make_dummy_model.py                         # 새 버전 등록 + champion 지정
    python dev/make_dummy_model.py --threshold 0.0         # 기준값 0.0 버전 (나쁜 모델 시험용)
    python dev/make_dummy_model.py --no-alias              # 등록만 하고 champion은 그대로

MLflow 서버 없이 파일로만 시험하려면 --joblib out.joblib 을 주고, API는 LOCAL_MODEL_PATH로 띄운다.
"""

import argparse
from pathlib import Path

import pandas as pd
from sklearn.ensemble import RandomForestClassifier

FEATURES = [f"E{i}" for i in range(1, 30)]
NAME = "hdfs-anomaly"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", type=Path, default=Path("data/occurrence_split/train.csv"))
    ap.add_argument("--threshold", type=float, default=0.5)
    ap.add_argument("--no-alias", action="store_true")
    ap.add_argument("--joblib", type=Path, default=None, help="MLflow 대신 이 파일로 저장")
    args = ap.parse_args()

    df = pd.read_csv(args.train)
    # 분할 파일은 원본 열(Label=Success/Fail) 그대로다
    y = df["label"] if "label" in df else (df["Label"] == "Fail").astype(int)
    X = df[FEATURES]
    model = RandomForestClassifier(n_estimators=50, class_weight="balanced", n_jobs=-1, random_state=0).fit(X, y)

    if args.joblib:
        import joblib
        joblib.dump(model, args.joblib)
        print(f"저장: {args.joblib} (LOCAL_MODEL_PATH로 지정해 API를 띄우세요)")
        return

    import mlflow
    from mlflow import MlflowClient

    mlflow.set_experiment("part2-dev-dummy")
    with mlflow.start_run(run_name="dummy_rf_for_api_test"):
        mlflow.log_params({"model": "random_forest", "purpose": "part2 API test only", "n_estimators": 50})
        # MLflow 3.x는 sklearn 모델을 기본적으로 skops 형식으로 저장한다.
        # 트리 모델(랜덤 포레스트 등)은 아래 타입을 신뢰한다고 적어야 저장·로드가 된다.
        info = mlflow.sklearn.log_model(model, name="model", registered_model_name=NAME,
                                        input_example=X.head(2).astype("float64"),
                                        skops_trusted_types=["sklearn.tree._tree.Tree"])
    client = MlflowClient()
    ver = str(info.registered_model_version)
    client.set_model_version_tag(NAME, ver, "threshold", str(args.threshold))
    client.set_model_version_tag(NAME, ver, "purpose", "part2-dev-dummy")
    if not args.no_alias:
        client.set_registered_model_alias(NAME, "champion", ver)
    print(f"등록: {NAME} 버전 {ver}, threshold={args.threshold}, champion={'아니오' if args.no_alias else '예'}")


if __name__ == "__main__":
    main()
