"""격리된 EXAMPLE 서버의 기존 합성 모델에 ① 원본 평가 아티팩트를 생성한다."""
import argparse
import os


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--synthetic', action='store_true', required=True)
    parser.parse_args()
    import mlflow
    import mlflow.sklearn
    import pandas as pd
    from sklearn.pipeline import Pipeline
    from training.train import _log_artifacts, evaluate

    mlflow.set_tracking_uri(os.environ['MLFLOW_TRACKING_URI'])
    client = mlflow.MlflowClient()
    versions = list(client.search_model_versions("name='hdfs-anomaly'"))
    if not versions:
        raise RuntimeError('격리 서버에 check_runtime의 합성 모델을 먼저 준비하세요.')
    for version in versions:
        run = client.get_run(version.run_id)
        experiment = client.get_experiment(run.info.experiment_id)
        if not experiment.name.startswith('EXAMPLE_'):
            raise RuntimeError('실제 모델이 있는 서버에는 검증 자료를 추가할 수 없습니다.')
    frame = pd.DataFrame([[0]*29, [1]*29, [2]*29, [3]*29], columns=[f'E{i}' for i in range(1, 30)])
    for version in versions:
        model = mlflow.sklearn.load_model(f'models:/hdfs-anomaly/{version.version}')
        pipeline = model if hasattr(model, 'named_steps') else Pipeline([('clf', model)])
        probabilities = pipeline.predict_proba(frame)[:, 1]
        with mlflow.start_run(run_id=version.run_id):
            mlflow.set_tag('purpose', 'EXAMPLE_visualization')
            mlflow.log_metrics(evaluate([0, 0, 1, 1], probabilities, .5))
            _log_artifacts(pipeline, [0, 0, 1, 1], probabilities, .5, frame)
    print(f'PASS: {len(versions)} EXAMPLE model runs; original training evaluation artifacts generated')


if __name__ == '__main__':
    main()
