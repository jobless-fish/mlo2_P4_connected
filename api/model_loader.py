"""운영 모델(champion)을 불러오고, 무중단으로 바꿔 끼운다.

- MLflow Registry의 별칭(기본 champion)이 가리키는 버전을 찾아, 그 "버전 번호"로 모델을 불러온다.
  (별칭으로 바로 부르면 불러오는 사이에 별칭이 바뀔 때 버전 기록이 어긋날 수 있다)
- 판정 기준값은 모델 안이 아니라 그 버전의 태그 threshold에서 읽는다. 없으면 DEFAULT_THRESHOLD.
- 새 모델을 다 불러온 뒤에만 교체한다. 불러오다 실패하면 이전 모델을 그대로 쓴다.
- 개발용: LOCAL_MODEL_PATH(joblib 파일)를 주면 MLflow 없이 그 파일을 쓴다.

환경 변수
  MLFLOW_TRACKING_URI  예: http://mlflow:5000 (compose 안), http://localhost:5000 (밖)
  MODEL_NAME           기본 hdfs-anomaly
  MODEL_ALIAS          기본 champion
  DEFAULT_THRESHOLD    기본 0.5
  LOCAL_MODEL_PATH     개발용 joblib 경로 (주면 MLflow를 쓰지 않음)
"""

import logging
import os
import threading
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd

from api.features import FEATURES

log = logging.getLogger("api.model")


@dataclass(frozen=True)
class LoadedModel:
    model: object
    version: str
    threshold: float
    source: str
    loaded_at: datetime


class ModelState:
    def __init__(self) -> None:
        self.name = os.getenv("MODEL_NAME", "hdfs-anomaly")
        self.alias = os.getenv("MODEL_ALIAS", "champion")
        self.default_threshold = float(os.getenv("DEFAULT_THRESHOLD", "0.5"))
        self._current: LoadedModel | None = None
        self._lock = threading.Lock()

    # ---------- 읽기 ----------
    @property
    def current(self) -> LoadedModel | None:
        return self._current

    @property
    def is_loaded(self) -> bool:
        return self._current is not None

    # ---------- 불러오기 ----------
    def load(self, alias: str | None = None) -> LoadedModel:
        """새 모델을 불러와 교체한다. 실패하면 예외를 내고 이전 모델은 그대로 둔다."""
        alias = alias or self.alias
        local_path = os.getenv("LOCAL_MODEL_PATH")
        new = self._load_local(local_path) if local_path else self._load_mlflow(alias)
        with self._lock:
            self._current = new
        log.info("model loaded: version=%s threshold=%s source=%s", new.version, new.threshold, new.source)
        return new

    def _load_mlflow(self, alias: str) -> LoadedModel:
        import mlflow
        from mlflow import MlflowClient

        client = MlflowClient()
        mv = client.get_model_version_by_alias(self.name, alias)
        threshold = float(mv.tags.get("threshold", self.default_threshold))
        model = mlflow.sklearn.load_model(f"models:/{self.name}/{mv.version}")
        if not hasattr(model, "predict_proba"):
            raise TypeError("모델에 predict_proba가 없습니다. 분류 모델을 sklearn flavor로 기록했는지 확인하세요.")
        return LoadedModel(model, str(mv.version), threshold, "mlflow", datetime.now(timezone.utc))

    def _load_local(self, path: str) -> LoadedModel:
        import joblib

        model = joblib.load(path)
        threshold = float(os.getenv("LOCAL_MODEL_THRESHOLD", self.default_threshold))
        version = os.getenv("LOCAL_MODEL_VERSION", "local")
        return LoadedModel(model, version, threshold, "local", datetime.now(timezone.utc))

    # ---------- 판정 ----------
    def predict(self, rows: list[dict[str, int]]) -> tuple[list[float], LoadedModel]:
        """rows: [{"E1": 0, ...}, ...] → (이상 확률 목록, 판정에 쓴 모델)"""
        cur = self._current  # 한 번 잡아 두면 판정 도중에 교체되어도 같은 모델로 끝까지 판정
        if cur is None:
            raise RuntimeError("model not loaded")
        X = pd.DataFrame(rows, columns=FEATURES)
        probs = cur.model.predict_proba(X)[:, 1]
        return [float(p) for p in probs], cur
