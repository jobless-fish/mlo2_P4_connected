"""요청·응답 스키마 (Pydantic v2).

- counts는 E1~E29를 필드로 가진 모델이다. 딕셔너리로 받으면 extra="forbid"가
  딕셔너리 안의 키를 검사하지 못하므로, 필드로 만들어야 E1~E29 외의 키가 422로 거절된다.
- 빠진 이벤트는 0으로 본다. 음수는 거절한다.
"""

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, create_model

from api.features import FEATURES

# 실제 HDFS_v1 블록 두 개 (0이 아닌 이벤트만 적음)
EXAMPLE_NORMAL = {
    "block_id": "blk_-1608999687919862906",
    "counts": {"E3": 203, "E5": 10, "E6": 7, "E9": 3, "E11": 3, "E16": 4, "E18": 4,
               "E21": 10, "E22": 1, "E23": 10, "E25": 4, "E26": 10},
    "day": 5,
}
EXAMPLE_ANOMALY = {
    "block_id": "blk_-3544583377289625738",
    "counts": {"E3": 203, "E5": 3, "E9": 3, "E11": 3, "E20": 1, "E21": 3, "E22": 1,
               "E23": 3, "E26": 3},
    "day": 5,
}

Counts = create_model(
    "Counts",
    __config__=ConfigDict(extra="forbid"),
    **{name: (int, Field(default=0, ge=0)) for name in FEATURES},
)


class PredictRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"examples": [EXAMPLE_NORMAL, EXAMPLE_ANOMALY]},
    )

    block_id: str = Field(min_length=1, description="HDFS 블록 ID")
    counts: Counts = Field(description="E1~E29 이벤트 등장 횟수. 없는 이벤트는 0")
    day: int | None = Field(default=None, ge=1, description="몇 일차 데이터인지 (송신기가 채움)")


class PredictResponse(BaseModel):
    block_id: str
    anomaly_prob: float = Field(description="이상일 확률 (0~1)")
    is_anomaly: bool = Field(description="anomaly_prob >= threshold")
    model_version: str
    threshold: float


class BatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[PredictRequest] = Field(min_length=1, max_length=1000)
    save: bool = Field(default=False, description="True면 predictions 표에도 저장 (기본은 저장 안 함)")


class BatchResponse(BaseModel):
    count: int
    anomalies: int
    results: list[PredictResponse]


class ModelInfo(BaseModel):
    name: str
    alias: str
    version: str
    threshold: float
    source: str = Field(description="mlflow 또는 local (개발용 파일)")
    loaded_at: datetime


class HealthResponse(BaseModel):
    status: str
    model_loaded: bool
    model_version: str | None = None


class ReloadResponse(BaseModel):
    previous_version: str | None
    model_version: str
    threshold: float
    changed: bool
