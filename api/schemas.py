"""요청·응답 스키마 (Pydantic v2).

입력 세 가지 구분 (predict_api v2, 평가서 2-5)
- 정상: counts 키가 모두 E1~E29 → 판정 (200)
- 미지 템플릿: "E30" 처럼 E+숫자 형식인데 학습 목록(E1~E29)에 없음 → 판정 보류 (202), quarantine 기록
- 깨진 입력: 음수·정수 아님·"label"/"foo" 같은 다른 키·block_id 없음 → 거절 (422), quarantine 기록

counts 는 키 형식(E+숫자)과 값(정수 ≥ 0)만 여기서 검사하고, 아는지 모르는지는 split_counts 가 나눈다.
빠진 이벤트는 0으로 본다. 미지 템플릿 값이 0이면 없는 것으로 본다.
"""

import re
from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, create_model

from api.features import FEATURES

# 실제 HDFS_v1 블록 두 개 (0이 아닌 이벤트만 적음)
EXAMPLE_NORMAL = {
    "block_id": "blk_-1608999687919862906",
    "counts": {"E3": 203, "E5": 10, "E6": 7, "E9": 3, "E11": 3, "E16": 4, "E18": 4,
               "E21": 10, "E22": 1, "E23": 10, "E25": 4, "E26": 10},
    "batch": 1,
}
EXAMPLE_ANOMALY = {
    "block_id": "blk_-3544583377289625738",
    "counts": {"E3": 203, "E5": 3, "E9": 3, "E11": 3, "E20": 1, "E21": 3, "E22": 1,
               "E23": 3, "E26": 3},
    "batch": 1,
}

# 모델이 아는 템플릿 E1~E29 (학습 특징과 같은 순서). 판정에 넣는 모양
# 미지 템플릿 예 (E30 은 학습 목록에 없음) → 202 보류
EXAMPLE_UNKNOWN = {
    "block_id": "blk_-1608999687919862906",
    "counts": {"E3": 203, "E5": 10, "E26": 10, "E30": 2},
    "batch": 1,
}

Counts = create_model(
    "Counts",
    __config__=ConfigDict(extra="forbid"),
    **{name: (int, Field(default=0, ge=0)) for name in FEATURES},
)

TEMPLATE_PATTERN = r"^E[1-9][0-9]*$"
TemplateKey = Annotated[str, StringConstraints(pattern=TEMPLATE_PATTERN)]
NonNegInt = Annotated[int, Field(ge=0)]
_KNOWN = set(FEATURES)


def _template_no(key: str) -> int:
    return int(re.sub(r"\D", "", key))


def split_counts(counts: dict[str, int]) -> tuple[dict[str, int], dict[str, int]]:
    """(아는 템플릿 E1~E29, 모르는 템플릿 중 값이 0보다 큰 것)으로 나눈다."""
    known = {k: v for k, v in counts.items() if k in _KNOWN}
    unknown = {k: v for k, v in sorted(counts.items(), key=lambda kv: _template_no(kv[0]))
               if k not in _KNOWN and v > 0}
    return known, unknown


class PredictRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={"examples": [EXAMPLE_NORMAL, EXAMPLE_ANOMALY, EXAMPLE_UNKNOWN]},
    )

    block_id: str = Field(min_length=1, description="HDFS 블록 ID")
    counts: dict[TemplateKey, NonNegInt] = Field(
        description="템플릿별 등장 횟수. 키는 E+숫자, 값은 0 이상 정수. 없는 이벤트는 0. "
                    "E1~E29 밖의 템플릿(예: E30)이 0보다 크면 판정을 보류(202)한다")
    batch: int | None = Field(default=None, ge=1, description="배치 번호 (1~4, 송신기가 채움). 배치에 속하지 않은 판정은 비워 둔다")


class PredictResponse(BaseModel):
    block_id: str
    status: Literal["ok"] = Field(default="ok", description="판정함")
    anomaly_prob: float = Field(description="이상일 확률 (0~1)")
    is_anomaly: bool = Field(description="anomaly_prob >= threshold")
    model_version: str
    threshold: float


class HeldResponse(BaseModel):
    """미지 템플릿이 있어 판정을 보류한 응답 (HTTP 202). predictions 에 넣지 않아 경보율에 섞이지 않는다."""
    block_id: str
    status: Literal["held"] = "held"
    reason: Literal["unknown_template"] = "unknown_template"
    unknown_templates: list[str] = Field(description="학습에 없던 템플릿 (값이 0보다 큰 것)")
    anomaly_prob_known: float = Field(description="아는 템플릿만으로 계산한 참고값. 알림·경보율에 쓰지 않음")
    is_anomaly: None = Field(default=None, description="보류라 판정 없음")
    model_version: str
    threshold: float


class BatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[PredictRequest] = Field(min_length=1, max_length=1000)
    save: bool = Field(default=False, description="True면 predictions 표에도 저장 (기본은 저장 안 함)")


class BatchResponse(BaseModel):
    count: int
    anomalies: int
    held: int = Field(default=0, description="미지 템플릿으로 보류한 건수")
    results: list[PredictResponse | HeldResponse]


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
