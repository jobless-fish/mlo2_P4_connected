"""특징 목록 계약 시험 (팀 공통 명세서 6-2, 부록 A data.features).

API 이미지는 api/ 폴더만 담으므로 api/features.py에 목록을 따로 둔다.
대신 이 시험이 ①의 training.features.FEATURES와 같은지 확인한다.
①의 코드가 아직 없으면 그 비교만 건너뛴다.

    python -m pytest tests/test_features_contract.py -q
"""

import importlib

import pytest

from api.features import FEATURES
from api.schemas import Counts

SPEC_FEATURES = [f"E{i}" for i in range(1, 30)]  # 명세서 부록 A
FORBIDDEN = {"Type", "Label", "BlockId", "block_id", "seq", "label", "batch", "anomaly_type"}


def test_api_features_match_spec():
    assert FEATURES == SPEC_FEATURES


def test_no_forbidden_feature():
    assert not FORBIDDEN & set(FEATURES)


def test_request_schema_fields_follow_features():
    assert list(Counts.model_fields) == FEATURES


def test_api_features_match_part1():
    try:
        part1 = importlib.import_module("training.features")
    except ImportError:
        pytest.skip("① training.features 가 아직 없음")
    assert hasattr(part1, "FEATURES"), "명세서 16-4: ①이 FEATURES 이름을 제공해야 함"
    assert list(part1.FEATURES) == FEATURES
