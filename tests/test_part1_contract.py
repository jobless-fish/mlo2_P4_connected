"""① 데이터·모델 계약 시험 (명세서 6-1, 6-2).

작은 합성 데이터와 임시 SQLite MLflow 로 실제 함수를 돌려, ③·②·④ 가 기대하는
반환 타입과 별칭 이동을 확인한다. 원본 데이터·MLflow 서버 없이 1~2분 안에 끝난다.

    python -m unittest tests.test_part1_contract -v
"""
from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

_TMP = Path(tempfile.mkdtemp(prefix="part1_test_"))
os.environ["DATA_DIR"] = str(_TMP / "data")
os.environ["MLFLOW_TRACKING_URI"] = f"sqlite:///{(_TMP / 'mlflow.db').as_posix()}"
os.environ["PROJECT_DIR"] = str(_TMP)

from training import config as C  # noqa: E402
from training import registry  # noqa: E402
from training.features import FEATURES, assert_no_leakage, to_xy  # noqa: E402
from training.train import run, train_and_register  # noqa: E402


def _make_train(n: int = 6000, seed: int = 0) -> Path:
    """E20 이 나오면 이상인 단순 규칙의 합성 데이터 (이상 약 3%)."""
    rng = np.random.default_rng(seed)
    X = rng.poisson(1.0, size=(n, len(FEATURES)))
    y = (rng.random(n) < 0.03).astype(int)
    X[:, FEATURES.index("E20")] = 0                 # 정상 블록에는 E20 이 없고
    X[y == 1, FEATURES.index("E20")] = rng.integers(2, 6, size=int(y.sum()))   # 이상 블록에만 나온다
    df = pd.DataFrame(X, columns=FEATURES)
    df.insert(0, C.SEQ_COLUMN, np.arange(n))
    df.insert(0, C.ID_COLUMN, [f"blk_{i}" for i in range(n)])
    df[C.LABEL_COLUMN] = y
    C.DATA_DIR.mkdir(parents=True, exist_ok=True)
    df.to_csv(C.TRAIN_FILE, index=False)
    return C.TRAIN_FILE


class Part1ContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _make_train()

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(_TMP, ignore_errors=True)

    def test_1_features(self):
        self.assertEqual(FEATURES, [f"E{i}" for i in range(1, 30)])
        with self.assertRaises(ValueError):
            assert_no_leakage(["E1", "Type"])
        X, y = to_xy(pd.read_csv(C.TRAIN_FILE))
        self.assertEqual(list(X.columns), FEATURES)
        self.assertNotIn(C.LABEL_COLUMN, X.columns)

    def test_2_contract_flow(self):
        # 첫 모델: 문자열 버전, gate = "promote"
        v1 = run("logreg")
        self.assertIsInstance(v1, str)
        self.assertEqual(registry.gate(v1), "promote")
        self.assertIsNone(registry.promote(v1))
        self.assertEqual(registry.status()["champion"], v1)

        # 같은 수준 이상의 모델: 승격, 기존은 previous
        v2 = run("random_forest")
        self.assertEqual(registry.gate(v2), "promote")
        registry.promote(v2)
        self.assertEqual(registry.status(), {"champion": v2, "previous": v1, "challenger": None})

        # 정답 섞은 모델: reject(ver) 인자 1개, 사유 태그 유지
        v3 = train_and_register("logreg", shuffle_labels=True)["version"]
        self.assertEqual(registry.gate(v3), "reject")
        registry.reject(v3)
        mv3 = registry.get_client().get_model_version(C.MODEL_NAME, v3)
        self.assertEqual(mv3.tags[C.TAG_STATUS], "rejected")
        self.assertTrue(mv3.tags[C.TAG_GATE_REASON])
        self.assertEqual(registry.status()["champion"], v2)

        # 지표 이름은 접두사 없음 (③ 승격 알림이 run metrics 의 f1 을 읽음)
        mv2 = registry.get_client().get_model_version(C.MODEL_NAME, v2)
        metrics = registry.get_client().get_run(mv2.run_id).data.metrics
        for name in C.METRICS:
            self.assertIn(name, metrics)

        # 시연용 나쁜 모델: 문자열 버전, 기존 champion → previous
        bad = registry.make_bad_model()
        self.assertIsInstance(bad, str)
        self.assertEqual(registry.status()["champion"], bad)
        self.assertEqual(registry.status()["previous"], v2)

        # 롤백: 되돌린 버전(str), previous 비움, 두 번째 롤백은 RuntimeError
        self.assertEqual(registry.rollback(), v2)
        self.assertEqual(registry.status()["previous"], None)
        with self.assertRaises(RuntimeError):
            registry.rollback()

        # ②·④ 용 로더
        model, version, threshold = registry.load_champion()
        self.assertEqual(version, v2)
        self.assertIsInstance(threshold, float)
        self.assertTrue(hasattr(model, "predict_proba"))


if __name__ == "__main__":
    unittest.main()
