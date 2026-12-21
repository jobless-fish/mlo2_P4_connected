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

import sys  # noqa: E402

if "training.config" in sys.modules:
    # 다른 시험 모듈이 training 을 먼저 불러왔으면 아래 경로 바꾸기가 먹지 않아 실제 data/·mlflow.db 를 덮어쓴다
    raise unittest.SkipTest("training.config 가 이미 로드됨: 이 모듈만 따로 실행하세요 "
                            "(python -m unittest tests.test_part1_contract)")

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
    C.TRAIN_FILE.parent.mkdir(parents=True, exist_ok=True)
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

    def test_3_until_day(self):
        """계약 v2: run(model_type, until_day=None). 일차를 주면 train.csv + day_01~N 으로 학습."""
        from training.dataset import load_training_data, parse_until_day
        base = pd.read_csv(C.TRAIN_FILE)
        start = int(base[C.SEQ_COLUMN].max()) + 1
        for d in (1, 2):   # 합성 day 파일 (seq 이어짐, day 열 있음)
            day = base.sample(500, random_state=d).copy()
            day[C.SEQ_COLUMN] = np.arange(start, start + 500)
            start += 500
            day[C.DAY_COLUMN] = d
            day.to_csv(C.DATA_DIR / C.DAY_FILE_PATTERN.format(day=d), index=False)

        self.assertIsNone(parse_until_day(None))
        self.assertEqual(parse_until_day("02"), 2)
        for bad in ("drift", "11", -1):
            with self.assertRaises(ValueError):
                parse_until_day(bad)
        with self.assertRaises(FileNotFoundError):
            load_training_data(3)
        df = load_training_data("02")
        self.assertEqual(len(df), len(base) + 1000)
        self.assertNotIn(C.DAY_COLUMN, df.columns)
        self.assertTrue(df[C.SEQ_COLUMN].is_monotonic_increasing)

        ver = run("logreg", until_day="02")
        self.assertIsInstance(ver, str)
        mv = registry.get_client().get_model_version(C.MODEL_NAME, ver)
        self.assertEqual(mv.tags[C.TAG_TRAIN_UNTIL_DAY], "2")
        self.assertIn("day_01~02", mv.tags[C.TAG_VERSION_REASON])
        self.assertIn(registry.gate(ver), ("promote", "reject"))   # 같은 범위의 검증 구간으로 채점

    def _retrain_folder(self, name: str = "retrain/batch_01") -> Path:
        """④ monitoring.retrain_data.save 와 같은 형식의 폴더 (seq 없음, Features·label_source 있음)."""
        import json
        base = pd.read_csv(C.TRAIN_FILE).drop(columns=[C.SEQ_COLUMN])
        base.insert(1, "batch", 1)
        base.insert(3, "label_source", "champion")
        base["Features"] = "[E5,E22]"
        folder = C.DATA_DIR / name
        folder.mkdir(parents=True, exist_ok=True)
        base.iloc[:4000].to_csv(folder / C.RETRAIN_LEARN_NAME, index=False)
        base.iloc[4000:].to_csv(folder / C.RETRAIN_VAL_NAME, index=False)
        (folder / C.RETRAIN_SUMMARY_NAME).write_text(
            json.dumps({"learn_range": "test1 앞 4,000블록", "val_range": "test1 뒤 2,000블록"}, ensure_ascii=False),
            encoding="utf-8")
        return folder

    def test_4_retrain_dir(self):
        """재학습 폴더를 주면 learn.csv 로 학습하고 val.csv 로 심사한다. 안 주면 최초 학습과 같다."""
        from unittest import mock
        client = registry.get_client()
        folder = self._retrain_folder()

        first = run("logreg")                                  # 최초 학습 경로: 재학습 폴더가 있어도 쓰지 않는다
        mv = client.get_model_version(C.MODEL_NAME, first)
        self.assertEqual(mv.tags[C.TAG_RETRAIN_DIR], "none")
        params = client.get_run(mv.run_id).data.params
        self.assertEqual((params["train_data"], params["train_rows"], params["valid_rows"]), ("train.csv", "4800", "1200"))
        registry.promote(first)

        ver = run("logreg", retrain_dir=folder)
        mv = client.get_model_version(C.MODEL_NAME, ver)
        self.assertEqual(mv.tags[C.TAG_RETRAIN_DIR], "retrain/batch_01")   # PC·컨테이너 경로가 달라도 같은 이름
        self.assertEqual(mv.tags[C.TAG_TRAIN_RANGE], "test1 앞 4,000블록")
        params = client.get_run(mv.run_id).data.params
        self.assertEqual((params["train_rows"], params["valid_rows"]), ("4000", "2000"))
        self.assertEqual(registry.status()["champion"], first)             # 학습만으로는 champion 이 안 바뀐다

        # 두 모델 모두 val.csv 의 2,000블록으로 채점한다
        seen, real = [], registry.score_version
        with mock.patch.object(registry, "score_version",
                               side_effect=lambda v, X, y: seen.append((v, len(X))) or real(v, X, y)):
            registry.gate(ver)
        self.assertEqual(seen, [(ver, 2000), (first, 2000)])

        # 재학습 모델이 champion 이고 폴더가 바뀌어도 시연용 나쁜 모델은 만들 수 있다. 심사는 멈춘다
        registry.promote(ver)
        val = pd.read_csv(folder / C.RETRAIN_VAL_NAME)
        val.iloc[:-1].to_csv(folder / C.RETRAIN_VAL_NAME, index=False)
        with self.assertRaisesRegex(ValueError, "바뀌었습니다"):
            registry.gate(ver)
        registry.make_bad_model()
        self.assertEqual(registry.rollback(), ver)

    def test_6_alert_budget_counts_false_alerts_only(self):
        """이상이 많은 구간에서 다 맞힌 모델은 통과하고, 정상 블록에 경보를 많이 낸 모델은 떨어진다."""
        from unittest import mock
        from training.train import evaluate
        y = np.array([1] * 100 + [0] * 900)
        perfect = evaluate(y, y.astype(float))
        self.assertEqual((perfect["alerts_per_1k"], perfect["false_alerts_per_1k_normal"]), (100.0, 0.0))
        noisy_p = y.astype(float)
        noisy_p[100:145] = 1.0                                              # 정상 900개 중 45개 오경보 = 50/1k
        noisy = evaluate(y, noisy_p)
        self.assertAlmostEqual(noisy["false_alerts_per_1k_normal"], 50.0)
        no_normal = evaluate(np.ones(10, dtype=int), np.ones(10))
        ver = run("logreg")
        for scores, want in ((perfect, "promote"), (noisy, "reject"), (no_normal, "reject")):
            with mock.patch.object(registry, "score_version", return_value=scores):
                self.assertEqual(registry.gate(ver), want)

    def test_7_select_initial_model(self):
        """4종을 비교해 서빙할 수 있는 모델 중 비용이 가장 낮은 것을 등록한다. auto 는 재학습 데이터에서 다시 비교한다."""
        from unittest import mock
        from training import compare as M

        def row(name, fn, fp, f1, serving):
            return {"model_type": name, "fn": fn, "fp": fp, "cost": fn * C.COST_FN_WEIGHT + fp, "f1": f1, "pr_auc": 0.9,
                    "serving": serving}
        # 비용이 우선 (F1 은 logreg 가 높아도 미탐이 많으면 진다). 서빙 못 하는 xgboost 는 1등이어도 고르지 않는다
        table = pd.DataFrame([row("xgboost", 0, 0, 1.0, False), row("logreg", 3, 0, 0.99, True),
                              row("random_forest", 0, 20, 0.95, True)])
        chosen, why = M.pick(table)
        self.assertEqual(chosen, "random_forest")
        self.assertIn("미탐 0", why)
        tie = pd.DataFrame([row("logreg", 0, 5, 0.97, True), row("random_forest", 0, 5, 0.98, True)])
        self.assertEqual(M.pick(tie)[0], "random_forest")                   # 비용이 같으면 F1
        with self.assertRaises(ValueError):
            M.pick(table[~table["serving"]])

        # 실제 흐름: 비교 → 고른 종류로 등록 → 비교 실행과 버전이 서로 이어진다
        client = registry.get_client()
        with mock.patch.object(C, "MODEL_TYPES", C.SERVING_MODEL_TYPES):
            res = M.select_initial(promote=True, out_dir=_TMP / "reports")
        run_ = client.get_run(res["selected_from"])
        self.assertEqual(run_.data.tags["selected_model"], res["model_type"])
        mv = client.get_model_version(C.MODEL_NAME, res["version"])
        self.assertEqual(mv.tags[C.TAG_SELECTED_FROM], res["selected_from"])
        self.assertIn("비교로 선택", mv.tags[C.TAG_VERSION_REASON])
        with mock.patch.object(M, "compare", return_value=tie):              # 4종이 다 없으면 고르지 않는다
            with self.assertRaisesRegex(RuntimeError, "xgboost"):
                M.select_initial(out_dir=_TMP / "reports")

        # auto: champion 종류와 상관없이 재학습 데이터에서 비교해 더 좋은 종류로 학습한다
        folder = self._retrain_folder("retrain/batch_07")
        for best, other in (("random_forest", "logreg"), ("logreg", "random_forest")):
            registry.promote(run(other))
            table = pd.DataFrame([row(best, 0, 1, 0.99, True), row(other, 1, 0, 0.98, True)])
            with mock.patch("training.train.compare_serving", return_value=table) as cmp:
                ver = run(C.MODEL_TYPE_AUTO, retrain_dir=folder)
            self.assertEqual((len(cmp.call_args.args[0]), len(cmp.call_args.args[2])), (4000, 2000))   # learn / val
            mv = client.get_model_version(C.MODEL_NAME, ver)
            self.assertEqual(mv.tags[C.TAG_MODEL_TYPE], best)
            self.assertIn("비교로 선택", mv.tags[C.TAG_VERSION_REASON])
            files = [f.path for f in client.list_artifacts(mv.run_id, "evaluation")]
            self.assertIn("evaluation/model_candidates.csv", files)

        from training.train import compare_serving
        X, y = to_xy(pd.read_csv(C.TRAIN_FILE))
        real = compare_serving(X[:4000], y[:4000], X[4000:], y[4000:])
        self.assertEqual(sorted(real["model_type"]), sorted(C.SERVING_MODEL_TYPES))
        self.assertTrue((real["cost"] == real["fn"] * C.COST_FN_WEIGHT + real["fp"]).all())

    def test_5_retrain_dir_errors(self):
        from training.dataset import load_retrain
        with self.assertRaises(FileNotFoundError):
            run("logreg", retrain_dir="retrain/batch_99")
        folder = self._retrain_folder("retrain/batch_02")
        with self.assertRaises(ValueError):
            run("logreg", until_day=1, retrain_dir=folder)
        learn, val = (pd.read_csv(folder / n) for n in (C.RETRAIN_LEARN_NAME, C.RETRAIN_VAL_NAME))
        empty = val.astype({C.LABEL_COLUMN: "float"})
        empty.loc[0, C.LABEL_COLUMN] = np.nan
        for bad, why in ((empty, "0·1 이 아닌"), (learn.head(10), "겹치는"), (val.head(0), "블록이 없습니다"),
                         (val.drop(columns=["E7"]), "열이 없습니다")):
            bad.to_csv(folder / C.RETRAIN_VAL_NAME, index=False)
            with self.assertRaisesRegex(ValueError, why):
                load_retrain(folder)


if __name__ == "__main__":
    unittest.main()
