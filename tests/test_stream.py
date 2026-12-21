"""① 로그 단위 파이프라인 시험: 종료 규칙(block_rules), 로그 단위 평가(stream_eval), 비교(stream_compare),
오류 사례(error_cases), 학습·등록·게이트(stream_train). 합성 로그와 임시 SQLite MLflow 로 돈다 (원본 데이터 불필요).

    python -m unittest tests.test_stream -v
"""
from __future__ import annotations

import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd

# training 은 setUpModule 에서 불러온다. 모듈을 읽는 시점에 training.config 를 먼저 불러 버리면
# test_part1_contract 가 DATA_DIR·MLFLOW_TRACKING_URI 를 임시 폴더로 바꾸지 못해 실제 data/·mlflow.db 를 덮어쓴다.
C = FEATURES = BlockRules = block_rules_params = close_point = decide = None
REASON_AFTER_DELETE = REASON_END_OF_STREAM = REASON_IDLE = REASON_SILENCE = None


def setUpModule():
    global C, FEATURES, BlockRules, block_rules_params, close_point, decide
    global REASON_AFTER_DELETE, REASON_END_OF_STREAM, REASON_IDLE, REASON_SILENCE
    from training import config as C
    from training.block_rules import (REASON_AFTER_DELETE, REASON_END_OF_STREAM, REASON_IDLE, REASON_SILENCE,
                                      BlockRules, block_rules_params, close_point, decide)
    from training.features import FEATURES

NORMAL = ["E22"] + ["E5"] * 3 + ["E11"] * 3 + ["E9"] * 3 + ["E26"] * 3      # 쓰기 완료 (13줄)
DELETE = ["E23"] * 3 + ["E21"] * 3


class BlockRulesTests(unittest.TestCase):
    def test_decide_by_stage(self):
        self.assertIsNone(decide({"E5": 1}, 1000, 1599))
        d = decide({"E5": 1}, 1000, 1600)
        self.assertEqual((d.close, d.alert, d.reason, d.close_ts), (True, True, REASON_SILENCE, 1600))
        stored = {"E26": 3}
        self.assertIsNone(decide(stored, 0, 86_399))
        self.assertEqual(decide(stored, 0, 86_400).reason, REASON_IDLE)
        self.assertFalse(decide(stored, 0, 86_400).alert)
        deleted = {"E26": 3, "E21": 3}
        self.assertIsNone(decide(deleted, 0, 1799))
        self.assertEqual(decide(deleted, 0, 1800).reason, REASON_AFTER_DELETE)

    def test_missing_time_is_not_zero(self):
        with self.assertRaises(ValueError):
            decide({"E5": 1}, None, 100)

    def test_close_point(self):
        ev = NORMAL + DELETE
        ts = [0] * 13 + [40_000] * 6                     # 쓰기와 삭제 사이 11시간: 닫지 않는다
        cp = close_point(ev, ts)
        self.assertEqual((cp.index, cp.reason, cp.late_lines), (18, REASON_AFTER_DELETE, 0))
        cp = close_point(["E22", "E5", "E5"], [0, 1, 700])  # 쓰기 중 699초 공백 → 1번째 줄 뒤 무로그 경보
        self.assertEqual((cp.index, cp.reason, cp.late_lines, cp.close_ts), (1, REASON_SILENCE, 1, 601))
        cp = close_point(ev + ["E20"], ts + [40_000 + 1900])  # 삭제 뒤 1,900초에 온 줄은 닫힌 뒤 줄
        self.assertEqual((cp.index, cp.late_lines), (18, 1))
        self.assertEqual(close_point(NORMAL, [0] * 13, end_of_stream=False).reason, REASON_END_OF_STREAM)
        self.assertIsNone(close_point([], []))

    def test_params_and_custom_rules(self):
        self.assertEqual(block_rules_params()[C.PARAM_BLOCK_CLOSE_SEC], C.BLOCK_CLOSE_SEC)
        self.assertIsNone(decide({"E5": 1}, 0, 200, BlockRules(write_silence_sec=300)))
        self.assertTrue(decide({"E5": 1}, 0, 300, BlockRules(write_silence_sec=300)).alert)


# ---------------------------------------------------------------------------
# 합성 데이터: 정상 / 규칙(E7) 이상 / 무로그(Type 3) 이상 / 삭제 단계 E20 이상
# ---------------------------------------------------------------------------
def _make_data(n_blocks: int = 100, seed: int = 0) -> tuple[pd.DataFrame, pd.DataFrame]:
    rng = np.random.default_rng(seed)
    kinds = rng.choice(["normal", "rule", "silence", "late"], size=n_blocks, p=[0.7, 0.1, 0.1, 0.1])
    lines, train = [], []
    for i, kind in enumerate(kinds):
        b, t0 = f"blk_{i}", i * 30
        if kind == "normal":   # 정상 일부에도 E20 이 있어 E20 은 즉시 경보 규칙이 되지 않는다
            seq = [(e, t0) for e in NORMAL] + [(e, t0 + 20_000) for e in DELETE + ["E20"] * (i % 4 == 0)]
        elif kind == "rule":
            seq = [(e, t0) for e in ["E22", "E5", "E7"] + NORMAL[2:]] + [(e, t0 + 20_000) for e in DELETE]
        elif kind == "silence":
            seq = [("E22", t0), ("E5", t0)]
        else:
            seq = [(e, t0) for e in NORMAL] + [(e, t0 + 20_000) for e in DELETE + ["E20"]]
        lines += [(t, b, e) for e, t in seq]
        counts = pd.Series([e for e, _ in seq]).value_counts()
        train.append({C.RAW_ID_COLUMN: b, C.RAW_LABEL_COLUMN: "Success" if kind == "normal" else "Fail",
                      C.RAW_TYPE_COLUMN: {"normal": None, "rule": 31, "silence": 3, "late": 5}[kind],
                      **{e: int(counts.get(e, 0)) for e in FEATURES}})
    lines.sort(key=lambda x: x[0])
    events = pd.DataFrame([{"line_no": k + 1, "ts": t, "block_id": b, "event_id": e, "level": "INFO",
                            "component": "x"} for k, (t, b, e) in enumerate(lines)]).astype({"ts": "Int64"})
    return events, pd.DataFrame(train)


class StreamPipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # 다른 시험 모듈과 한 프로세스에서 돌아도 서로의 파일·MLflow 를 건드리지 않게 config 경로를 이 클래스 안에서만 바꾼다
        cls.tmp = Path(tempfile.mkdtemp(prefix="stream_test_"))
        data = cls.tmp / "data"
        paths = {"DATA_DIR": data, "PARSED_DIR": data / "parsed", "TRAIN_EVENTS_FILE": data / "parsed" / "train_events.parquet",
                 "PARSE_SUMMARY_FILE": data / "parsed" / "parse_summary.json", "OCCURRENCE_SPLIT_DIR": data / "occurrence_split",
                 "TRAIN_FILE": data / "occurrence_split" / "train.csv", "RULES_DIR": data / "rules",
                 "RULES_FILE": data / "rules" / "rules.json", "SNAPSHOT_DIR": data / "snapshots",
                 "TEMPLATE_FILE": data / "preprocessed" / "HDFS.log_templates.csv", "REPORT_DIR": cls.tmp / "reports",
                 "MLFLOW_TRACKING_URI": f"sqlite:///{(cls.tmp / 'mlflow.db').as_posix()}"}
        cls.patcher = mock.patch.multiple(C, **paths)
        cls.patcher.start()
        from training.rules import build_rules, save_rules
        from training.features import load_split
        from training.snapshot import build_snapshot
        cls.events, train = _make_data()
        C.PARSED_DIR.mkdir(parents=True, exist_ok=True)
        C.OCCURRENCE_SPLIT_DIR.mkdir(parents=True, exist_ok=True)
        cls.events.to_parquet(C.TRAIN_EVENTS_FILE, index=False)
        C.PARSE_SUMMARY_FILE.write_text(json.dumps({"template_dict": {"version": "test"}}), encoding="utf-8")
        train.to_csv(C.TRAIN_FILE, index=False)
        save_rules(build_rules(load_split(C.TRAIN_FILE)), C.RULES_FILE)
        cls.snapshot, _ = build_snapshot(C.TRAIN_EVENTS_FILE, C.TRAIN_FILE, C.SNAPSHOT_DIR / "20261216", "20261216")
        C.TEMPLATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        C.TEMPLATE_FILE.write_text("EventId,EventTemplate\nE5,[*]Receiving block[*]src:[*]dest:[*]\n",
                                   encoding="utf-8")

    @classmethod
    def tearDownClass(cls):
        cls.patcher.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_baseline_a_rules_and_silence(self):
        from training.stream_eval import build_replay, evaluate_stream
        rp = build_replay()
        tab, _ = evaluate_stream(rp)
        row = tab.iloc[0]
        self.assertTrue(np.isnan(row["threshold"]))
        valid = rp.blocks
        # 검증 구간의 rule·silence 이상은 모두 잡고, late(E20) 이상은 규칙만으로는 못 잡는다
        types = valid["type"]
        b = rp.block_results(np.zeros(len(rp.rows)), None)
        self.assertTrue(b.loc[types.isin([31, 3]), "alert"].all())
        self.assertFalse(b.loc[types == 5, "alert"].any())
        self.assertEqual(row["false_alerts_per_1k_normal"], 0)
        self.assertTrue((b.loc[types == 3, "alert_reason"] == "silence").all())
        self.assertEqual(int(row["alerts_model"]), 0)

    def test_choose_threshold(self):
        from training.stream_eval import choose_threshold
        t = pd.DataFrame({"threshold": [0.1, 0.5, 0.9], "false_alerts_per_1k_normal": [80, 30, 5],
                          "cost": [10, 20, 20], "detect_delay_logs_p50": [1, 3, 2], "fn": [0, 1, 2], "fp": [10, 0, 0]})
        self.assertEqual(choose_threshold(t)["threshold"], 0.9)          # 예산 안 비용 같으면 지연 짧은 쪽
        self.assertIsNone(choose_threshold(t, budget=1)["threshold"])
        self.assertEqual(choose_threshold(t, fn_weight=1)["threshold"], 0.5)

    def test_compare_outputs(self):
        from training.stream_compare import run_compare
        out = self.tmp / "cmp"
        s = run_compare(self.snapshot, out_dir=out, model_types=("logreg",), use_mlflow=True)
        for f in ("comparison.csv", "thresholds.csv", "thresholds.png", "types.csv", "error_cases.csv", "summary.json"):
            self.assertTrue((out / f).exists(), f)
        configs = {c["config"] for c in s["configs"]}
        self.assertEqual(configs, {"baseline_a", "baseline_b", "candidate_logreg"})
        self.assertIn("parent", s["mlflow_runs"])
        th = pd.read_csv(out / "thresholds.csv")
        self.assertEqual(len(th[th["config"] == "candidate_logreg"]), len(C.STREAM_THRESHOLDS))

    def test_error_cases_columns(self):
        from training.error_cases import COLUMNS, build_error_cases
        from training.stream_eval import build_replay
        rp = build_replay()
        p = np.zeros(len(rp.rows))
        b = rp.block_results(p, None)
        cases = build_error_cases(rp, b, p, None)
        self.assertEqual(list(cases.columns), COLUMNS)
        self.assertTrue((cases["kind"] == "미탐").all())                  # 기준선 A: late(Type 5) 미탐
        self.assertLessEqual(len(cases), 3 * cases["group"].nunique())

    def test_train_register_and_gate(self):
        from training import registry
        from training.stream_train import train_stream_and_register
        res = train_stream_and_register("logreg", snapshot_path=self.snapshot)
        v = res["version"]
        mv = registry.get_client().get_model_version(C.MODEL_NAME, v)
        self.assertEqual(mv.tags[C.TAG_PIPELINE], "stream")
        self.assertEqual(mv.tags["features"], "stream")
        self.assertEqual(registry.status()["challenger"], v)
        os.environ.pop("STREAM_SERVING_READY", None)
        g = registry.gate_detail(v)                                       # pipeline=stream → 로그 단위 게이트
        self.assertEqual(g["pipeline"], "stream")
        self.assertEqual(g["decision"], C.GATE_REJECT)
        self.assertIn("STREAM_SERVING_READY", g["reason"])
        os.environ["STREAM_SERVING_READY"] = "1"
        try:
            self.assertEqual(registry.gate(v), C.GATE_PROMOTE)
            registry.promote(v)
            v2 = train_stream_and_register("logreg", snapshot_path=self.snapshot, threshold=0.5)["version"]
            g2 = registry.gate_detail(v2)
            self.assertEqual(g2["champion_version"], v)
            self.assertIsNotNone(g2["champion"])
        finally:
            os.environ.pop("STREAM_SERVING_READY", None)


if __name__ == "__main__":
    unittest.main()
