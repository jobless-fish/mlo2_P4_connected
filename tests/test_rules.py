"""① 즉시 경보 규칙 시험 (training/rules.py). 원본 데이터 없이 1초 안에 끝난다.

    python -m unittest tests.test_rules -v
"""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd

# training 은 setUpModule 에서 불러온다. 모듈을 읽는 시점에 training.config 를 먼저 불러 버리면
# test_part1_contract 가 DATA_DIR·MLFLOW_TRACKING_URI 를 임시 폴더로 바꾸지 못해 실제 data/·mlflow.db 를 덮어쓴다.
C = FEATURES = RuleSet = build_rules = extract_rules = rules_hash = save_rules = None


def setUpModule():
    global C, FEATURES, RuleSet, build_rules, extract_rules, rules_hash, save_rules
    from training import config as C
    from training.features import FEATURES
    from training.rules import RuleSet, build_rules, extract_rules, rules_hash, save_rules


def _frame(rows: list[tuple[dict, int]]) -> pd.DataFrame:
    """[(이벤트 개수, 정답), ...] → 팀 열 표 (seq 순)."""
    data = []
    for i, (counts, label) in enumerate(rows):
        row = {C.ID_COLUMN: f"blk_{i}", C.SEQ_COLUMN: i, **{e: 0 for e in FEATURES}, C.LABEL_COLUMN: label}
        row.update(counts)
        data.append(row)
    return pd.DataFrame(data)


class ExtractRulesTests(unittest.TestCase):
    def test_only_anomaly_events_are_rules(self):
        df = _frame([({"E5": 3, "E7": 1}, 1),     # E7: 이상에만
                     ({"E5": 3, "E9": 1}, 1),     # E9: 정상에도 나옴 → 규칙 아님
                     ({"E5": 3, "E9": 3}, 0)])
        self.assertEqual(extract_rules(df), ["E7"])

    def test_min_anomaly_blocks(self):
        df = _frame([({"E7": 1}, 1), ({"E7": 1, "E13": 1}, 1), ({"E5": 1}, 0)])
        self.assertEqual(extract_rules(df, min_anomaly_blocks=2), ["E7"])

    def test_validation_blocks_are_not_used(self):
        # 앞 8개 = 학습, 뒤 2개 = 검증 (time_split 0.8). E29 는 검증 이상 블록에만 → 규칙에 들어가면 안 된다
        rows = [({"E5": 3}, 0)] * 7 + [({"E7": 1}, 1)] + [({"E29": 1}, 1), ({"E5": 3}, 0)]
        rules = build_rules(_frame(rows))
        self.assertEqual(rules["events"], ["E7"])
        self.assertEqual(rules["source"]["learn_blocks"], 8)
        self.assertEqual(rules["source"]["valid_blocks_not_used"], 2)
        self.assertEqual(rules["source"]["learn_seq_range"], [0, 7])
        self.assertIn("E29", rules["plan_diff"]["missing_from_plan"])
        self.assertEqual(rules["plan_diff"]["missing_detail"]["E29"]["valid_anomaly_blocks"], 1)

    def test_rule_in_valid_normal_is_reported(self):
        rows = [({"E5": 3}, 0)] * 7 + [({"E7": 1}, 1)] + [({"E7": 1}, 0), ({"E5": 3}, 0)]
        self.assertEqual(build_rules(_frame(rows))["per_event"]["E7"]["valid_normal_blocks"], 1)

    def test_empty_or_missing_label_raises(self):
        with self.assertRaises(ValueError):
            extract_rules(_frame([]).reindex(columns=FEATURES + [C.LABEL_COLUMN]))
        df = _frame([({"E7": 1}, 1)])
        df[C.LABEL_COLUMN] = df[C.LABEL_COLUMN].astype("float")
        df.loc[0, C.LABEL_COLUMN] = float("nan")
        with self.assertRaises(ValueError):
            extract_rules(df)


class RuleSetTests(unittest.TestCase):
    def setUp(self):
        rows = [({"E5": 3}, 0)] * 7 + [({"E7": 1, "E27": 1}, 1)] + [({"E5": 3}, 0)] * 2
        self.rules = build_rules(_frame(rows))
        self.path = Path(tempfile.mkdtemp(prefix="rules_test_")) / "rules.json"

    def test_save_and_load(self):
        save_rules(self.rules, self.path)
        rs = RuleSet.load(self.path)
        self.assertTrue(rs.match("E7") and rs.match("E27"))
        self.assertFalse(rs.match("E5") or rs.match(C.UNKNOWN_EVENT))
        self.assertEqual(rs.reason("E7"), "rule:E7")
        self.assertEqual(rs.rules_hash, rules_hash(["E27", "E7"]))   # 순서와 무관

    def test_tampered_file_is_rejected(self):
        bad = dict(self.rules, events=["E7"])                        # 해시와 안 맞음
        with self.assertRaises(ValueError):
            RuleSet.from_dict(bad)
        with self.assertRaises(ValueError):
            RuleSet.from_dict(dict(self.rules, events=["E99"], rules_hash=rules_hash(["E99"])))
        with self.assertRaises(ValueError):
            RuleSet.from_dict(dict(self.rules, format=99))

    def test_json_is_plain(self):
        save_rules(self.rules, self.path)
        data = json.loads(self.path.read_text(encoding="utf-8"))
        self.assertEqual(data["events"], ["E7", "E27"])


if __name__ == "__main__":
    unittest.main()
