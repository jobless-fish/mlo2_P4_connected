"""① 중간 시점 스냅샷 시험 (training/snapshot.py). 원본 데이터 없이 몇 초 안에 끝난다.

    python -m unittest tests.test_snapshot -v
"""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd

# training 은 setUpModule 에서 불러온다. 모듈을 읽는 시점에 training.config 를 먼저 불러 버리면
# test_part1_contract 가 DATA_DIR·MLFLOW_TRACKING_URI 를 임시 폴더로 바꾸지 못해 실제 data/·mlflow.db 를 덮어쓴다.
C = FEATURES = block_table = build_snapshot = check_final_counts = collapse = load_snapshot = prefix_rows = None


def setUpModule():
    global C, FEATURES, block_table, build_snapshot, check_final_counts, collapse, load_snapshot, prefix_rows
    from training import config as C
    from training.features import FEATURES
    from training.snapshot import block_table, build_snapshot, check_final_counts, collapse, load_snapshot, prefix_rows


def _train(blocks: list[tuple[str, dict, int]]) -> pd.DataFrame:
    rows = []
    for i, (b, counts, label) in enumerate(blocks):
        rows.append({C.ID_COLUMN: b, C.SEQ_COLUMN: i, **{e: counts.get(e, 0) for e in FEATURES}, C.LABEL_COLUMN: label})
    return pd.DataFrame(rows)


def _events(lines: list[tuple[int, str, str]]) -> pd.DataFrame:
    """[(ts, block_id, event_id)] → 줄 표 (line_no 는 순서대로)."""
    return pd.DataFrame([{"line_no": i + 1, "ts": ts, "block_id": b, "event_id": e}
                         for i, (ts, b, e) in enumerate(lines)]).astype({"ts": "Int64"})


# 블록 a(정상): E22 → E5 → E5, 블록 b(이상): E5 → E7. 줄이 섞여 들어온다
EVENTS = [(100, "a", "E22"), (100, "b", "E5"), (101, "a", "E5"), (130, "b", "E7"), (160, "a", "E5"), (161, "x", "E5")]  # noqa: E501
TRAIN = [("a", {"E22": 1, "E5": 2}, 0), ("b", {"E5": 1, "E7": 1}, 1)]


class PrefixRowsTests(unittest.TestCase):
    def setUp(self):
        self.train = _train(TRAIN)
        self.blocks = block_table(self.train)

    def test_one_row_per_line_with_cumulative_counts(self):
        rows = prefix_rows(_events(EVENTS), self.blocks)
        a = rows[rows[C.ID_COLUMN] == "a"]
        self.assertEqual(a["E5"].tolist(), [0, 1, 2])
        self.assertEqual(a["E22"].tolist(), [1, 1, 1])
        self.assertEqual(a[C.N_EVENTS_COLUMN].tolist(), [1, 2, 3])
        self.assertEqual(a[C.ELAPSED_COLUMN].tolist(), [0, 1, 60])
        b = rows[rows[C.ID_COLUMN] == "b"]
        self.assertEqual(b[C.ELAPSED_COLUMN].tolist(), [0, 30])
        self.assertEqual(b[C.LABEL_COLUMN].tolist(), [1, 1])
        self.assertNotIn("x", rows[C.ID_COLUMN].tolist())          # train 에 없는 블록 줄은 빠진다
        self.assertTrue(check_final_counts(rows, self.train)["passed"])

    def test_split_follows_time_split(self):
        train = _train([(f"b{i}", {"E5": 1}, 0) for i in range(10)])
        blocks = block_table(train)
        self.assertEqual((blocks[C.SPLIT_COLUMN] == C.SPLIT_LEARN).sum(), 8)
        self.assertEqual(blocks.loc["b9", C.SPLIT_COLUMN], C.SPLIT_VALID)

    def test_unknown_lines_are_not_counted(self):
        rows = prefix_rows(_events(EVENTS + [(170, "a", C.UNKNOWN_EVENT)]), self.blocks)
        self.assertEqual(int((rows[C.ID_COLUMN] == "a").sum()), 3)

    def test_missing_ts_raises(self):
        ev = _events(EVENTS)
        ev.loc[0, "ts"] = pd.NA
        with self.assertRaises(ValueError):
            prefix_rows(ev, self.blocks)

    def test_final_count_mismatch_is_reported(self):
        rows = prefix_rows(_events(EVENTS[:-2]), self.blocks)     # 블록 a 의 마지막 E5 가 빠짐
        check = check_final_counts(rows, self.train)
        self.assertFalse(check["passed"])
        self.assertEqual(check["examples_mismatched"], ["a"])

    def test_collapse_keeps_weight_sum(self):
        # 같은 구간(learn)의 같은 모양 블록 a·b → 하나로 합쳐 weight 2. c 는 valid 라 따로
        train = _train([("a", {"E5": 1}, 0), ("b", {"E5": 1}, 0), ("c", {"E5": 1}, 0)])
        rows = prefix_rows(_events([(10, "a", "E5"), (20, "b", "E5"), (30, "c", "E5")]), block_table(train))
        snap = collapse(rows)
        self.assertEqual(len(snap), 2)
        self.assertEqual(snap[C.WEIGHT_COLUMN].tolist(), [2, 1])
        self.assertEqual(snap[C.SPLIT_COLUMN].tolist(), [C.SPLIT_LEARN, C.SPLIT_VALID])
        self.assertNotIn(C.ID_COLUMN, snap.columns)


class BuildSnapshotTests(unittest.TestCase):
    def test_files_and_loader(self):
        tmp = Path(tempfile.mkdtemp(prefix="snapshot_test_"))
        ev_path = tmp / "parsed" / "train_events.parquet"
        ev_path.parent.mkdir()
        _events(EVENTS).to_parquet(ev_path, index=False)
        (ev_path.parent / C.PARSE_SUMMARY_FILE.name).write_text(json.dumps({"template_dict": {"version": "v123"}}))
        train_path = tmp / "train.csv"
        _train(TRAIN).to_csv(train_path, index=False)

        path, summary = build_snapshot(ev_path, train_path, tmp / "snap", "20261216")
        self.assertTrue(path.exists() and (path.parent / "snapshot_summary.json").exists())
        self.assertTrue(summary["final_counts_check"]["passed"])
        self.assertEqual(summary["template_dict_version"], "v123")
        self.assertEqual(summary["prefix_cuts"], "all")
        X, y, w = load_snapshot(path)
        self.assertEqual(list(X.columns), C.STREAM_FEATURES)
        self.assertEqual(int(w.sum()), 5)                            # 블록 a 3줄 + b 2줄
        self.assertEqual(len(load_snapshot(path, C.SPLIT_VALID)[0]), 2)   # 2블록이면 b 가 valid


if __name__ == "__main__":
    unittest.main()
