"""④ 재학습 연결: 배치 나누기, 재학습 데이터(학습 표·val 표), 드리프트 기준 연결, 버전별 기록을 작은 합성 데이터로 확인한다.
실제 HDFS 데이터와 MLflow 서버 없이 돈다.  python -m pytest tests/test_drift_retrain.py -q
"""
from __future__ import annotations

import gzip
import io
import json
import sqlite3
from collections import Counter

import pandas as pd
import pytest

from monitoring import baseline as B
from monitoring import batches
from monitoring import drift as D
from monitoring import record
from monitoring import retrain_data as R
from monitoring import settings as S
from monitoring.blocks import event_counts, parse_events

WRITE = ["E5", "E22", "E5", "E5", "E11", "E9", "E11", "E9", "E11", "E9", "E26", "E26", "E26"]
NORMAL = [*WRITE, "E23", "E23", "E23", "E21", "E21", "E21"]
READ = [*WRITE, "E3", "E4", "E2", "E23", "E23", "E23", "E21", "E21", "E21"]
STOP = ["E5", "E22", "E5"]
DELETE_ERROR = [*NORMAL, "E20"]
CONFIRMED = [*NORMAL, "E7"]

# train 10블록(t0~t9). 이상: t2(쓰기 멈춤), t4(확정 패턴), t8(삭제 오류)
TRAIN = [NORMAL, NORMAL, STOP, NORMAL, CONFIRMED, NORMAL, READ, NORMAL, DELETE_ERROR, NORMAL]
# test 는 10블록마다 같은 모양. 이상: 1·8번째(확정 패턴), 2·6번째(쓰기 멈춤). 35블록이라 배치 4 는 5블록
BATCH = [NORMAL, CONFIRMED, STOP, READ, NORMAL, NORMAL, STOP, NORMAL, CONFIRMED, NORMAL]
N_TEST, SIZE = 35, 10
ANOMALY = (STOP, CONFIRMED, DELETE_ERROR)


def _frame(prefix: str, kinds: list) -> pd.DataFrame:
    """Event_traces 형태 (정답 포함). 값이 글자 그대로 옮겨지는지 보려고 TimeInterval·Latency 도 넣는다."""
    return pd.DataFrame({"BlockId": [f"{prefix}{i}" for i in range(len(kinds))],
                         "Label": ["Fail" if k in ANOMALY else "Success" for k in kinds],
                         "Type": "",
                         "Features": ["[" + ",".join(k) + "]" for k in kinds],
                         "TimeInterval": "[0.0, 1.0]", "Latency": "36697"})


TEST = _frame("b", [BATCH[i % SIZE] for i in range(N_TEST)])


def _champion() -> pd.Series:
    """champion 판정: 10블록마다 2번째(쓰기 멈춤)는 잡고, 6번째(쓰기 멈춤)는 놓치고, 3번째(정상)를 잘못 경보한다."""
    return pd.Series({f"b{i}": int(i % SIZE in (1, 2, 3, 8)) for i in range(N_TEST)})


def _review() -> pd.Series:
    """검수 정답: test 의 원래 정답 (labels 표에 다 들어온 상태)."""
    return pd.Series((TEST["Label"] == "Fail").astype(int).to_numpy(), index=TEST["BlockId"].to_numpy())


def _build(batch: int, decisions: pd.Series | None = None, review: pd.Series | None = None) -> R.RetrainData:
    return R.build(batch, _champion() if decisions is None else decisions, _review() if review is None else review)


@pytest.fixture()
def world(tmp_path, monkeypatch):
    """임시 폴더에 train·test 파일을 두고 test 를 10블록씩 배치로 나눈다."""
    monkeypatch.setenv("PROJECT_DIR", str(tmp_path))
    for name in ("DATA_DIR", "REPORTS_DIR", "MLFLOW_TRACKING_URI", "MODEL_NAME", "DRIFT_BASELINE_DIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("OPS_DB", str(tmp_path / "db" / "ops.db"))
    S.traces_train_file().parent.mkdir(parents=True)
    _frame("t", TRAIN).to_csv(S.traces_train_file(), index=False)
    TEST.to_csv(S.traces_test_file(), index=False)
    batches.split_test(size=SIZE)
    return tmp_path


def _ids(table: pd.DataFrame) -> list[str]:
    return table[R.ID].tolist()


def _labels(table: pd.DataFrame) -> dict[str, int]:
    return dict(zip(table[R.ID], table[R.LABEL]))


# ---- 배치 나누기 --------------------------------------------------------------
def test_ranges():
    assert batches.ranges(455_061) == [(0, 120_000), (120_000, 240_000), (240_000, 360_000), (360_000, 455_061)]
    assert batches.ranges(20, 10) == [(0, 10), (10, 20)]          # 딱 나누어떨어지면 빈 배치를 만들지 않는다
    assert batches.ranges(7, 10) == [(0, 7)]
    for total, size in ((0, 10), (10, 0), (-1, 10)):
        with pytest.raises(ValueError):
            batches.ranges(total, size)


def test_batch_numbers_and_files(world):
    assert batches.batch_file(0) == S.traces_train_file() == batches.truth_file(0)
    assert batches.batch_file(3) == world / "data" / "batches" / "batch_03.csv"
    assert batches.truth_file(3) == world / "data" / "batches" / "batch_03_truth.csv"
    assert batches.drift_file() == world / "data" / "batches" / "batch_drift.csv"
    assert (batches.name(0), batches.name(2)) == ("train", "test2")
    for bad in (-1, "1", 1.0, True, None):
        with pytest.raises(ValueError, match="배치 번호"):
            batches.batch_file(bad)


def test_split_test_keeps_every_block_in_order(world):
    out = world / "data" / "batches"
    summary = json.loads((out / batches.SUMMARY_FILE).read_text(encoding="utf-8"))
    assert [b["blocks"] for b in summary["batches"]] == [10, 10, 10, 5] and summary["total_blocks"] == N_TEST
    assert [b["row_range"] for b in summary["batches"]] == [[0, 9], [10, 19], [20, 29], [30, 34]]
    parts = [pd.read_csv(batches.batch_file(n), dtype=str) for n in range(1, 5)]
    ids = pd.concat(parts)["BlockId"].tolist()
    assert ids == TEST["BlockId"].tolist() and len(set(ids)) == N_TEST          # 순서 그대로, 겹치는 블록 없음
    assert sorted(f.name for f in out.iterdir()) == sorted(
        [batches.SUMMARY_FILE] + [f"batch_0{n}{tail}.csv" for n in range(1, 5) for tail in ("", "_truth")])


def test_batch_file_has_no_answer_and_values_are_unchanged(world):
    part = pd.read_csv(batches.batch_file(2), dtype=str)
    assert list(part.columns) == ["BlockId", "Features", "TimeInterval", "Latency"]       # Label·Type 이 없다
    pd.testing.assert_frame_equal(part, TEST.iloc[10:20][list(part.columns)].reset_index(drop=True))
    truth = pd.read_csv(batches.truth_file(2), dtype=str)
    assert list(truth.columns) == ["BlockId", "Label"]
    assert truth["Label"].tolist() == TEST["Label"].iloc[10:20].tolist()


def test_read_truth(world):
    t = batches.read_truth(batches.truth_file(1))
    assert t.to_dict() == {f"b{i}": int(i in (1, 2, 6, 8)) for i in range(10)}
    assert batches.read_truth(batches.truth_file(0)).to_dict() == {f"t{i}": int(i in (2, 4, 8)) for i in range(10)}
    with pytest.raises(ValueError, match="Label 열이 없습니다"):
        batches.read_truth(batches.batch_file(1))


@pytest.mark.parametrize("change, message", [
    (lambda f: f.assign(Label=["" if i == 3 else v for i, v in enumerate(f["Label"])]), "Label 이 Success·Fail 이 아닌 블록이 1개"),
    (lambda f: f.assign(Label=f["Label"].replace("Fail", "Anomaly")), "Label 이 Success·Fail 이 아닌 블록이 14개"),
    (lambda f: f.assign(BlockId=["b0" if i == 5 else v for i, v in enumerate(f["BlockId"])]), "BlockId 가 겹치는 블록이 1개"),
    (lambda f: f.drop(columns=["Features"]), "Features 열이 없습니다"),
    (lambda f: f.drop(columns=["Label"]), "Label 열이 없습니다"),
])
def test_split_test_errors_write_nothing(tmp_path, change, message):
    change(TEST).to_csv(tmp_path / "test.csv", index=False)
    with pytest.raises(ValueError, match=message):
        batches.split_test(tmp_path / "test.csv", tmp_path / "out", SIZE)
    assert not (tmp_path / "out").exists()


def test_leftover_batch_files_are_error(world):
    out = world / "data" / "batches"
    (out / "batch_drift.csv").write_text("BlockId,Features\n", encoding="utf-8")     # 번호가 아닌 파일은 상관없다
    batches.split_test(size=SIZE)
    (out / "batch_09_truth.csv").write_text("BlockId,Label\n", encoding="utf-8")
    with pytest.raises(ValueError, match="batch_09_truth.csv"):
        batches.split_test(size=SIZE)


# ---- 재학습 데이터 ------------------------------------------------------------
def test_window_and_split_position():
    assert [R.window(n) for n in (1, 2, 3, 4)] == [[0, 1], [0, 1, 2], [1, 2, 3], [2, 3, 4]]
    for bad in (0, -1, "2", True):
        with pytest.raises(ValueError):
            R.window(bad)
    assert R.learn_blocks(120_000, 2) == 72_000 and R.learn_blocks(120_000, 3) == 48_000      # 16:4, 24:6
    assert R.learn_blocks(95_061, 3) == 38_024                                                # 내림
    with pytest.raises(ValueError, match="비율이 없습니다"):
        R.learn_blocks(10, 4)


def test_batch_1_uses_train_and_splits_6_to_4(world):
    d = _build(1)
    assert _ids(d.learn) == [f"t{i}" for i in range(10)] + [f"b{i}" for i in range(6)]
    assert _ids(d.val) == ["b6", "b7", "b8", "b9"]
    assert d.learn[R.BATCH].tolist() == [0] * 10 + [1] * 6 and set(d.val[R.BATCH]) == {1}
    assert d.learn[R.SOURCE].tolist() == [S.SOURCE_TRUTH] * 10 + [S.SOURCE_CHAMPION] * 6
    assert set(d.val[R.SOURCE]) == {S.SOURCE_REVIEW}
    s = d.summary
    assert (s["batch"], s["batches"]) == (1, [0, 1])
    assert (s["learn_range"], s["val_range"]) == ("train 전부 + test1 앞 6블록", "test1 뒤 4블록")
    assert s["learn"] == {"blocks": 16, "anomalies": 6, "by_source": {S.SOURCE_TRUTH: 10, S.SOURCE_CHAMPION: 6}}
    assert s["val"] == {"blocks": 4, "anomalies": 2}
    assert s["parts"][1] == {"batch": 1, "name": "test1", "blocks": 10, "split_at": 6,
                             "learn": 6, "val": 4, "learn_label": S.SOURCE_CHAMPION}


def test_confirmed_blocks_stay_in_training_data(world):
    """확정 패턴 블록(t4, b1, b8)도 학습·val 에 들어간다. ① 의 최초 학습이 train 전체를 썼기 때문이다."""
    d = _build(1)
    learn, val = _labels(d.learn), _labels(d.val)
    assert (learn["t4"], learn["b1"], val["b8"]) == (1, 1, 1)        # t4 원래 정답, b1 champion 판정, b8 검수 정답
    assert int(d.learn.set_index(R.ID).loc["b1", "E7"]) == 1
    assert len(d.learn) + len(d.val) == len(TRAIN) + SIZE            # 빠진 블록이 없다


def test_label_comes_from_the_right_place(world):
    """train 은 원래 정답, 그 뒤 학습 블록은 champion 판정, val 은 검수 정답."""
    d = _build(1)
    learn, val = _labels(d.learn), _labels(d.val)
    assert [learn[f"t{i}"] for i in (0, 2, 8)] == [0, 1, 1]          # 원래 정답
    assert (learn["b2"], learn["b3"]) == (1, 1)                      # b3 은 정상인데 champion 이 경보했다 → 1 로 배운다
    assert val == {"b6": 1, "b7": 0, "b8": 1, "b9": 0}               # b6 은 champion 이 놓쳤지만 검수 정답은 이상
    d2 = _build(2)
    assert _labels(d2.learn)["b6"] == 0                              # 이전 배치가 되면 champion 판정(놓침)으로 배운다
    assert _labels(d2.val)["b16"] == 1


@pytest.mark.parametrize("batch, used, learn_count, val_ids, ranges", [
    (2, [0, 1, 2], 10 + 10 + 4, [f"b{i}" for i in range(14, 20)], ("train 전부 + test1 전부 + test2 앞 4블록", "test2 뒤 6블록")),
    (3, [1, 2, 3], 10 + 10 + 4, [f"b{i}" for i in range(24, 30)], ("test1 전부 + test2 전부 + test3 앞 4블록", "test3 뒤 6블록")),
    (4, [2, 3, 4], 10 + 10 + 2, ["b32", "b33", "b34"], ("test2 전부 + test3 전부 + test4 앞 2블록", "test4 뒤 3블록")),
])
def test_later_batches_use_three_batches_and_split_4_to_6(world, batch, used, learn_count, val_ids, ranges):
    d = _build(batch)
    assert d.summary["batches"] == used and len(d.learn) == learn_count and _ids(d.val) == val_ids
    assert (d.summary["learn_range"], d.summary["val_range"]) == ranges
    assert (0 in set(d.learn[R.BATCH])) == (0 in used)              # 배치 3 부터 train 이 빠진다
    assert set(_ids(d.learn)).isdisjoint(_ids(d.val))
    order = [int(i[1:]) + (100 if i[0] == "b" else 0) for i in _ids(d.learn) + _ids(d.val)]
    assert order == sorted(order)                                    # 시간 순서, 학습 블록이 모두 val 보다 앞


def test_event_counts_match_the_trace(world):
    d = _build(1)
    row = d.learn.set_index(R.ID).loc["b3"]
    assert {e: int(row[e]) for e in S.FEATURES} == {e: Counter(READ)[e] for e in S.FEATURES}
    assert row[R.TRACE] == "[" + ",".join(READ) + "]" and list(d.learn.columns) == R.COLUMNS
    assert int(d.learn.set_index(R.ID).loc["b2", "E5"]) == 2
    with pytest.raises(ValueError, match="E1~E29 에 없는 이벤트가 있는 블록이 1개"):
        event_counts(parse_events(pd.DataFrame({"BlockId": ["x", "y"], "Features": ["[E5,E22]", "[E5,E30]"]})))


def test_decisions_are_needed_only_for_learn_blocks_after_train(world):
    needed = _champion()[[f"b{i}" for i in range(6)]]                # 배치 1 의 학습 블록 (확정 패턴 b1 포함)
    assert len(_build(1, needed).learn) == 16
    with pytest.raises(ValueError, match=r"test1 의 champion 판정 이 없는 블록이 2개 있습니다 \(예: b1\)"):
        _build(1, needed.drop(["b1", "b4"]))                         # 확정 패턴 블록도 판정이 있어야 한다
    with pytest.raises(ValueError, match="test2 의 champion 판정 이 없는 블록이 4개"):
        _build(2, _champion().iloc[:10])                             # 배치 2 의 학습 블록 판정이 없다


@pytest.mark.parametrize("value", [2, -1, 0.5, None, "이상"])
def test_decisions_must_be_0_or_1(world, value):
    decisions = _champion().astype(object)
    decisions["b3"] = value
    with pytest.raises(ValueError, match=r"champion 판정 이 0·1 이 아닌 블록이 1개 있습니다 \(예: b3\)"):
        _build(1, decisions)


def test_review_is_needed_only_for_val_blocks(world):
    needed = _review()[["b6", "b7", "b8", "b9"]]                     # 배치 1 의 val 블록
    assert _labels(_build(1, review=needed).val) == {"b6": 1, "b7": 0, "b8": 1, "b9": 0}
    for n in (1, 2):                                                 # 정답 파일은 읽지 않는다
        batches.truth_file(n).unlink()
    assert _labels(_build(1, review=needed).val) == {"b6": 1, "b7": 0, "b8": 1, "b9": 0}


def test_review_not_ready_stops_instead_of_filling(world):
    """val 정답이 덜 들어왔으면 멈춘다. 없는 정답을 정상으로 채우거나 정답 파일로 대신하지 않는다."""
    with pytest.raises(R.ReviewNotReady, match=r"test1 의 val 블록 4개 중 검수 정답이 아직 없는 블록이 2개 있습니다 \(예: b7\)"):
        _build(1, review=_review().drop(["b7", "b9"]))
    with pytest.raises(R.ReviewNotReady, match="test2 의 val 블록 6개 중 검수 정답이 아직 없는 블록이 6개"):
        _build(2, review=_review().iloc[:10])
    assert not issubclass(R.ReviewNotReady, ValueError)              # 값이 틀린 것과 구분한다


@pytest.mark.parametrize("value", [2, -1, 0.5, None, "이상"])
def test_review_must_be_0_or_1(world, value):
    review = _review().astype(object)
    review["b7"] = value
    with pytest.raises(ValueError, match=r"test1 의 검수 정답 이 0·1 이 아닌 블록이 1개 있습니다 \(예: b7\)"):
        _build(1, review=review)


def test_same_block_in_two_batches_is_error(world):
    part = pd.read_csv(batches.batch_file(2), dtype=str)
    part.loc[0, "BlockId"] = "b0"
    part.to_csv(batches.batch_file(2), index=False)
    with pytest.raises(ValueError, match="겹치는 블록이 1개"):
        _build(2)


def test_save_and_load_and_part1_reader(world):
    """저장한 학습 표를 ① 의 load_split·to_xy 가 그대로 읽는다."""
    from training.features import load_split, to_xy
    d = _build(2)
    folder = R.save(d)
    assert folder == world / "data" / "retrain" / "batch_02"
    back = R.load(folder)
    pd.testing.assert_frame_equal(back.learn, d.learn)
    pd.testing.assert_frame_equal(back.val, d.val)
    assert (back.batch, back.summary) == (2, d.summary)
    x, y = to_xy(load_split(folder / R.LEARN_FILE))
    assert list(x.columns) == S.FEATURES and x.to_numpy().tolist() == d.learn[S.FEATURES].to_numpy().tolist()
    assert y.tolist() == d.learn[R.LABEL].tolist()
    (folder / R.VAL_FILE).unlink()
    with pytest.raises(FileNotFoundError, match="val.csv"):
        R.load(folder)
    d.learn.drop(columns=["E29"]).to_csv(folder / R.VAL_FILE, index=False)
    with pytest.raises(ValueError, match="다시 만들어야"):
        R.load(folder)


def _predictions(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE predictions (ts TEXT NOT NULL, block_id TEXT NOT NULL, day INTEGER, "
                "anomaly_prob REAL NOT NULL, is_anomaly INTEGER NOT NULL, model_version TEXT NOT NULL)")
    con.executemany("INSERT INTO predictions VALUES ('2026-12-18 03:00:00', ?, ?, 0.5, ?, '1')", rows)
    con.commit()
    return con


def test_champion_decisions_any_anomaly(world):
    con = _predictions(world / "db" / "ops.db",
                       [("b0", 1, 0), ("b0", 1, 1), ("b0", 1, 0), ("b1", 1, 0), ("b1", 1, 0), ("b2", 2, 1)])
    assert R.champion_decisions(con).to_dict() == {"b0": 1, "b1": 0, "b2": 1}     # 한 번이라도 이상이면 이상
    assert R.champion_decisions(con, days=[1]).to_dict() == {"b0": 1, "b1": 0}
    assert R.champion_decisions(con, days=[9]).empty
    con.execute("DROP TABLE predictions")
    with pytest.raises(LookupError, match="predictions 표가 없습니다"):
        R.champion_decisions(con)
    con.close()


def test_read_decisions_csv(tmp_path):
    path = tmp_path / "d.csv"
    pd.DataFrame({"block_id": ["b0", "b0", "b1"], "is_anomaly": [0, 1, 0], "other": 1}).to_csv(path, index=False)
    assert R.read_decisions(path).to_dict() == {"b0": 1, "b1": 0}
    pd.DataFrame({"block_id": ["b0", "b1"], "is_anomaly": [0, 2]}).to_csv(path, index=False)
    with pytest.raises(ValueError, match="is_anomaly 가 0·1 이 아닌 행이 1개"):
        R.read_decisions(path)
    pd.DataFrame({"BlockId": ["b0"], "is_anomaly": [0]}).to_csv(path, index=False)
    with pytest.raises(ValueError, match="block_id 열이 없습니다"):
        R.read_decisions(path)


def _labels_table(con, rows):
    con.execute("CREATE TABLE labels (block_id TEXT NOT NULL, day INTEGER, label INTEGER NOT NULL, arrived_ts TEXT NOT NULL)")
    con.executemany("INSERT INTO labels VALUES (?, 1, ?, ?)", rows)
    con.commit()


def test_review_labels_use_the_latest_answer(world):
    con = _predictions(world / "db" / "ops.db", [])
    with pytest.raises(LookupError, match="labels 표가 없습니다"):
        R.review_labels(con)
    _labels_table(con, [("b0", 0, "2026-12-18 03:00:00"), ("b1", 1, "2026-12-18 05:00:00"),
                        ("b0", 1, "2026-12-18 04:00:00"),            # b0: 늦게 온 정답이 이상
                        ("b1", 0, "2026-12-18 02:00:00"),            # b1: 나중에 들어갔지만 시각은 더 이르다
                        ("b2", 0, "2026-12-18 03:00:00"), ("b2", 1, "2026-12-18 03:00:00")])   # 시각이 같으면 나중 행
    assert R.review_labels(con).to_dict() == {"b0": 1, "b1": 1, "b2": 1}
    con.execute("INSERT INTO labels VALUES ('b3', 1, 2, '2026-12-18 06:00:00')")
    with pytest.raises(ValueError, match="label 이 0·1 이 아닌 행이 1개"):
        R.review_labels(con)
    con.close()


def test_read_review_csv(tmp_path):
    path = tmp_path / "l.csv"
    pd.DataFrame({"block_id": ["b0", "b1", "b0"], "label": [1, 0, 0],
                  "arrived_ts": ["2026-12-18 04:00:00", "2026-12-18 03:00:00", "2026-12-18 03:00:00"]}).to_csv(path, index=False)
    assert R.read_review(path).to_dict() == {"b0": 1, "b1": 0}       # DB 와 같은 규칙
    pd.DataFrame({"block_id": ["b0", "b1", "b0"], "label": [1, 0, 0]}).to_csv(path, index=False)
    assert R.read_review(path).to_dict() == {"b0": 0, "b1": 0}       # 시각이 없으면 나중 행
    pd.DataFrame({"block_id": ["b0", "b1"], "label": [1, 0], "arrived_ts": ["2026-12-18 04:00:00", None]}).to_csv(path, index=False)
    with pytest.raises(ValueError, match="arrived_ts 가 빈 행이 1개"):
        R.read_review(path)
    pd.DataFrame({"block_id": ["b0"], "is_anomaly": [0]}).to_csv(path, index=False)
    with pytest.raises(ValueError, match="label 열이 없습니다"):
        R.read_review(path)


def test_command_line(world, capsys):
    assert R.main(["--batch", "1"]) == 2                              # 운영 DB 도 CSV 도 없다
    assert "운영 DB 가 없습니다" in capsys.readouterr().err and not (world / "db").exists()
    _champion().rename_axis("block_id").rename("is_anomaly").reset_index().to_csv(world / "d.csv", index=False)
    _review().rename_axis("block_id").rename("label").reset_index().to_csv(world / "l.csv", index=False)
    assert R.main(["--batch", "1", "--decisions", str(world / "d.csv")]) == 2        # 정답은 운영 DB 에서 읽어야 한다
    capsys.readouterr()
    assert R.main(["--batch", "1", "--decisions", str(world / "d.csv"), "--labels", str(world / "l.csv"),
                   "--out", str(world / "other")]) == 0
    assert "학습 16블록 (이상 6) = train 전부 + test1 앞 6블록" in capsys.readouterr().out
    from_csv = R.load(world / "other")

    con = _predictions(world / "db" / "ops.db", [(b, 1, int(v)) for b, v in _champion().items()])
    _labels_table(con, [(b, int(v), "2026-12-18 03:00:00") for b, v in _review().items() if b != "b8"])
    assert R.main(["--batch", "1"]) == 3                              # b8 의 정답이 아직 안 왔다
    assert "검수 정답이 아직 없는 블록이 1개 있습니다 (예: b8)" in capsys.readouterr().err
    assert not (world / "data" / "retrain").exists()                 # 덜 온 채로는 아무것도 만들지 않는다
    con.execute("INSERT INTO labels VALUES ('b8', 1, 1, '2026-12-18 04:00:00')")
    con.commit()
    con.close()
    assert R.main(["--batch", "1"]) == 0
    from_db = R.load(world / "data" / "retrain" / "batch_01")
    pd.testing.assert_frame_equal(from_db.learn, from_csv.learn)
    pd.testing.assert_frame_equal(from_db.val, from_csv.val)
    assert batches.main(["--test", str(world / "nowhere.csv")]) == 2


# ---- 드리프트 기준 연결 --------------------------------------------------------
def test_baseline_from_retrain_data(world, tmp_path):
    d = _build(2)
    base = B.build_retrain("4", R.save(d))
    assert (len(d.learn), len(d.val)) == (24, 6)
    assert (base.model_version, len(base.table), base.val_blocks) == ("4", 20, 5)   # 기준에서는 확정 패턴(t4·b1·b8·b11, b18)이 빠진다
    assert (base.reference_range, base.val_range) == (d.summary["learn_range"], d.summary["val_range"])
    assert {n for n, t in base.thresholds.items() if t is not None} == set(S.JUDGED_ITEMS)
    assert all(t >= S.MIN_THRESHOLD for t in base.thresholds.values() if t is not None)
    again = B.from_events("4", R.events(d.learn), R.events(d.val))
    assert again.thresholds == base.thresholds and again.known == base.known       # 같은 블록이면 같은 기준
    back = B.load(B.save(base, tmp_path / "base"))
    assert (back.reference_range, back.val_range, back.thresholds) == (base.reference_range, base.val_range, base.thresholds)
    assert B.main(["--model-version", "4", "--out", str(tmp_path / "cli"), "--retrain", str(R.default_folder(2))]) == 0
    assert B.load(tmp_path / "cli").thresholds == base.thresholds


def test_baseline_excludes_confirmed_blocks_itself():
    reference = parse_events(_frame("r", [NORMAL] * 6 + [STOP, CONFIRMED]))
    val = parse_events(_frame("v", [NORMAL] * 3 + [STOP, CONFIRMED]))
    base = B.from_events("1", reference, val)
    assert len(base.table) == 7 and base.val_blocks == 4 and (base.reference_range, base.val_range) == (None, None)


def test_first_baseline_records_ranges_and_old_files_still_load(world, tmp_path):
    base = B.build("1", S.traces_train_file(), 8, 2)
    assert (base.reference_range, base.val_range) == ("train 앞 8블록", "train 뒤 2블록")
    folder = B.save(base, tmp_path / "base")
    meta = json.loads((folder / B.META_FILE).read_text(encoding="utf-8"))
    for key in ("reference_range", "val_range"):                     # 범위를 적기 전에 저장한 기준
        del meta[key]
    (folder / B.META_FILE).write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
    old = B.load(folder)
    assert (old.reference_range, old.val_range) == (None, None) and old.thresholds == base.thresholds


def test_run_drift_reads_the_batch_file_by_default(world, monkeypatch):
    assert D.default_path(2) == batches.batch_file(2) and D.default_path("drift") == batches.drift_file()
    monkeypatch.setenv("DRIFT_BASELINE_DIR", str(B.save(B.build("1", S.traces_train_file(), 8, 2), world / "base")))
    by_default = D.measure(2, save_report=False)
    by_path = D.measure(2, batches.batch_file(2), save_report=False)
    assert by_default["rows"] == 8 and by_default["items"] == by_path["items"]
    assert D.run_drift(2) is by_default["detected"]
    con = sqlite3.connect(world / "db" / "ops.db")
    assert con.execute("SELECT day, detected FROM drift").fetchall() == [("2", int(by_default["detected"]))]
    con.close()
    with pytest.raises(FileNotFoundError):
        D.run_drift(9)                                               # 배치 파일이 없으면 다른 파일로 바꾸지 않는다


# ---- 버전별 기록 --------------------------------------------------------------
class _Version:
    run_id = "run-7"


class FakeClient:
    """MlflowClient 대신 쓴다. 올린 파일 내용과 붙인 태그를 기억한다."""

    def __init__(self):
        self.files, self.tags, self.asked = {}, {}, []

    def get_model_version(self, name, version):
        self.asked.append((name, version))
        return _Version()

    def log_artifacts(self, run_id, local_dir, artifact_path=None):
        from pathlib import Path
        for f in Path(local_dir).iterdir():
            self.files[(run_id, f"{artifact_path}/{f.name}")] = f.read_bytes()

    def set_model_version_tag(self, name, version, key, value):
        self.tags[(name, version, key)] = value


def _unpack(raw: bytes) -> pd.DataFrame:
    return pd.read_csv(io.BytesIO(gzip.decompress(raw)), dtype={R.ID: str})


def test_label_table_keeps_every_block_and_its_source(world):
    d = _build(2)
    table = record.label_table(d)
    assert list(table.columns) == ["block_id", "batch", "split", "label", "label_source"] == record.COLUMNS
    assert table["split"].tolist() == ["learn"] * 24 + ["val"] * 6
    assert table["block_id"].tolist() == _ids(d.learn) + _ids(d.val)
    assert table["label"].tolist() == d.learn[R.LABEL].tolist() + d.val[R.LABEL].tolist()
    assert table.groupby("split")["label_source"].agg(lambda x: sorted(set(x))).to_dict() == {
        "learn": [S.SOURCE_CHAMPION, S.SOURCE_TRUTH], "val": [S.SOURCE_REVIEW]}
    row = table.set_index("block_id").loc["b6"]
    assert (row["batch"], row["split"], row["label"], row["label_source"]) == (1, "learn", 0, S.SOURCE_CHAMPION)


def test_log_retrain_data_adds_table_and_two_tags_only(world):
    d = _build(2)
    folder, client = R.save(d), FakeClient()
    record.log_retrain_data(5, folder, client)
    assert client.asked == [("hdfs-anomaly", "5")]
    assert list(client.files) == [("run-7", "retrain_data/labels.csv.gz")]
    pd.testing.assert_frame_equal(_unpack(client.files[("run-7", "retrain_data/labels.csv.gz")]), record.label_table(d))
    assert client.tags == {("hdfs-anomaly", "5", "val_range"): "test2 뒤 6블록",
                           ("hdfs-anomaly", "5", "detected_batch"): "2"}       # ① 의 태그는 건드리지 않는다
    again = FakeClient()
    record.log_retrain_data("5", folder, again)
    assert again.files == client.files                               # 같은 표면 같은 파일
    with pytest.raises(FileNotFoundError):
        record.log_retrain_data(5, world / "nowhere", FakeClient())
    with pytest.raises(LookupError, match="MLFLOW_TRACKING_URI"):
        record.log_retrain_data(5, folder)                           # 남길 곳이 없으면 조용히 넘어가지 않는다


def test_log_initial_records_the_whole_train(world):
    client = FakeClient()
    record.log_initial(1, reference_blocks=8, client=client)
    table = _unpack(client.files[("run-7", "retrain_data/labels.csv.gz")])
    assert table["block_id"].tolist() == [f"t{i}" for i in range(10)]            # 확정 패턴 t4 포함, train 전부
    assert table["split"].tolist() == ["learn"] * 8 + ["val"] * 2
    assert table["label"].tolist() == [int(i in (2, 4, 8)) for i in range(10)]   # 원래 정답
    assert set(table["batch"]) == {0} and set(table["label_source"]) == {S.SOURCE_TRUTH}
    assert client.tags == {("hdfs-anomaly", "1", "val_range"): "train 뒤 2블록",
                           ("hdfs-anomaly", "1", "detected_batch"): "none"}
    with pytest.raises(ValueError, match="나눌 수 없습니다"):
        record.log_initial(1, reference_blocks=10, client=FakeClient())
    with pytest.raises(ValueError, match="라벨표의 열이 다릅니다"):
        record.write(table.drop(columns=["split"]), world)
