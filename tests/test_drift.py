"""④ 드리프트 검사: 합성 데이터로 블록 구분, 거리, 기준 저장, 판정, 계약(run_drift → bool, drift·drift_items 기록)을 확인한다.
실제 HDFS 데이터와 MLflow 서버 없이 돈다.  python -m pytest tests/test_drift.py -q
"""
from __future__ import annotations

import math
import shutil
import sqlite3
from types import SimpleNamespace

import pandas as pd
import pytest

import evidently  # noqa: F401  (없으면 건너뛰지 않고 실패해야 한다)

from monitoring import baseline as B
from monitoring import drift as D
from monitoring import settings as S
from monitoring.blocks import block_table, combination, exclude_confirmed, flow_flags, parse_events, read_traces
from monitoring.distance import distances, exceeds

WRITE = ["E5", "E22", "E5", "E5", "E11", "E9", "E11", "E9", "E11", "E9", "E26", "E26", "E26"]
NORMAL = [*WRITE, "E23", "E23", "E23", "E21", "E21", "E21"]
READ = [*WRITE, "E3", "E4", "E2", "E23", "E23", "E23", "E21", "E21", "E21"]
STOP = ["E5", "E22", "E5"]
REPLICA = [*WRITE, "E25", "E18", "E16", "E6", "E23", "E23", "E23", "E21", "E21", "E21"]
DELETE_ERROR = [*NORMAL, "E20"]
LATE_STORE = [*NORMAL, "E28"]
CONFIRMED = [*NORMAL, "E7"]
NONE = {"쓰기 멈춤": 0, "복제·여분 삭제": 0, "삭제 오류": 0, "삭제 뒤 저장": 0}


def _traces(*parts) -> pd.DataFrame:
    """(이벤트 목록, 개수) 들 → Event_traces 형태. 정답 열은 쓰면 안 되므로 넣지 않는다."""
    rows = [ev for ev, n in parts for _ in range(n)]
    return pd.DataFrame({"BlockId": [f"blk_{i}" for i in range(len(rows))],
                         "Features": ["[" + ",".join(ev) + "]" for ev in rows],
                         "TimeInterval": "[0.0]", "Latency": 1})


REFERENCE = ((NORMAL, 700), (READ, 200), (STOP, 30), (REPLICA, 30), (DELETE_ERROR, 20), (LATE_STORE, 20), (CONFIRMED, 10))
VAL = ((NORMAL, 300), (READ, 140), (STOP, 20), (REPLICA, 10), (DELETE_ERROR, 15), (LATE_STORE, 15), (CONFIRMED, 5))
N_REF, N_VAL = (sum(n for _, n in p) for p in (REFERENCE, VAL))
N_ITEMS = len(S.EVENT_ITEMS) + len(S.FLOW_ITEMS)


@pytest.fixture(scope="module")
def made(tmp_path_factory):
    """기준을 한 번만 만들어 모든 시험이 나눠 쓴다."""
    folder = tmp_path_factory.mktemp("made")
    _traces(*REFERENCE, *VAL).to_csv(folder / "train.csv", index=False)
    base = B.build("3", folder / "train.csv", N_REF, N_VAL)
    B.save(base, folder / "baseline")
    return SimpleNamespace(base=base, folder=folder / "baseline", train=folder / "train.csv")


@pytest.fixture()
def proj(tmp_path, monkeypatch, made):
    monkeypatch.setenv("PROJECT_DIR", str(tmp_path))
    for name in ("DATA_DIR", "REPORTS_DIR", "MLFLOW_TRACKING_URI", "MODEL_NAME"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("OPS_DB", str(tmp_path / "db" / "ops.db"))
    monkeypatch.setenv("DRIFT_BASELINE_DIR", str(made.folder))
    return tmp_path


def _csv(proj, *parts, name="batch.csv"):
    _traces(*parts).to_csv(proj / name, index=False)
    return proj / name


def _rows(p, table="drift"):
    if not (p / "db" / "ops.db").exists():
        return []
    con = sqlite3.connect(p / "db" / "ops.db")
    con.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in con.execute(f"SELECT * FROM {table} ORDER BY rowid")]
    finally:
        con.close()


# ---- 블록 구분 ----------------------------------------------------------------
@pytest.mark.parametrize("ev, hit", [
    (NORMAL, []), (READ, []),
    (STOP, ["쓰기 멈춤"]), (["E22"], ["쓰기 멈춤"]), ([*STOP, "E11"], []),
    ([*NORMAL, "E25"], ["복제·여분 삭제"]), ([*NORMAL, "E18"], ["복제·여분 삭제"]),
    ([*NORMAL, "E16"], ["복제·여분 삭제"]), ([*NORMAL, "E6"], ["복제·여분 삭제"]),
    ([*NORMAL, "E21"], ["복제·여분 삭제"]),                       # E21 4번
    ([*WRITE, "E21", "E23"], ["복제·여분 삭제"]),                 # E21 이 E23 보다 먼저
    ([*WRITE, "E21"], ["복제·여분 삭제"]),                        # E23 없이 E21
    ([*WRITE, "E23", "E21"], []),
    (DELETE_ERROR, ["삭제 오류"]), (LATE_STORE, ["삭제 뒤 저장"]),
    ([*REPLICA, "E20", "E28"], ["복제·여분 삭제", "삭제 오류", "삭제 뒤 저장"]),   # 겹침
])
def test_flow_flags(ev, hit):
    assert flow_flags(ev) == {**NONE, **{g: 1 for g in hit}}


def test_block_table_counts_and_combined_flow():
    t = block_table(parse_events(_traces((NORMAL, 1), (DELETE_ERROR, 1), ([*REPLICA, "E20"], 1))))
    assert list(t.columns) == [*S.EVENT_ITEMS, *S.FLOW_ITEMS] and len(t.columns) == 25
    assert t.loc[0, ["E5", "E22", "E11", "E26", "E21", "E25"]].tolist() == [3, 1, 3, 3, 3, 0]
    assert t["흐름 전체"].tolist() == ["정상 흐름", "삭제 오류", "복제·여분 삭제 + 삭제 오류"]


@pytest.mark.parametrize("event", S.CONFIRMED_EVENTS)
def test_confirmed_blocks_are_excluded(event):
    events = parse_events(_traces((NORMAL, 2), ([*NORMAL, event], 3)))
    assert exclude_confirmed(events).index.tolist() == [0, 1]


def test_all_confirmed_is_error(proj):
    with pytest.raises(ValueError, match="비교할 블록이 없습니다"):
        D.run_drift(1, _csv(proj, (CONFIRMED, 5)))
    assert _rows(proj) == []


def test_new_combination_ignores_reads():
    known = {combination(NORMAL)}
    events = parse_events(_traces((NORMAL, 1), (READ, 1), ([*NORMAL, "E21"], 1), ([*NORMAL, "E1"], 1), ([*NORMAL, "E30"], 1)))
    assert block_table(events, known)["처음 보는 흐름"].tolist() == [0, 0, 0, 1, 1]     # 횟수가 달라도 종류가 같으면 0
    assert block_table(events)["처음 보는 흐름"].tolist() == [0] * 5                     # 기준 자신


def test_labels_are_not_read(tmp_path):
    _traces((NORMAL, 2)).assign(Label="Fail", Type="21").to_csv(tmp_path / "t.csv", index=False)
    assert list(read_traces(tmp_path / "t.csv").columns) == ["BlockId", "Features"]


# ---- 입력 오류 ----------------------------------------------------------------
def test_old_format_is_error(proj):
    pd.DataFrame({"BlockId": ["blk_1"], "E5": [3]}).to_csv(proj / "old.csv", index=False)
    with pytest.raises(ValueError, match="Features 열이 없습니다.*예전 형식"):
        D.run_drift(1, proj / "old.csv")
    assert _rows(proj) == [] and not (proj / "reports").exists()


@pytest.mark.parametrize("text", [None, "", "[]", "E5,E22", "[E5,,E22]"])
def test_unreadable_features_is_error(text):
    traces = _traces((NORMAL, 2))
    traces.loc[1, "Features"] = text
    with pytest.raises(ValueError, match="1개 있습니다.*blk_1"):
        parse_events(traces)


# ---- 거리와 기준 --------------------------------------------------------------
def test_distance_is_jensen_shannon():
    a, b = pd.DataFrame({"x": [0] * 90 + [1] * 10}), pd.DataFrame({"x": [0] * 50 + [1] * 50})
    assert distances(a, a) == {"x": 0.0}
    p, q = (0.9, 0.1), (0.5, 0.5)
    js = sum(x * math.log(x / ((x + y) / 2)) + y * math.log(y / ((x + y) / 2)) for x, y in zip(p, q)) / 2
    assert distances(a, b)["x"] == pytest.approx(math.sqrt(js))
    assert distances(a * 0, a * 0 + 1)["x"] == pytest.approx(math.sqrt(math.log(2)))        # 완전히 다르면 최댓값


def test_baseline_thresholds(made):
    b = made.base
    assert len(b.table) == N_REF - 10 and b.val_blocks == N_VAL - 5 and b.model_version == "3"
    assert {n for n, t in b.thresholds.items() if t is not None} == set(S.FLOW_GROUPS)     # 주요 묶음 4개만 판정한다
    assert all(t > S.MIN_THRESHOLD for t in b.thresholds.values() if t is not None)
    assert B.propose_thresholds({"E21": 0.4, "흐름 전체": 0.3, "쓰기 멈춤": 0.05, "삭제 오류": 0.0098, "삭제 뒤 저장": 0.0}) == \
        {"E21": None, "흐름 전체": None, "쓰기 멈춤": 0.05, "삭제 오류": S.MIN_THRESHOLD, "삭제 뒤 저장": S.MIN_THRESHOLD}


def test_baseline_row_count_must_match(made):
    with pytest.raises(ValueError, match="같아야 합니다"):
        B.build("3", made.train, N_REF, N_VAL - 1)


def test_baseline_round_trip(made):
    b = B.load(made.folder)
    pd.testing.assert_frame_equal(b.table, made.base.table)
    assert (b.known, b.thresholds, b.model_version, b.val_blocks, b.threshold_method) == \
        (made.base.known, made.base.thresholds, "3", made.base.val_blocks, made.base.threshold_method)


def test_baseline_with_old_thresholds_is_error(made, tmp_path):
    """판정 항목이 다른 예전 기준은 그대로 쓰지 않는다."""
    b = made.base
    B.save(B.Baseline(b.table, b.known, {**b.thresholds, "E21": 0.01}, "3", 1), tmp_path / "old")
    with pytest.raises(ValueError, match="다시 만들어야"):
        B.load(tmp_path / "old")


def test_baseline_item_mismatch_is_error(made, tmp_path):
    shutil.copytree(made.folder, tmp_path / "b")
    pd.read_csv(tmp_path / "b" / B.BLOCKS_FILE).drop(columns=["E21"]).to_csv(tmp_path / "b" / B.BLOCKS_FILE, index=False)
    with pytest.raises(ValueError, match="다시 만들어야"):
        B.load(tmp_path / "b")


def test_missing_baseline_is_error(proj, monkeypatch):
    batch = _csv(proj, *REFERENCE)
    monkeypatch.setenv("DRIFT_BASELINE_DIR", str(proj / "nowhere"))
    with pytest.raises(FileNotFoundError, match="드리프트 기준이 없습니다"):
        D.run_drift(1, batch)
    monkeypatch.delenv("DRIFT_BASELINE_DIR")
    with pytest.raises(LookupError, match="MLFLOW_TRACKING_URI"):
        D.run_drift(1, batch)
    assert _rows(proj) == []


class FakeMlflow:
    """MlflowClient 에서 쓰는 네 함수만 흉내 낸다."""

    def __init__(self, root, champion=None):
        self.root, self.champion = root, champion

    def get_model_version(self, name, version):
        assert name == "hdfs-anomaly"
        return SimpleNamespace(version=version, run_id=f"run{version}")

    def get_model_version_by_alias(self, name, alias):
        assert alias == "champion"
        if self.champion is None:
            raise RuntimeError("alias not found")
        return self.get_model_version(name, self.champion)

    def log_artifacts(self, run_id, local_dir, artifact_path=None):
        shutil.copytree(local_dir, self.root / run_id / artifact_path)

    def download_artifacts(self, run_id, path, dst_path=None):
        return shutil.copytree(self.root / run_id / path, f"{dst_path}/{path}")


def test_mlflow_round_trip(proj, made, monkeypatch, tmp_path):
    fake = FakeMlflow(tmp_path / "mlflow")
    B.save_to_mlflow(made.base, fake)
    with pytest.raises(LookupError, match="champion 을 찾지 못했습니다"):
        B.load_from_mlflow(fake)
    fake.champion = "4"                                        # 기준을 저장하지 않은 버전이 champion
    with pytest.raises(LookupError, match="champion v4"):
        B.load_from_mlflow(fake)
    fake.champion = "3"
    assert B.load_from_mlflow(fake).thresholds == made.base.thresholds
    monkeypatch.delenv("DRIFT_BASELINE_DIR")                   # 로컬 폴더가 없으면 run_drift 도 MLflow 를 쓴다
    monkeypatch.setattr(B, "_client", lambda: fake)
    assert D.run_drift(1, _csv(proj, *REFERENCE)) is False


# ---- 판정과 기록 --------------------------------------------------------------
def test_day_label():
    assert D.day_label(5) == "5" and D.day_label("05") == "5" and D.day_label("DRIFT") == "drift"
    with pytest.raises(ValueError):
        D.day_label("x")


def test_same_distribution_not_detected(proj):
    assert D.run_drift(1, _csv(proj, *REFERENCE)) is False
    (r,), items = _rows(proj), _rows(proj, "drift_items")
    assert list(r) == ["ts", "day", "drift_share", "detected", "report_path", "recall", "pred_rate", "true_rate"]
    assert r["day"] == "1" and r["detected"] == 0 and r["drift_share"] == 0
    assert r["report_path"].endswith("drift_1.html") and (proj / "reports" / "drift_1.html").exists()
    assert len(r["ts"]) == 19 and r["ts"][10] == " "          # UTC 'YYYY-MM-DD HH:MM:SS'
    assert r["recall"] is None                                 # predictions·labels 표가 없으면 비움
    assert len(items) == N_ITEMS and {(i["ts"], i["day"]) for i in items} == {(r["ts"], "1")}
    assert all(i["distance"] == 0 for i in items)


def test_distance_equal_to_threshold_not_detected(proj):
    assert D.run_drift(1, _csv(proj, *VAL)) is False           # val 자신은 모든 거리가 임계값과 같다. 초과해야 감지


def test_rounding_error_is_not_drift():
    assert not exceeds(0.0375 + 1e-15, 0.0375) and exceeds(0.0376, 0.0375)


@pytest.mark.parametrize("stop, error, over, detected", [
    (30, 20, [], False),
    (300, 20, ["쓰기 멈춤"], False),                         # 1개만 넘으면 거리가 커도 감지하지 않는다
    (300, 300, ["쓰기 멈춤", "삭제 오류"], True),             # 2개부터 감지한다
])
def test_two_groups_are_needed(proj, made, stop, error, over, detected):
    batch = _csv(proj, *REFERENCE[:2], (STOP, stop), REFERENCE[3], (DELETE_ERROR, error), *REFERENCE[5:])
    limits = {n: None if t is None else 0.06 for n, t in made.base.thresholds.items()}
    r = D.measure(1, batch, B.Baseline(made.base.table, made.base.known, limits, "3", 1), save_report=False)
    assert r["drifted_cols"] == over and r["detected"] is detected and r["drift_share"] == pytest.approx(len(over) / 4)


def test_drift_rows(proj, made):
    batch = _csv(proj, (NORMAL, 700), (READ, 200), (STOP, 200), (DELETE_ERROR, 100), (CONFIRMED, 10))
    assert D.run_drift("drift", batch) is True
    (r,), items = _rows(proj), {i["name"]: i for i in _rows(proj, "drift_items")}
    assert r["day"] == "drift" and r["detected"] == 1 and len(items) == N_ITEMS
    stop = items["쓰기 멈춤"]
    assert stop["kind"] == "flow" and stop["exceeded"] == 1 and stop["distance"] > stop["threshold"]
    assert stop["ref_value"] == pytest.approx(3.0) and stop["cur_value"] == pytest.approx(200 / 1200 * 100)     # %
    e26 = items["E26"]
    assert e26["kind"] == "event" and e26["cur_value"] == pytest.approx(1000 * 3 / 1200)                     # 평균 횟수
    assert items["흐름 전체"]["ref_value"] is None and items["흐름 전체"]["cur_value"] is None
    judged = [i for i in items.values() if i["exceeded"] is not None]
    assert {i["name"] for i in judged} == set(S.FLOW_GROUPS) and all(i["threshold"] for i in judged)
    assert r["drift_share"] == pytest.approx(sum(i["exceeded"] for i in judged) / len(judged))


def test_items_without_threshold_do_not_count(proj):
    """읽기 횟수만 크게 바꾼다. 거리는 기록하지만 감지하지 않는다."""
    def more(ev):
        return [*WRITE, *["E3"] * 50, "E23", "E23", "E23", "E21", "E21", "E21"] if ev in (NORMAL, READ) else ev
    parts = [(more(ev), n) for ev, n in REFERENCE]
    assert D.run_drift(1, _csv(proj, *parts)) is False
    items = {i["name"]: i for i in _rows(proj, "drift_items")}
    assert items["E3"]["distance"] > 0.5 and items["E3"]["threshold"] is None and items["E3"]["exceeded"] is None


def test_report_matches_judgement(proj, made, monkeypatch):
    """리포트에 넘기는 기준이 판정과 같다: 초과한 항목만 드리프트로 표시되고, 2개 이상이어야 전체가 드리프트다."""
    import evidently
    seen = []

    class Spy(evidently.Report):
        def run(self, *a, **k):
            seen.append(super().run(*a, **k))
            return seen[-1]

    monkeypatch.setattr(evidently, "Report", Spy)
    for parts in (VAL, (*REFERENCE[:2], (STOP, 300), *REFERENCE[3:]), ((NORMAL, 700), (READ, 200), (STOP, 200))):
        r = D.measure(1, _csv(proj, *parts), made.base)
        m = next(m for m in seen[-1].dict()["metrics"] if "DriftedColumnsCount" in str(m["config"].get("type")))
        assert int(m["value"]["count"]) == len(r["drifted_cols"])
        assert (m["value"]["share"] >= m["config"]["drift_share"]) is r["detected"]


def test_failed_item_write_leaves_nothing(proj, monkeypatch):
    real = D.judge
    monkeypatch.setattr(D, "judge", lambda *a: [*real(*a)[:-1], {**real(*a)[-1], "name": None}])   # NOT NULL 위반
    with pytest.raises(sqlite3.IntegrityError):
        D.run_drift(1, _csv(proj, *REFERENCE))
    assert _rows(proj) == [] and _rows(proj, "drift_items") == []


def test_signals_table_is_not_written(proj):
    D.run_drift(1, _csv(proj, *REFERENCE))
    assert {t["name"] for t in _rows(proj, "sqlite_master")} == {"drift", "drift_items"}


def test_concept_metrics_and_row(proj):
    from monitoring.concept import concept_metrics
    from monitoring.opsdb import connect
    con = connect(proj / "db" / "ops.db")
    con.executescript("""
    CREATE TABLE predictions (ts TEXT NOT NULL, block_id TEXT NOT NULL, day INTEGER,
      anomaly_prob REAL NOT NULL, is_anomaly INTEGER NOT NULL, model_version TEXT NOT NULL);
    CREATE TABLE labels (block_id TEXT NOT NULL, day INTEGER, label INTEGER NOT NULL, arrived_ts TEXT NOT NULL);""")
    t = "2026-12-10 03:00:00"
    # 1일차: 실제 이상 4건 중 3건 잡음, 이상 판정 5건 / 10건
    preds = [(f"b{i}", 1, 1 if i in (0, 1, 2, 5, 6) else 0) for i in range(10)]
    labels = [(f"b{i}", 1, 1 if i in (0, 1, 2, 3) else 0) for i in range(10)]
    # 드리프트 배치(day NULL)는 block_id 가 같아도 섞이지 않는다
    preds += [("b0", None, 0), ("b1", None, 0)]
    labels += [("b0", None, 1), ("b1", None, 0)]
    preds.append(("b3", 1, 0))   # 같은 블록 재판정 → 마지막 것
    con.executemany("INSERT INTO predictions VALUES (?,?,?,0.5,?,'3')", [(t, b, d, y) for b, d, y in preds])
    con.executemany("INSERT INTO labels VALUES (?,?,?,?)", [(b, d, y, t) for b, d, y in labels])
    con.commit()
    m = concept_metrics(con, 1)
    assert m["n"] == 10 and m["recall"] == pytest.approx(0.75) and m["pred_rate"] == pytest.approx(0.5) \
        and m["true_rate"] == pytest.approx(0.4)
    md = concept_metrics(con, "drift")
    assert md["n"] == 2 and md["recall"] == 0.0 and md["true_rate"] == 0.5
    assert concept_metrics(con, 9)["n"] == 0
    con.close()
    D.run_drift(1, _csv(proj, *REFERENCE))
    r = _rows(proj)[-1]
    assert r["recall"] == pytest.approx(0.75) and r["pred_rate"] == pytest.approx(0.5) and r["true_rate"] == pytest.approx(0.4)
