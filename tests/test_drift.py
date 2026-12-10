"""④ 드리프트 검사: 합성 데이터로 계약(run_drift → bool, drift 표 1행, 리포트)과 개념 드리프트 계산을 확인한다.
실제 HDFS 데이터 없이 돈다.  python -m pytest tests/test_drift.py -q
"""
from __future__ import annotations

import sqlite3

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("evidently")

from monitoring import settings as S  # noqa: E402

FEATS = S.FEATURES


def _frame(n, seed, day=None, start=0):
    rng = np.random.default_rng(seed)
    df = pd.DataFrame({"block_id": [f"blk_{start + i}" for i in range(n)], "seq": range(start, start + n)})
    for i, c in enumerate(FEATS):          # 일부 열은 늘 0 (실제 HDFS 처럼 드문 이벤트)
        df[c] = 0 if i % 4 == 3 else rng.poisson(2 + i % 5, n)
    df["label"] = (rng.random(n) < 0.03).astype(int)
    if day is not None:
        df["day"] = day
    return df


@pytest.fixture()
def proj(tmp_path, monkeypatch):
    data = tmp_path / "data"
    data.mkdir()
    _frame(6000, 1).to_csv(data / "train.csv", index=False)
    for d in (1, 2, 6):
        _frame(1500, 10 + d, day=d, start=100_000 * d).to_csv(data / f"day_{d:02d}.csv", index=False)
    monkeypatch.setenv("PROJECT_DIR", str(tmp_path))
    monkeypatch.delenv("DATA_DIR", raising=False)
    monkeypatch.delenv("REPORTS_DIR", raising=False)
    monkeypatch.setenv("OPS_DB", str(tmp_path / "db" / "ops.db"))
    monkeypatch.setenv("DRIFT_SHARE_THRESHOLD", "0.25")
    return tmp_path


def _rows(p):
    con = sqlite3.connect(p / "db" / "ops.db")
    con.row_factory = sqlite3.Row
    out = [dict(r) for r in con.execute("SELECT * FROM drift ORDER BY rowid")]
    con.close()
    return out


def test_day_label():
    from monitoring.drift import day_label
    assert day_label(5) == "5" and day_label("05") == "5" and day_label("DRIFT") == "drift"
    with pytest.raises(ValueError):
        day_label("x")


def test_normal_day_not_detected(proj):
    from monitoring.drift import run_drift
    assert run_drift(1, proj / "data" / "day_01.csv") is False
    rows = _rows(proj)
    assert len(rows) == 1
    r = rows[0]
    assert r["day"] == "1" and r["detected"] == 0 and 0 <= r["drift_share"] < 0.25
    assert r["report_path"].endswith("drift_1.html") and (proj / "reports" / "drift_1.html").exists()
    assert len(r["ts"]) == 19 and r["ts"][10] == " "          # UTC 'YYYY-MM-DD HH:MM:SS'
    assert r["recall"] is None                                 # predictions·labels 표가 없으면 비움


def test_drift_batch_detected(proj, monkeypatch):
    # 드리프트 배치는 29열 중 3열(E5·E22·E11)만 바꾼다 → drift_share 는 많아야 3/29 ≈ 0.103.
    # 명세 기본값 0.25 로는 감지될 수 없어 기준을 실측(calibrate)으로 정해야 한다. 여기선 그 사이 값.
    monkeypatch.setenv("DRIFT_SHARE_THRESHOLD", "0.08")
    from monitoring.drift import run_drift
    from monitoring.make_drift_batch import make_drift_batch
    dst = make_drift_batch()
    b, d = pd.read_csv(proj / "data" / "day_06.csv"), pd.read_csv(dst)
    assert (d["E5"] == b["E5"] * 3).all() and (d["E22"] == b["E22"] * 3).all() and (d["E11"] == 0).all()
    assert (d["label"] == b["label"]).all() and set(d["day"]) == {"drift"}
    assert run_drift("drift", dst) is True
    r = _rows(proj)[-1]
    assert r["day"] == "drift" and r["detected"] == 1 and r["drift_share"] == pytest.approx(3 / 29, abs=0.01)


def test_threshold_from_env(proj, monkeypatch):
    from monitoring.drift import run_drift
    monkeypatch.setenv("DRIFT_SHARE_THRESHOLD", "0")
    assert run_drift(2, proj / "data" / "day_02.csv") is True


def test_missing_feature_column(proj):
    from monitoring.drift import run_drift
    bad = proj / "data" / "bad.csv"
    pd.read_csv(proj / "data" / "day_01.csv").drop(columns=["E7"]).to_csv(bad, index=False)
    with pytest.raises(ValueError, match="E7"):
        run_drift(1, bad)
    assert not (proj / "db" / "ops.db").exists() or _rows(proj) == []


def test_concept_metrics_and_row(proj):
    from monitoring.concept import concept_metrics
    from monitoring.drift import run_drift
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
    run_drift(1, proj / "data" / "day_01.csv")
    r = _rows(proj)[-1]
    assert r["recall"] == pytest.approx(0.75) and r["pred_rate"] == pytest.approx(0.5) and r["true_rate"] == pytest.approx(0.4)


def test_calibrate_suggests_between(proj):
    from monitoring.calibrate import calibrate
    from monitoring.make_drift_batch import make_drift_batch
    make_drift_batch()
    r = calibrate(days=(1, 2, 6))
    assert set(r["shares"]) == {"1", "2", "6", "drift"}
    assert r["suggest"] is not None and r["natural_max"] < r["suggest"] < r["drift"]
    assert not (proj / "db" / "ops.db").exists()             # 기준 재기는 기록하지 않음
