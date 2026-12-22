"""streamer/measure.py 시험. 작은 임시 모델과 TestClient로 실제 HTTP 없이 돌린다.

    python -m pytest tests/test_measure.py -q
"""

import importlib
import sqlite3

import joblib
import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient
from sklearn.linear_model import LogisticRegression

from streamer import measure

FEATURES = [f"E{i}" for i in range(1, 30)]
pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")


def test_score_counts_and_skips_failures():
    labels = [1, 1, 0, 0, 0, 1]
    preds = [1, 0, 1, 0, None, 1]  # 5번째는 실패
    r = measure.score(3, labels, preds, [5.0, 7.0], "2", alert_rate=0.04, alert_min=1, rollback_rate=0.15)
    assert (r.rows, r.failed, r.tp, r.fp, r.fn) == (5, 1, 2, 1, 1)
    assert r.precision == pytest.approx(2 / 3) and r.recall == pytest.approx(2 / 3)
    assert r.pred_rate == pytest.approx(3 / 5) and r.alert and r.rollback


def test_alert_needs_min_anomalies():
    r = measure.score(1, [0] * 20 + [1], [0] * 20 + [1], [], "1", alert_rate=0.04, alert_min=10, rollback_rate=0.15)
    assert r.pred_rate > 0.04 and not r.alert  # 비율은 넘지만 건수 부족


@pytest.fixture()
def api(tmp_path, monkeypatch):
    rng = np.random.default_rng(0)
    X = pd.DataFrame(rng.integers(0, 5, size=(300, 29)), columns=FEATURES)
    y = (X["E20"] > 2).astype(int)
    path = tmp_path / "m.joblib"
    joblib.dump(LogisticRegression(max_iter=500).fit(X, y), path)
    monkeypatch.setenv("LOCAL_MODEL_PATH", str(path))
    monkeypatch.setenv("LOCAL_MODEL_VERSION", "9")
    monkeypatch.setenv("LOCAL_MODEL_THRESHOLD", "0.5")
    monkeypatch.setenv("OPS_DB", str(tmp_path / "ops.db"))
    import api.main
    importlib.reload(api.main)
    data = tmp_path / "data"
    data.mkdir()
    for batch in (1, 2):
        Xd = pd.DataFrame(rng.integers(0, 5, size=(1500, 29)), columns=FEATURES)  # 1,000건 묶음 2번
        ids = [f"blk_{batch}_{i}" for i in range(len(Xd))]
        trace = ["[" + ",".join(e for e in FEATURES for _ in range(row[e])) + "]" for row in Xd.to_dict("records")]
        pd.DataFrame({"BlockId": ids, "Features": trace}).to_csv(data / f"batch_{batch:02d}.csv", index=False)
        pd.DataFrame({"BlockId": ids, "Label": np.where(Xd["E20"] > 2, "Fail", "Success")}).to_csv(
            data / f"batch_{batch:02d}_truth.csv", index=False)
    with TestClient(api.main.app) as c:
        yield c, tmp_path


def _wire(monkeypatch, client):
    """measure 가 쓰는 requests.Session 을 TestClient 로 바꿔 끼운다."""
    monkeypatch.setattr(measure.requests, "Session", lambda: client)


@pytest.mark.parametrize("mode", ["batch", "single"])
def test_main_end_to_end(api, monkeypatch, mode):
    client, tmp = api
    _wire(monkeypatch, client)
    out = tmp / "out"
    limit = ["--limit", "50"] if mode == "single" else []
    results = measure.main(["--batches", "1", "2", "--batches-dir", str(tmp / "data"), "--api", "http://testserver",
                            "--mode", mode, "--out", str(out), *limit])
    assert [r.batch for r in results] == [1, 2]
    assert all(r.failed == 0 and r.model_version == "9" for r in results)
    assert all(r.recall > 0.8 for r in results)  # 정답 규칙을 배운 모델이라 잘 맞아야 한다
    assert results[0].rows == (50 if mode == "single" else 1500)
    assert (out / "measure.csv").exists() and "② 배치 실측 결과" in (out / "measure.md").read_text("utf-8")
    # batch 기본은 DB에 남기지 않는다. single 은 /predict 라서 API가 항상 기록한다.
    db = tmp / "ops.db"
    count = sqlite3.connect(db).execute("SELECT COUNT(*) FROM predictions").fetchone()[0] if db.exists() else 0
    assert count == (0 if mode == "batch" else 100)


def test_save_writes_predictions_and_labels(api, monkeypatch):
    client, tmp = api
    _wire(monkeypatch, client)
    measure.main(["--batches", "1", "--batches-dir", str(tmp / "data"), "--api", "http://testserver",
                  "--out", str(tmp / "out"), "--save"])
    con = sqlite3.connect(tmp / "ops.db")
    assert con.execute("SELECT COUNT(*) FROM predictions WHERE batch=1").fetchone()[0] == 1500
    assert con.execute("SELECT COUNT(*) FROM labels WHERE batch=1").fetchone()[0] == 1500
