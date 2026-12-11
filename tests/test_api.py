"""② API 단위 테스트. MLflow 없이 작은 임시 모델 파일로 돌린다.

    python -m pytest tests/test_api.py -q
"""

import importlib
import sqlite3

import joblib
import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient
from sklearn.linear_model import LogisticRegression

FEATURES = [f"E{i}" for i in range(1, 30)]


@pytest.fixture()
def client(tmp_path, monkeypatch):
    rng = np.random.default_rng(0)
    X = pd.DataFrame(rng.integers(0, 5, size=(200, 29)), columns=FEATURES)
    y = (X["E20"] > 2).astype(int)  # E20이 많으면 이상
    path = tmp_path / "m.joblib"
    joblib.dump(LogisticRegression(max_iter=500).fit(X, y), path)
    monkeypatch.setenv("LOCAL_MODEL_PATH", str(path))
    monkeypatch.setenv("LOCAL_MODEL_VERSION", "7")
    monkeypatch.setenv("LOCAL_MODEL_THRESHOLD", "0.5")
    monkeypatch.setenv("DB_PATH", str(tmp_path / "ops.db"))
    import api.main
    importlib.reload(api.main)  # 환경 변수를 새로 읽은 state로
    with TestClient(api.main.app) as c:
        c.db_path = tmp_path / "ops.db"
        yield c


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "model_loaded": True, "model_version": "7"}
    assert "X-Process-Time-ms" in r.headers
    assert r.headers["X-Served-By"]  # 쿠버네티스 시연: 응답한 파드 이름


def test_predict_saves_row(client):
    r = client.post("/predict", json={"block_id": "blk_1", "counts": {"E20": 4}, "day": 5})
    assert r.status_code == 200
    body = r.json()
    assert body["is_anomaly"] is True and body["model_version"] == "7" and body["threshold"] == 0.5
    rows = sqlite3.connect(client.db_path).execute("SELECT block_id, day, is_anomaly, model_version FROM predictions").fetchall()
    assert rows == [("blk_1", 5, 1, "7")]


def test_missing_events_are_zero(client):
    r = client.post("/predict", json={"block_id": "blk_2", "counts": {}})
    assert r.status_code == 200 and r.json()["is_anomaly"] is False


@pytest.mark.parametrize("payload", [
    {"block_id": "b", "counts": {"E30": 1}},          # 없는 이벤트
    {"block_id": "b", "counts": {"E1": -1}},          # 음수
    {"block_id": "b", "counts": {}, "label": 1},      # 정답을 섞어 보냄
    {"block_id": "", "counts": {}},                   # 빈 ID
    {"counts": {}},                                   # ID 없음
])
def test_bad_input_422(client, payload):
    assert client.post("/predict", json=payload).status_code == 422


def test_batch_not_saved_by_default(client):
    items = [{"block_id": f"b{i}", "counts": {"E20": i}} for i in range(5)]
    r = client.post("/predict/batch", json={"items": items})
    assert r.status_code == 200 and r.json()["count"] == 5
    n = sqlite3.connect(client.db_path).execute("SELECT COUNT(*) FROM predictions").fetchone()[0]
    assert n == 0
    client.post("/predict/batch", json={"items": items, "save": True})
    n = sqlite3.connect(client.db_path).execute("SELECT COUNT(*) FROM predictions").fetchone()[0]
    assert n == 5


def test_model_and_reload(client, monkeypatch):
    assert client.get("/model").json()["version"] == "7"
    monkeypatch.setenv("LOCAL_MODEL_VERSION", "8")
    monkeypatch.setenv("LOCAL_MODEL_THRESHOLD", "0.0")
    r = client.post("/reload").json()
    assert r == {"previous_version": "7", "model_version": "8", "threshold": 0.0, "changed": True}
    # 기준값 0.0 = 모든 블록을 이상으로 판정 (수정안의 나쁜 모델)
    assert client.post("/predict", json={"block_id": "b", "counts": {}}).json()["is_anomaly"] is True


def test_reload_failure_keeps_old_model(client, monkeypatch):
    monkeypatch.setenv("LOCAL_MODEL_PATH", "/no/such/file.joblib")
    assert client.post("/reload").status_code == 503
    assert client.get("/health").json()["model_version"] == "7"
    assert client.post("/predict", json={"block_id": "b", "counts": {}}).status_code == 200


def test_no_model_returns_503(tmp_path, monkeypatch):
    monkeypatch.setenv("LOCAL_MODEL_PATH", str(tmp_path / "missing.joblib"))
    monkeypatch.setenv("DB_PATH", str(tmp_path / "ops.db"))
    import api.main
    importlib.reload(api.main)
    with TestClient(api.main.app) as c:
        assert c.get("/health").status_code == 503
        assert c.post("/predict", json={"block_id": "b", "counts": {}}).status_code == 503


def test_ops_db_env_wins(monkeypatch, tmp_path):
    """명세서 16-7: ③과 같은 OPS_DB를 먼저 읽고, 없으면 DB_PATH."""
    from api import db
    monkeypatch.setenv("DB_PATH", str(tmp_path / "old.db"))
    monkeypatch.delenv("OPS_DB", raising=False)
    assert db.db_path() == str(tmp_path / "old.db")
    monkeypatch.setenv("OPS_DB", str(tmp_path / "ops.db"))
    assert db.db_path() == str(tmp_path / "ops.db")
