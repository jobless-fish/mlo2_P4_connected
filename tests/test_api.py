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
    r = client.post("/predict", json={"block_id": "blk_1", "counts": {"E20": 4}, "batch": 5})
    assert r.status_code == 200
    body = r.json()
    assert body["is_anomaly"] is True and body["model_version"] == "7" and body["threshold"] == 0.5
    assert body["status"] == "ok"
    rows = sqlite3.connect(client.db_path).execute("SELECT block_id, batch, is_anomaly, model_version FROM predictions").fetchall()
    assert rows == [("blk_1", 5, 1, "7")]


def test_missing_events_are_zero(client):
    r = client.post("/predict", json={"block_id": "blk_2", "counts": {}})
    assert r.status_code == 200 and r.json()["is_anomaly"] is False


def _rows(client, sql):
    return sqlite3.connect(client.db_path).execute(sql).fetchall()


@pytest.mark.parametrize("payload", [
    {"block_id": "b", "counts": {"E1": -1}},          # 음수
    {"block_id": "b", "counts": {"E1": "x"}},         # 정수 아님
    {"block_id": "b", "counts": {"foo": 1}},          # 템플릿 형식이 아닌 키
    {"block_id": "b", "counts": {"E0": 1}},           # E0 은 없는 형식
    {"block_id": "b", "counts": {}, "label": 1},      # 정답을 섞어 보냄
    {"block_id": "", "counts": {}},                   # 빈 ID
    {"counts": {}},                                   # ID 없음
])
def test_bad_input_422_and_quarantined(client, payload):
    """깨진 입력: 422 거절 + quarantine(invalid_input) 기록, predictions 에는 안 들어감."""
    assert client.post("/predict", json=payload).status_code == 422
    assert _rows(client, "SELECT reason FROM quarantine") == [("invalid_input",)]
    assert _rows(client, "SELECT COUNT(*) FROM predictions") == [(0,)]


def test_unknown_template_held_202(client):
    """미지 템플릿: 202 보류 + quarantine(unknown_template), predictions·경보율에 섞이지 않음."""
    r = client.post("/predict", json={"block_id": "blk_u", "counts": {"E20": 4, "E31": 1, "E30": 2}, "batch": 5})
    assert r.status_code == 202
    body = r.json()
    assert body["status"] == "held" and body["reason"] == "unknown_template"
    assert body["unknown_templates"] == ["E30", "E31"] and body["is_anomaly"] is None
    assert 0 <= body["anomaly_prob_known"] <= 1 and body["model_version"] == "7"
    rows = _rows(client, "SELECT block_id, batch, reason, detail, model_version FROM quarantine")
    assert rows == [("blk_u", 5, "unknown_template", '{"unknown_templates": {"E30": 2, "E31": 1}}', "7")]
    assert _rows(client, "SELECT COUNT(*) FROM predictions") == [(0,)]


def test_unknown_template_zero_is_ignored(client):
    """미지 템플릿 값이 0 이면 없는 것으로 보고 그대로 판정한다."""
    r = client.post("/predict", json={"block_id": "b", "counts": {"E20": 4, "E30": 0}})
    assert r.status_code == 200 and r.json()["status"] == "ok" and r.json()["is_anomaly"] is True


def test_batch_mixed_held_and_judged(client):
    items = [{"block_id": "ok1", "counts": {"E20": 4}}, {"block_id": "u1", "counts": {"E40": 3}},
             {"block_id": "ok2", "counts": {}}]
    r = client.post("/predict/batch", json={"items": items})
    body = r.json()
    assert r.status_code == 200 and body["count"] == 3 and body["held"] == 1 and body["anomalies"] == 1
    assert [x["status"] for x in body["results"]] == ["ok", "held", "ok"]
    assert _rows(client, "SELECT COUNT(*) FROM quarantine") == [(0,)]  # save=false 면 기록 안 함
    client.post("/predict/batch", json={"items": items, "save": True})
    assert _rows(client, "SELECT COUNT(*) FROM predictions") == [(2,)]
    assert _rows(client, "SELECT block_id, reason FROM quarantine") == [("u1", "unknown_template")]


def test_batch_invalid_is_422_and_quarantined(client):
    r = client.post("/predict/batch", json={"items": [{"block_id": "b", "counts": {"E1": -1}}]})
    assert r.status_code == 422
    assert _rows(client, "SELECT block_id, reason FROM quarantine") == [(None, "invalid_input")]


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


@pytest.mark.parametrize("ddl", [
    "CREATE TABLE predictions (ts TEXT, block_id TEXT, day INTEGER)",
    "CREATE TABLE drift (ts TEXT, day TEXT)",
])
def test_old_day_db_is_refused_untouched(tmp_path, ddl):
    """옛 일차 DB: 3일차와 배치 3 은 다른 데이터라 바꾸지 않고 멈춘다. 파일 내용은 그대로다."""
    import sqlite3

    from api import db
    path = tmp_path / "ops.db"
    con = sqlite3.connect(path)
    con.execute(ddl)
    con.commit()
    con.close()
    with pytest.raises(RuntimeError, match="다른 폴더로 옮긴 뒤"):
        db.init_db(str(path))
    con = sqlite3.connect(path)
    tables = con.execute("SELECT sql FROM sqlite_master WHERE type='table'").fetchall()
    con.close()
    assert tables == [(ddl,)]
    path.rename(tmp_path / "옛.db")          # 옮기면 배치 구조의 새 DB 로 시작한다
    db.init_db(str(path))
    db.save_label("b1", 2, 0, str(path))
    assert db.present_ids("labels", 2, str(path)) == {"b1"}


def test_request_log_records_each_judge_call(client):
    """② 대시보드 API·송신 탭: 판정 요청마다 결과 코드·응답시간·블록 수를 api_requests 에 남긴다."""
    client.get("/health")                                                   # 점검 요청은 남기지 않음
    client.post("/predict", json={"block_id": "a", "counts": {"E20": 4}})  # 200 판정
    client.post("/predict", json={"block_id": "b", "counts": {"E30": 1}})  # 202 보류
    client.post("/predict", json={"block_id": "c", "counts": {"E5": -1}})  # 422 거절
    client.post("/predict/batch", json={"items": [{"block_id": f"x{i}", "counts": {}} for i in range(3)]
                                        + [{"block_id": "y", "counts": {"E31": 2}}], "save": True})
    rows = sqlite3.connect(client.db_path).execute(
        "SELECT path, status, items, held, model_version, ms > 0, served_by != '' FROM api_requests ORDER BY rowid").fetchall()
    assert rows == [("/predict", 200, 1, 0, "7", 1, 1),
                    ("/predict", 202, 1, 1, "7", 1, 1),
                    ("/predict", 422, None, None, "7", 1, 1),
                    ("/predict/batch", 200, 4, 1, "7", 1, 1)]


def test_request_log_can_be_turned_off(client, monkeypatch):
    import api.main
    monkeypatch.setattr(api.main, "REQUEST_LOG", False)
    client.post("/predict", json={"block_id": "a", "counts": {}})
    n = sqlite3.connect(client.db_path).execute("SELECT COUNT(*) FROM api_requests").fetchone()[0]
    assert n == 0
