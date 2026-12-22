"""송신기 보조 함수와 미지 템플릿 샘플 생성기 시험 (predict_api v2).

    python -m pytest tests/test_send.py -q
"""

import importlib.util
from pathlib import Path

import pandas as pd
import pytest

from streamer import send

FEATURES = [f"E{i}" for i in range(1, 30)]
ROOT = Path(__file__).resolve().parents[1]


def _frame(n=50):
    df = pd.DataFrame({f: [1] * n for f in FEATURES})
    df.insert(0, "seq", range(n))
    df.insert(0, "block_id", [f"blk_{i}" for i in range(n)])
    df["label"] = [i % 10 == 0 for i in range(n)]
    df["label"] = df["label"].astype(int)
    df["batch"] = 3
    return df


def test_extra_columns_and_counts():
    df = _frame(3).assign(E30=[0, 2, 0], E31=[0, 1, 0], broken=[0, 0, 1])
    extra = send.extra_template_columns(df)
    assert extra == ["E30", "E31"]  # broken·label·seq·batch 는 템플릿이 아님
    recs = df.to_dict("records")
    assert "E30" not in send.make_counts(recs[0], extra)          # 0 이면 안 보냄
    assert send.make_counts(recs[1], extra)["E30"] == 2 and send.make_counts(recs[1], extra)["E31"] == 1


class _Resp:
    def __init__(self, code, body=None):
        self.status_code, self._body, self.text = code, body or {}, str(body)

    def json(self):
        return self._body


class _Session:
    def __init__(self, codes):
        self.codes, self.calls = list(codes), 0

    def post(self, url, json, timeout):
        self.calls += 1
        return _Resp(self.codes.pop(0), {"status": "x"})


@pytest.mark.parametrize("codes,outcome,calls", [
    ([200], "ok", 1),
    ([202], "held", 1),       # 보류는 재시도하지 않는다
    ([422], "rejected", 1),   # 거절도 재시도하지 않는다
    ([503, 200], "ok", 2),    # 일시 장애는 재시도 후 성공
])
def test_post_with_retry_outcomes(monkeypatch, codes, outcome, calls):
    monkeypatch.setattr(send.time, "sleep", lambda s: None)
    sess = _Session(codes)
    _, _, got = send.post_with_retry(sess, "http://x/predict", {"block_id": "b"}, 1.0)
    assert got == outcome and sess.calls == calls


def test_post_with_retry_gives_up(monkeypatch):
    monkeypatch.setattr(send.time, "sleep", lambda s: None)
    sess = _Session([503] * 4)
    assert send.post_with_retry(sess, "http://x", {}, 1.0) == (None, None, "failed")


def test_make_unknown_samples():
    spec = importlib.util.spec_from_file_location("mus", ROOT / "dev" / "make_unknown_samples.py")
    mus = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mus)
    df = mus.make(_frame(200), rows=100, unknown=0.1, broken=0.05, seed=1)
    assert len(df) == 100 and (df["E30"] > 0).sum() == 10 and df["broken"].sum() == 5
    assert ((df["E30"] > 0) & (df["broken"] == 1)).sum() == 0  # 둘이 겹치지 않음
    assert list(df["seq"]) == list(range(100))


# ---------------------------------------------------------------------------
# 배치 송신 (블록 단위 운영, 12/21)
# ---------------------------------------------------------------------------
def _write_batch(folder: Path, n=5):
    ids = [f"blk_{i}" for i in range(n)]
    feats = ["[E5,E22,E5,E11,E9,E26]" if i % 2 else "[E5,E5,E22,E20,E3]" for i in range(n)]
    pd.DataFrame({"BlockId": ids, "Features": feats}).to_csv(folder / "batch_01.csv", index=False)
    pd.DataFrame({"BlockId": ids, "Label": ["Fail" if i == 0 else "Success" for i in range(n)]}).to_csv(
        folder / "batch_01_truth.csv", index=False)


def test_load_batch_counts_and_labels(tmp_path):
    _write_batch(tmp_path)
    df = send.load_batch(1, tmp_path)
    assert list(df.columns) == ["block_id", *FEATURES, "label"]
    assert df.loc[0, "E5"] == 2 and df.loc[0, "E20"] == 1 and df.loc[1, "E9"] == 1
    assert df["label"].tolist() == [1, 0, 0, 0, 0]


def test_load_batch_offset_wraps_around(tmp_path):
    _write_batch(tmp_path)
    assert send.load_batch(1, tmp_path, 3, 4)["block_id"].tolist() == ["blk_4", "blk_0", "blk_1"]
    assert len(send.load_batch(1, tmp_path, 50, 7)) == 5      # 배치보다 많이 달라고 해도 한 번씩만


class _FakeApi:
    """/predict/batch 를 흉내 낸다. down 이 참이면 연결 실패."""

    def __init__(self, db_path):
        self.down, self.db_path = False, db_path

    def post(self, url, json, timeout):
        import requests
        if self.down:
            raise requests.ConnectionError("down")
        from api import db
        items = json["items"]
        db.save_predictions([(it["block_id"], it["batch"], 0.1, 0, "t") for it in items], self.db_path)

        class R:
            status_code, text = 200, ""

            @staticmethod
            def json():
                return {"results": [{"status": "ok", "is_anomaly": 0} for _ in items]}
        return R()


def test_run_batch_refills_missing(tmp_path, monkeypatch):
    from api import db
    _write_batch(tmp_path, n=7)
    path = str(tmp_path / "ops.db")
    monkeypatch.setenv("DB_PATH", path)
    monkeypatch.setattr(send, "RETRY_WAITS", ())
    fake = _FakeApi(path)
    monkeypatch.setattr(send.requests, "Session", lambda: fake)
    real = send.send_blocks
    calls = []

    def flaky(*a, **k):   # 첫 전송은 API 가 죽어 있어 전부 실패, 다시 보내기 때는 살아 있음
        fake.down = not calls
        calls.append(len(a[2]))
        return real(*a, **k)
    monkeypatch.setattr(send, "send_blocks", flaky)
    args = type("A", (), dict(batch=1, batches_dir=tmp_path, limit=None, api="http://x", chunk=3, rate=0.0,
                              timeout=1.0, refill=3, only_missing=False,
                              offset=0, label_delay=0.0))()
    assert send.run_batch(args) == 0
    assert calls == [7, 7]
    assert db.present_ids("predictions", 1, path) == {f"blk_{i}" for i in range(7)}
    assert db.present_ids("labels", 1, path) == {f"blk_{i}" for i in range(7)}


def test_labels_arrive_late(tmp_path, monkeypatch):
    """묶어 보낼 때도 정답은 label_delay 초 뒤에 들어간다."""
    from api import db
    _write_batch(tmp_path, n=4)
    path = str(tmp_path / "ops.db")
    monkeypatch.setenv("DB_PATH", path)
    monkeypatch.delenv("OPS_DB", raising=False)
    db.init_db(path)
    slept = []
    monkeypatch.setattr(send.time, "sleep", slept.append)
    send.send_blocks(_FakeApi(path), "http://x", send.load_batch(1, tmp_path), 1, 2, 0.0, 1.0, label_delay=60)
    assert max(slept) > 50 and db.present_ids("labels", 1, path) == {f"blk_{i}" for i in range(4)}
