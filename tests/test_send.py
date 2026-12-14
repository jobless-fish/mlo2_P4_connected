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


def _day_frame(n=50):
    df = pd.DataFrame({f: [1] * n for f in FEATURES})
    df.insert(0, "seq", range(n))
    df.insert(0, "block_id", [f"blk_{i}" for i in range(n)])
    df["label"] = [i % 10 == 0 for i in range(n)]
    df["label"] = df["label"].astype(int)
    df["day"] = 3
    return df


def test_extra_columns_and_counts():
    df = _day_frame(3).assign(E30=[0, 2, 0], E31=[0, 1, 0], broken=[0, 0, 1])
    extra = send.extra_template_columns(df)
    assert extra == ["E30", "E31"]  # broken·label·seq·day 는 템플릿이 아님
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


def test_make_unknown_samples(tmp_path):
    spec = importlib.util.spec_from_file_location("mus", ROOT / "dev" / "make_unknown_samples.py")
    mus = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mus)
    _day_frame(200).to_csv(tmp_path / "day_03.csv", index=False)
    df = mus.make(tmp_path / "day_03.csv", rows=100, unknown=0.1, broken=0.05, seed=1)
    assert len(df) == 100 and (df["E30"] > 0).sum() == 10 and df["broken"].sum() == 5
    assert ((df["E30"] > 0) & (df["broken"] == 1)).sum() == 0  # 둘이 겹치지 않음
    assert list(df["seq"]) == list(range(100))
