"""streamer/replay_latency.py 분석 부분 시험 (재생·③ 감시 없이 가짜 기록으로).

    python -m pytest tests/test_replay_latency.py -q
"""

from datetime import datetime, timedelta, timezone

import pandas as pd

from streamer import replay_latency as rl

T0 = datetime(2026, 12, 14, 3, 30, tzinfo=timezone.utc)


def at(s):
    return T0 + timedelta(seconds=s)


def _sent():
    rows = []
    for i in range(60):          # 구간 1: 0~29초 정상
        rows.append({"segment": 1, "batch": 4, "block_id": f"a{i}", "label": 0, "sent_at": at(i * 0.5),
                     "outcome": "ok", "ms": 15.0, "is_anomaly": False})
    for i in range(60):          # 구간 2: 30~59초, 10초부터 장애
        lab = int(i >= 21)          # 장애 시작 40.5초
        rows.append({"segment": 2, "batch": 3, "block_id": f"b{i}", "label": lab, "sent_at": at(30 + i * 0.5),
                     "outcome": "ok", "ms": 20.0, "is_anomaly": bool(lab)})
    return pd.DataFrame(rows)


def test_parse_scenario():
    assert rl.parse_scenario("4@1200:600, 3:20, 1") == [(4, 1200, 600), (3, 0, 20), (1, 0, None)]


def test_analyze_delays_and_segments():
    t = pd.DataFrame([
        {"window_start": at(30).isoformat(), "window_end": at(60).isoformat(), "total": 60, "anomalies": 40,
         "first_anomaly_ts": at(40.9).replace(microsecond=0).isoformat(),   # 초 단위 기록(40초) → -0.5초 오차는 0
         "rule_met_ts": at(45).isoformat(), "sent_at": at(62).isoformat(), "skipped": "", "decided_at": at(62).isoformat()},
        {"window_start": at(60).isoformat(), "window_end": at(90).isoformat(), "total": 0, "anomalies": 0,
         "first_anomaly_ts": None, "rule_met_ts": None, "sent_at": None, "skipped": "쿨다운", "decided_at": at(92).isoformat()},
    ])
    alerts, segs = rl.analyze(_sent(), t)
    a = alerts.iloc[0]
    assert a["segment"] == 2 and bool(a["sent"]) is True
    assert a["start_to_first_s"] == 0.0
    assert a["first_to_rule_s"] == 5.0 and a["rule_to_sent_s"] == 17.0 and a["start_to_sent_s"] == 21.5
    s1, s2 = segs.iloc[0], segs.iloc[1]
    assert s1["alerts_sent"] == 0 and pd.isna(s1["first_fault_to_first_alert_s"])
    assert s2["alerts_sent"] == 1 and s2["first_fault_to_first_alert_s"] == 21.5
    md = rl.to_markdown(alerts, segs, {"when": "x", "scenario": "4:60,3:60", "rate": 2, "every": 30, "rule": "r"})
    assert "nan" not in md and "21.5초" in md and "알림이 안 나간 구간 번호: [1]" in md


def test_secs_from_send():
    assert rl.secs_from_send(at(10.4), at(10)) == 0.0
    assert rl.secs_from_send(at(10), at(13)) == 3.0
    assert rl.secs_from_send(None, at(1)) is None
