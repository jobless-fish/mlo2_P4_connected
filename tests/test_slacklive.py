"""③ slacklive.py: 실제 Slack 이 아니면 시작하지 않고, 실제로 도착한 것만 실제 Slack 으로 센다."""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))
from common import slacklive  # noqa: E402


def _run(tmp_path, url):
    env = {**os.environ, "SLACK_WEBHOOK_URL": url, "SLACK_WEBHOOK_ALERTS": "", "SLACK_WEBHOOK_PIPELINE": ""}
    return subprocess.run([sys.executable, "dags/common/slacklive.py", "--out", str(tmp_path / "out")], cwd=ROOT, env=env,
                          capture_output=True, text=True, encoding="utf-8", timeout=60)


def test_refuses_without_real_slack(tmp_path):
    assert _run(tmp_path, "").returncode == 2
    res = _run(tmp_path, "http://127.0.0.1:9/secret-path")
    assert res.returncode == 2 and "로컬 수신기" in res.stdout
    assert "secret-path" not in res.stdout + res.stderr
    assert not (tmp_path / "out").exists()


def test_sample_blocks_trigger_alert_not_rollback():
    """장애 구간 표본은 어느 30초(600건)를 잘라도 알림 최소 건수를 넘고 롤백 기준(15%)에는 안 닿는다."""
    train, live = slacklive.load_blocks()
    assert len(train) == 10000 and len(live) == 4800
    for i in range(0, 4800, 600):
        bad = sum(r["label"] == "1" for r in live[i:i + 600])
        assert 10 <= bad < 90, (i, bad)
    assert not {r["block_id"] for r in train} & {r["block_id"] for r in live}


def test_report_counts_only_real_slack(tmp_path):
    base = {"alert_ts": "2026-12-22T09:00:00+00:00", "title": "[이상]", "at": "2026-12-22T09:00:00.100+00:00", "elapsed_ms": 200}
    rows = [{**base, "kind": "anomaly", "channel": "slack#alerts", "status": "delivered", "detail": "HTTP 200 · 실제 Slack"},
            {**base, "kind": "rollback", "channel": "slack#alerts", "status": "delivered", "detail": "HTTP 200 · 로컬 수신기"},
            {**base, "kind": "anomaly", "channel": "email", "status": "not_configured", "detail": "SMTP_HOST 없음", "at": None}]
    body = slacklive.report(tmp_path, {"ok": False, "started": "a", "ended": "b", "commit": "", "rollback_time": None}, [], rows)
    assert "[이상] 1건, [롤백] 0건" in body and "**실패**" in body


def test_repeat_report_uses_median_and_keeps_failures():
    ok = {"ok": True, "error": "", "start": "2026-12-23T00:33:36.039+00:00", "end": "2026-12-23T00:34:32.183+00:00"}
    runs = [{**ok, "n": 1, "delay": 0, "seconds": 56.1, "ms": {"anomaly": [263], "rollback": [595, 213]}},
            {**ok, "n": 2, "delay": 10, "seconds": 46.0, "ms": {"anomaly": [200], "rollback": [300, 100]}},
            {**ok, "n": 3, "delay": 20, "seconds": 36.0, "ms": {"anomaly": [250], "rollback": [400, 200]}},
            {"n": 4, "delay": 25, "ok": False, "error": "RuntimeError: 시험", "start": None, "end": None, "seconds": None, "ms": {}}]
    body = slacklive.repeat_report(runs)
    assert "4회 중 3회 성공" in body and "| 3 | **46.0 · 36.0 · 56.1** |" in body
    assert "| 3 | 250.0 · 200.0 · 263.0 |" in body and "실패: RuntimeError: 시험" in body
