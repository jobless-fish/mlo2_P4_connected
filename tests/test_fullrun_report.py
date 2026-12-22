"""③ fullrun.py: 롤백 소요 시간의 시작·끝과 알림 수신 환경 표 (피드백 2차)."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))
from common import fullrun  # noqa: E402


def _versions(day):
    path = ROOT / "docs" / "evidence" / f"fullrun-local-{day}" / "api_versions.jsonl"
    return [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines()]


def test_rollback_time_from_recorded_runs():
    """문서에 적은 48.2초·40.1초가 저장된 기록에서 그대로 나온다."""
    assert fullrun.rollback_time(_versions("20261222"), "2", "3")["seconds"] == 48.2
    assert fullrun.rollback_time(_versions("20261221"), "2", "3")["seconds"] == 40.1


def test_rollback_time_needs_both_ends():
    rows = [{"at": "2026-12-22T01:00:00.000+00:00", "version": "2"}, {"at": "2026-12-22T01:00:10.000+00:00", "version": "3"}]
    assert fullrun.rollback_time(rows, "2", "3") is None      # 아직 안 돌아옴
    assert fullrun.rollback_time(rows[:1], "2", "3") is None  # 나쁜 모델이 반영된 적 없음
    assert fullrun.rollback_time(rows, "2", None) is None
    rows += [{"at": "2026-12-22T01:00:20.000+00:00", "version": None}, {"at": "2026-12-22T01:00:43.000+00:00", "version": "2"}]
    assert fullrun.rollback_time(rows, "2", "3")["seconds"] == 33.0   # 잠깐 못 읽은 줄은 끝이 아니다


def test_receive_table_separates_places():
    rows = [{"channel": "slack#alerts", "status": "delivered", "elapsed_ms": 270, "detail": "HTTP 200 · 실제 Slack"},
            {"channel": "slack#alerts", "status": "delivered", "elapsed_ms": 4, "detail": "HTTP 200"},
            {"channel": "email", "status": "not_configured", "elapsed_ms": 0, "detail": "SMTP_HOST 없음"}]
    text = "\n".join(fullrun.receive_table(rows))
    assert "| slack#alerts | 실제 Slack | 1 | 1 | 270 ms · 270 ms |" in text
    assert "| slack#alerts | 모름 | 1 | 1 | 4 ms · 4 ms |" in text      # 옛 기록에는 받는 곳이 없다
    assert "| email | 설정 없음 | 0 | 0 | - |" in text
