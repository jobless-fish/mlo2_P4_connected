"""
### monitor_dag — 5분마다 감시 (③ 자동화, 기획서 5-3)

| 태스크 | 하는 일 |
|---|---|
| check_api_health | GET /health. 실패하면 재시도 3회(30→60→120초) 뒤 #pipeline·메일로 실패 알림 1건 |
| aggregate | 이 실행 구간의 predictions: 건수·이상 건수·비율·모델 버전 (앞 주기도 함께) |
| decide_alert | 이상 비율 ≥ 4% 그리고 이상 10건 이상이면 send_alert, 아니면 건너뜀 |
| send_alert | Slack #alerts + 메일: "[이상] 최근 5분 N건 중 M건(비율) · 모델 vX · 예: 블록 3개" |
| check_spike | 지금 champion 의 경보 비율 ≥ 15% 가 2주기 연속이면 rollback |
| rollback | ① rollback() → ② POST /reload → "[롤백] … champion v4 → v3" |

기준값은 `.env` 로 바꾼다 (ALERT_RATE, ALERT_MIN_ANOMALIES, ALERT_WINDOW_SEC, ALERT_GROUP_GAP_SEC, ALERT_REMIND_SEC,
ROLLBACK_RATE, ROLLBACK_CYCLES). 24시간 모드는 최근 50분 창 · 같은 장애 묶음 · 4시간마다 [이상 지속] 이다.
DEMO_MODE=1 이면 30초마다 돌고 재시도는 10초 뒤 1번이다.
"""
from __future__ import annotations

import pendulum

try:  # Airflow 3
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2
    from airflow.decorators import dag, task

from common import jobs
from common import settings as cfg
from common.notify import on_failure

S = cfg.S

DEFAULT_ARGS = {
    "owner": "③ 자동화",
    "retries": S.retries,
    "retry_delay": S.retry_delay,
    "retry_exponential_backoff": True,  # 30초 → 60초 → 120초
    "max_retry_delay": S.retry_max_delay,
    "execution_timeout": S.monitor_timeout,  # 멈춘 감시도 실패로 → 재시도 → [실패] 알림 (MONITOR_TIMEOUT_SEC)
    "on_failure_callback": on_failure,  # 재시도를 다 쓰고도 실패하면 한 번만 알림
}


@dag(
    dag_id="monitor_dag",
    schedule=S.schedule,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["③ 자동화", "monitor"],
    doc_md=__doc__,
)
def monitor_dag():
    @task
    def check_api_health() -> dict:
        return jobs.check_api_health()

    @task
    def aggregate(health: dict, data_interval_start=None, data_interval_end=None) -> dict:
        return jobs.aggregate(data_interval_start, data_interval_end, health.get("version"))

    @task.branch
    def decide_alert(summary: dict):
        return "send_alert" if jobs.decide_alert(summary) else None

    @task
    def send_alert(summary: dict) -> dict:
        return jobs.send_alert(summary)

    @task.branch
    def check_spike(summary: dict):
        return "rollback" if jobs.check_spike(summary) else None

    @task
    def rollback(summary: dict, run_id=None) -> dict:
        return jobs.rollback(summary, run=f"monitor_dag/{run_id}")

    summary = aggregate(check_api_health())
    decide_alert(summary) >> send_alert(summary)
    check_spike(summary) >> rollback(summary)


monitor_dag()
