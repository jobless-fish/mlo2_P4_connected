"""
### export_dag — 운영 요약을 Cloudflare D1 에 올리기 (③ 자동화, 24시간 운영)

| 태스크 | 하는 일 |
|---|---|
| export_d1 | 최근 2시간 시간별 판정 요약 · 새 알림 · 새 드리프트 결과 · 지금 상태(champion·API·재생 칸)를 D1 에 덮어쓰거나 더함 |

`CF_ACCOUNT_ID`·`D1_DATABASE_ID`·`CF_API_TOKEN` 이 모두 있을 때만 일정이 생긴다 (기본 10분, `D1_EXPORT_EVERY_SEC`).
없으면 이 DAG 는 손으로만 돌릴 수 있고, 돌려도 "D1 설정 없음" 으로 건너뛴다.
D1 은 서버가 꺼져도 남는 바깥 사본이다. 판정 원본은 계속 ops.db 에 있다.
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
    "retry_exponential_backoff": True,
    "max_retry_delay": S.retry_max_delay,
    "execution_timeout": S.task_timeout,  # 멈춘 작업도 실패로 → 재시도 → [실패] 알림 (TASK_TIMEOUT_SEC)
    "on_failure_callback": on_failure,  # 재시도를 다 쓰고도 실패하면 한 번만 알림 (쿨다운 적용)
}


@dag(
    dag_id="export_dag",
    schedule=S.export_every,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["③ 자동화", "24h", "d1"],
    doc_md=__doc__,
)
def export_dag():
    @task
    def export_d1(data_interval_end=None) -> dict:
        return jobs.export_d1(data_interval_end)

    export_d1()


export_dag()
