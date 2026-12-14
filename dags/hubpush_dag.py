"""
### hubpush_dag — 운영 기록을 뷰엉이 허브로 보내기 (③ 자동화, PC 가 꺼져도 허브에서 ⑤ 대시보드가 보이게)

| 태스크 | 하는 일 |
|---|---|
| push_hub | 운영 DB(표가 바뀌었을 때만, 쓰는 중이어도 일관된 사본) · 재생 상태 · 바뀐 드리프트 리포트를 허브로 보냄 |

`HUB_URL`·`HUB_DASH_KEY` 가 모두 있을 때만 일정이 생긴다 (기본 10분, `HUB_PUSH_EVERY_SEC`).
없으면 이 DAG 는 손으로만 돌릴 수 있고, 돌려도 "허브 설정 없음" 으로 건너뛴다.
전송 열쇠는 허브 [운영 대시보드] 관리 카드에서 관리자·리더가 만든다 (사본 보내기만 되는 열쇠, `.env` 에만).
허브는 받은 DB 에서 ⑤ 가 읽는 표 4개의 알려진 열만 다시 담아, PC 가 꺼졌을 때 같은 대시보드 주소에서 보여 준다.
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
    dag_id="hubpush_dag",
    schedule=S.hub_schedule,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["③ 자동화", "hub"],
    doc_md=__doc__,
)
def hubpush_dag():
    @task
    def push_hub() -> dict:
        return jobs.push_hub()

    push_hub()


hubpush_dag()
