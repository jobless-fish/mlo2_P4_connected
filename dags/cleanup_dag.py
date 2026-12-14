"""
### cleanup_dag — 하루 한 번 정리 (③ 자동화, 24시간 운영)

| 태스크 | 하는 일 |
|---|---|
| prune_ops_db | ops.db 의 predictions·labels 중 `KEEP_DAYS`(기본 7)일보다 오래된 줄을 앞에서부터 조금씩 지움. alerts·drift 는 작아서 그대로 |
| prune_airflow_logs | Airflow 작업 로그 파일 중 `AIRFLOW_LOG_KEEP_DAYS`(기본 3)일보다 오래된 것과 빈 폴더 |
| airflow_db_clean | `airflow db clean` 으로 메타DB 의 같은 기간 이전 실행 기록 (`AIRFLOW_DB_CLEAN=0` 이면 건너뜀) |

`ALWAYS_ON=1` 일 때만 매일 18:30 UTC (한국 03:30) 에 돈다. 시연·평소에는 손으로만.
1분마다 도는 감시가 하루 1,440번 실행 기록을 남기므로, 이것 없이 며칠 두면 디스크와 Airflow 화면이 무거워진다.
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
    "on_failure_callback": on_failure,
}


@dag(
    dag_id="cleanup_dag",
    schedule=S.cleanup_schedule,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["③ 자동화", "24h", "cleanup"],
    doc_md=__doc__,
)
def cleanup_dag():
    @task
    def prune_ops_db(data_interval_end=None) -> dict:
        return jobs.prune_ops_db(data_interval_end)

    @task
    def prune_airflow_logs(data_interval_end=None) -> dict:
        return jobs.prune_airflow_logs(data_interval_end)

    @task
    def airflow_db_clean(data_interval_end=None) -> dict:
        return jobs.airflow_db_clean(data_interval_end)

    prune_ops_db() >> prune_airflow_logs() >> airflow_db_clean()


cleanup_dag()
