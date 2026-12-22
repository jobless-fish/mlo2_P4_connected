"""
### drift_dag — 드리프트 검사 → 재학습 (③ 자동화 + ④ 드리프트, 기획서 5-5)

판정 로직은 ④ (monitoring.drift.run_drift), DAG 연결은 ③.

| 태스크 | 하는 일 |
|---|---|
| pick_batch | 검사할 배치. conf `{"batch": "2"}` 로 정하거나, 없으면 송신이 끝난 배치 중 아직 안 잰 것. 없으면 여기서 끝 |
| run_drift | ④ run_drift(batch, 파일) → 감지 여부, drift 표의 비율과 drift_items 의 항목별 결과(있으면)를 읽음 |
| decide | 감지되면 notify_drift, 아니면 끝 |
| notify_drift | Slack #alerts: "[드리프트] 배치 2 · 주요 항목 2/4 넘음 (쓰기 멈춤, 삭제 오류) → 재학습 시작" |
| trigger_train | train_dag 실행 (conf reason=drift, batch=검사한 배치 → ④ 가 그 배치까지 최근 3배치로 재학습 폴더를 만든다). train_dag 실행 ID 는 `drift__<이 실행 ID>` 라서 두 실행이 ID 로 이어진다 |

배치 → 파일 (④ monitoring/batches.py): 2 → data/batches/batch_02.csv.
"""
from __future__ import annotations

import pendulum

try:  # Airflow 3
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2
    from airflow.decorators import dag, task
try:  # Airflow 3
    from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
except ImportError:  # Airflow 2
    from airflow.operators.trigger_dagrun import TriggerDagRunOperator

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
    dag_id="drift_dag",
    schedule=S.drift_every,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"batch": "", "path": ""},
    tags=["③ 자동화", "④ 드리프트", "drift"],
    doc_md=__doc__,
)
def drift_dag():
    @task.short_circuit
    def pick_batch(dag_run=None):
        # params 대신 이 실행의 conf 를 읽는다 (화면의 Trigger 양식 값도 conf 로 들어온다)
        return jobs.pick_batch(getattr(dag_run, "conf", None) or {}) or False

    @task
    def run_drift(target: dict) -> dict:
        return jobs.run_drift(target)

    @task.branch
    def decide(result: dict):
        return "notify_drift" if result["detected"] else None

    @task
    def notify_drift(result: dict, run_id=None) -> dict:
        return jobs.notify_drift(result, tag=f"실행 drift_dag/{run_id}")

    trigger_train = TriggerDagRunOperator(
        task_id="trigger_train",
        trigger_dag_id="train_dag",
        conf={"reason": "drift", "batch": "{{ ti.xcom_pull(task_ids='run_drift')['batch'] }}", "drift_run": "{{ run_id }}"},
        trigger_run_id="drift__{{ run_id }}",   # 드리프트 감지 → 재학습 → API 확인을 실행 ID 하나로 잇는다
        wait_for_completion=False,
    )

    result = run_drift(pick_batch())
    decide(result) >> notify_drift(result) >> trigger_train


drift_dag()
