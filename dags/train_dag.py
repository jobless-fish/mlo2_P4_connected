"""
### train_dag — 재학습 (③ 자동화, 기획서 5-4)

손으로 실행하거나(Trigger DAG) drift_dag 가 드리프트를 감지하면 실행한다.

| 태스크 | 하는 일 |
|---|---|
| train | ① training.train.run(model_type, until_day) → 새 버전 번호 (별칭 challenger). until_day = 학습에 넣을 마지막 일차 |
| gate | ① gate(새 버전) 결과로 promote 또는 reject 로 갈라진다 |
| promote → reload_api | champion 교체 후 POST /reload, "[승격] v3 → v4 champion · F1" (#pipeline) |
| reject | champion 유지, "[거부] v6 · 사유" (#pipeline) |

설정(conf): `{"model_type": "random_forest", "day": "5"}`
- model_type: logistic_regression 등 ① 이 받는 이름.
- day: train.csv 에 이어 붙일 마지막 일차 (16장 #16 누적 재학습). drift_dag 는 검사한 일차를 넘긴다.
  비었거나 "drift"(변형 배치)면 송신이 끝난 마지막 숫자 일차, 그런 일차가 없으면 train.csv 만.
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
    dag_id="train_dag",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"model_type": "random_forest", "reason": "manual", "day": ""},
    tags=["③ 자동화", "model"],
    doc_md=__doc__,
)
def train_dag():
    @task
    def train(dag_run=None) -> str:
        conf = getattr(dag_run, "conf", None) or {}
        return jobs.train(conf.get("model_type") or "random_forest", conf.get("day"))

    @task.branch
    def gate(ver: str) -> str:
        return jobs.gate(ver)  # "promote" | "reject" = 다음 태스크 이름

    @task
    def promote(ver: str) -> dict:
        return jobs.promote(ver)

    @task
    def reload_api(info: dict, run_id=None) -> dict:
        return jobs.reload_api(info, tag=f"실행 train_dag/{run_id}")

    @task
    def reject(ver: str, run_id=None) -> dict:
        return jobs.reject(ver, tag=f"실행 train_dag/{run_id}")

    ver = train()
    promoted = promote(ver)
    gate(ver) >> [promoted, reject(ver)]
    reload_api(promoted)


train_dag()
