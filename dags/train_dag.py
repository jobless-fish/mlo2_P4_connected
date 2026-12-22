"""
### train_dag — 재학습 (③ 자동화, 기획서 5-4 · 블록 단위 운영)

손으로 실행하거나(Trigger DAG) drift_dag 가 드리프트를 감지하면 실행한다. 순서는 monitoring/README.md "train_dag 에서 부르는 순서".

| 태스크 | 하는 일 |
|---|---|
| wait_review | ④ retrain_data.build → save 로 재학습 폴더(data/retrain/batch_NN). 검수 정답이 덜 왔으면(ReviewNotReady) 실패가 아니라 REVIEW_WAIT_SEC 마다 다시 확인 (센서, 기다리는 동안 작업 칸을 잡지 않음). REVIEW_TIMEOUT_SEC 넘으면 이번 재학습은 건너뜀 |
| train | ① training.train.run(model_type, retrain_dir=폴더) → 새 버전 번호 (별칭 challenger). 재학습할 배치가 없으면 run(model_type) |
| record | ④ record.log_retrain_data(버전, 폴더) · baseline.save_to_mlflow(baseline.build_retrain(버전, 폴더)) — 새 버전의 드리프트 기준 |
| gate | ① gate(새 버전) 결과로 promote 또는 reject 로 갈라진다 (폴더의 val.csv 로 champion 과 비교) |
| promote → reload_api | champion 교체 후 POST /reload, "[승격] v3 → v4 champion · F1" (#pipeline) |
| reject | champion 유지, "[거부] v6 · 사유" (#pipeline) |
| check_api | 승격·거부 어느 쪽이든 마지막에 ① champion 과 ② API 버전이 같은지 확인 → 운영 DB retrain_runs 에 이 실행 ID 로 한 줄 |

drift_dag 가 부르면 실행 ID 가 `drift__<drift_dag 실행 ID>` 이고 conf drift_run 에 drift_dag 실행 ID 가 들어 있다.
드리프트 감지 → 정답 대기 → 후보 평가 → 승격/거부 → API 확인이 이 실행 ID 하나로 이어진다 (알림 꼬리표 "실행 train_dag/<ID>").

설정(conf): `{"model_type": "auto", "day": "1"}`
- model_type: 기본 auto (① 이 Logistic Regression 과 Random Forest 를 비교해 더 좋은 쪽). 하나로 정하려면 ① 이름 그대로 logreg 또는 random_forest.
- day: 재학습할 배치 번호 (일차 = ④ 배치). drift_dag 는 검사한 배치를 넘긴다.
  비었거나 "drift"(변형 배치)면 송신이 끝난 마지막 숫자 배치, 그런 배치가 없으면 재학습 폴더 없이 run(model_type).
"""
from __future__ import annotations

import pendulum

try:  # Airflow 3
    from airflow.sdk import PokeReturnValue, dag, task
except ImportError:  # Airflow 2
    from airflow.decorators import dag, task
    from airflow.sensors.base import PokeReturnValue
from airflow.exceptions import AirflowTaskTimeout

from common import jobs
from common import settings as cfg
from common.notify import on_failure

S = cfg.S


def review_skipped(context) -> None:
    """wait_review 가 REVIEW_TIMEOUT_SEC 를 넘겨 건너뛰면 "[재학습 건너뜀]" (#pipeline). 뒤 태스크도 모두 건너뛴다."""
    conf = getattr(context.get("dag_run"), "conf", None) or {}
    jobs.review_skipped(conf.get("day"), tag=f"정답 대기 끝 train_dag/{context.get('run_id')}")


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
    params={"model_type": "auto", "reason": "manual", "day": ""},
    tags=["③ 자동화", "model"],
    doc_md=__doc__,
)
def train_dag():
    # soft_fail: 정답을 끝내 못 받으면 실패가 아니라 건너뜀. 그 밖의 오류는 그대로 실패 → 재시도 → [실패] 알림.
    @task.sensor(poke_interval=S.review_wait.total_seconds(), timeout=S.review_timeout.total_seconds(),
                 mode="reschedule", soft_fail=True, on_skipped_callback=review_skipped)
    def wait_review(dag_run=None, run_id=None) -> PokeReturnValue:
        conf = getattr(dag_run, "conf", None) or {}
        try:
            plan = jobs.wait_review(conf.get("day"), tag=f"정답 대기 train_dag/{run_id}")
        except AirflowTaskTimeout as stuck:
            # soft_fail 은 작업 시간 제한(TASK_TIMEOUT_SEC)도 '건너뜀'으로 바꿔 조용히 묻힌다 → 보통 실패로 돌린다
            raise RuntimeError(f"재학습 데이터 준비가 작업 시간 제한을 넘었습니다: {stuck}") from stuck
        return PokeReturnValue(is_done=plan is not None, xcom_value=plan)

    @task
    def train(plan: dict, dag_run=None) -> str:
        conf = getattr(dag_run, "conf", None) or {}
        return jobs.train(conf.get("model_type") or "auto", plan)

    @task
    def record(ver: str, plan: dict) -> str:
        return jobs.record(ver, plan)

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

    @task(trigger_rule="none_failed_min_one_success")
    def check_api(ver: str, plan: dict, dag_run=None, run_id=None) -> dict:
        conf = getattr(dag_run, "conf", None) or {}
        started = getattr(dag_run, "start_date", None)
        return jobs.check_api(f"train_dag/{run_id}", ver, plan, conf, started and started.isoformat(timespec="seconds"))

    plan = wait_review()
    ver = record(train(plan), plan)
    promoted = promote(ver)
    rejected = reject(ver)
    gate(ver) >> [promoted, rejected]
    [reload_api(promoted), rejected] >> check_api(ver, plan)


train_dag()
