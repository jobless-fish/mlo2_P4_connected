"""① 전체 시나리오를 한 번에 확인한다 (저장소 루트에서).

    python -m training.demo            # 기존 레지스트리에 이어서
    python -m training.demo --reset    # 로컬 SQLite 레지스트리의 hdfs-anomaly 를 지우고 처음부터

시나리오 (③ train_dag 와 같은 계약 함수만 사용)
  1) 첫 모델(logreg)             run → gate=promote → promote
  2) 더 좋은 모델(random_forest) run → gate=promote → promote (기존은 previous)
  3) 정답 섞은 모델               → gate=reject → reject (사유 태그 유지)
  4) 시연용 나쁜 모델             make_bad_model() → 강제 champion
  5) 롤백                         rollback() → 2)의 버전으로 복귀
  6) 마무리 승격                  logreg 재학습·승격 → previous 를 다시 채워 둠 (시연 대비)
"""
from __future__ import annotations

import argparse
import logging

from mlflow.exceptions import MlflowException

from training import config as C
from training import registry
from training.train import run, train_and_register


def show(step: str, extra: str = "") -> None:
    s = registry.status()
    print(f"[{step}] champion=v{s['champion']}  previous=v{s['previous']}  "
          f"challenger=v{s['challenger']}  {extra}")


def flow(version: str) -> str:
    """③ train_dag 와 같은 순서."""
    decision = registry.gate(version)
    if decision == C.GATE_PROMOTE:
        registry.promote(version)
    else:
        registry.reject(version)
    return decision


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--reset", action="store_true")
    a = p.parse_args(argv)

    if a.reset:
        if not C.MLFLOW_TRACKING_URI.startswith("sqlite:"):
            raise SystemExit("--reset 은 로컬 SQLite 저장소에서만 쓸 수 있습니다")
        try:
            registry.get_client().delete_registered_model(C.MODEL_NAME)
            print(f"로컬 레지스트리에서 {C.MODEL_NAME} 삭제")
        except MlflowException:
            pass

    v1 = run("logreg")
    assert isinstance(v1, str)
    show("1 첫 모델", f"v{v1} logreg → {flow(v1)}")

    v2 = run("random_forest")
    d2 = flow(v2)
    show("2 더 좋은 모델", f"v{v2} RF → {d2}")

    r3 = train_and_register("logreg", shuffle_labels=True)
    d3 = flow(r3["version"])
    reason3 = registry.get_client().get_model_version(C.MODEL_NAME, r3["version"]).tags.get(C.TAG_GATE_REASON)
    show("3 나쁜 학습", f"v{r3['version']} → {d3} ({reason3})")

    bad = registry.make_bad_model_detail()
    show("4 시연용 나쁜 모델", f"v{bad['bad_version']} 강제 champion, 이상 판정 "
         f"{bad['bad_metrics']['alerts_per_1k']:.0f}/1k, 게이트였다면 "
         f"{'통과' if bad['gate_would_pass'] else '탈락'} ({bad['gate_would_reason']})")

    back = registry.rollback()
    show("5 롤백", f"v{bad['bad_version']} → v{back}")

    # 롤백 뒤에는 previous 가 비므로, 시연에서 다시 롤백할 수 있게 logreg → RF 순으로 올려 둔다
    v6 = run("logreg")
    registry.promote(v6, reason="시연 대비: previous 채우기", gate_result="forced")
    registry.promote(v2, reason="시연 대비: RF 복귀", gate_result="forced")
    s = registry.status()
    show("6 시연 대비", f"RF v{v2} champion, logreg v{v6} previous")

    assert d2 == C.GATE_PROMOTE and d3 == C.GATE_REJECT and not bad["gate_would_pass"]
    assert back == v2 and s["champion"] == v2 and s["previous"] == v6
    print("\n모든 시나리오 통과")


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    main()
