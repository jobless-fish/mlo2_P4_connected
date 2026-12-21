"""모델 레지스트리 운영: 검증 게이트, 승격, 거부, 롤백, 시연용 나쁜 모델.

계약 (명세서 6-1 / 6-2) — ③ 자동화와 ② API·④ 드리프트가 부른다
    gate(version)          -> "promote" | "reject"   (별칭은 안 바꿈, 사유를 태그 gate_reason 에 기록)
    promote(version)       -> None                   (기존 champion → previous)
    reject(version)        -> None                   (사유 생략 시 gate 가 남긴 gate_reason 유지)
    rollback()             -> str  되돌린 champion 버전 (previous 없으면 RuntimeError)
    make_bad_model()       -> str  나쁜 버전 번호      (기존 champion → previous)
    load_champion()        -> (model, version: str, threshold: float)  (없으면 LookupError)
자세한 결과용: gate_detail(), evaluate_and_promote(), make_bad_model_detail(), status()

별칭: challenger(=Staging) / champion(=Production) / previous(롤백 대상)

실행 예 (저장소 루트):
    python -m training.registry status
    python -m training.registry gate 3            # 게이트 결과 확인 (승격 안 함)
    python -m training.registry promote-check 3   # 게이트 후 승격/거부
    python -m training.registry promote 3         # 게이트 없이 강제 승격
    python -m training.registry rollback
    python -m training.registry bad-model [--mode threshold]
"""
from __future__ import annotations

import argparse
import json
import logging

import mlflow
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from training import config as C
from training.dataset import load_retrain, load_training_data
from training.features import time_split, to_xy

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 조회
# ---------------------------------------------------------------------------
def get_client() -> MlflowClient:
    mlflow.set_tracking_uri(C.MLFLOW_TRACKING_URI)
    return MlflowClient()


def get_version_by_alias(alias: str):
    """별칭이 가리키는 ModelVersion. 없으면 None."""
    try:
        return get_client().get_model_version_by_alias(C.MODEL_NAME, alias)
    except MlflowException:
        return None


def _ver(mv) -> str | None:
    return None if mv is None else str(mv.version)


def status() -> dict:
    """{"champion": "2", "previous": None, "challenger": None}"""
    return {a: _ver(get_version_by_alias(a))
            for a in (C.ALIAS_CHAMPION, C.ALIAS_PREVIOUS, C.ALIAS_CHALLENGER)}


def load_version(version: str):
    """(모델, threshold). threshold 는 버전 태그에서 읽는다."""
    mv = get_client().get_model_version(C.MODEL_NAME, str(version))
    model = mlflow.sklearn.load_model(f"models:/{C.MODEL_NAME}/{mv.version}")
    return model, float(mv.tags.get(C.TAG_THRESHOLD, C.DEFAULT_THRESHOLD))


def load_champion():
    """[계약] (모델, 버전 str, threshold float). champion 이 없으면 LookupError."""
    mv = get_version_by_alias(C.ALIAS_CHAMPION)
    if mv is None:
        raise LookupError(f"{C.MODEL_NAME} 에 champion 별칭이 없습니다")
    model, threshold = load_version(str(mv.version))
    return model, str(mv.version), threshold


def score_version(version: str, X, y) -> dict:
    from training.train import evaluate
    model, threshold = load_version(version)
    return evaluate(y, model.predict_proba(X)[:, 1], threshold)


def _tag(client, version, **tags) -> None:
    for k, v in tags.items():
        client.set_model_version_tag(C.MODEL_NAME, str(version), k, str(v))


def _drop_alias_if(client, alias: str, version: str) -> None:
    if _ver(get_version_by_alias(alias)) == str(version):
        client.delete_registered_model_alias(C.MODEL_NAME, alias)


# ---------------------------------------------------------------------------
# 검증 게이트
# ---------------------------------------------------------------------------
def _valid_blocks(mv_tags: dict, train_path):
    """challenger 를 심사할 블록. 재학습 모델은 그 폴더의 val.csv, 아니면 학습 데이터의 시간순 뒤 20%.

    학습한 뒤 폴더가 다시 만들어졌으면 심사 블록이 학습에 섞였을 수 있어 ValueError 로 멈춘다.
    """
    folder = mv_tags.get(C.TAG_RETRAIN_DIR)
    if folder and folder != "none":
        data = load_retrain(folder)
        if data.data_version != mv_tags.get(C.TAG_DATA_VERSION):
            raise ValueError(f"재학습 데이터가 학습 뒤에 바뀌었습니다: {folder} "
                             f"(학습 때 {mv_tags.get(C.TAG_DATA_VERSION)}, 지금 {data.data_version}). 다시 학습하세요")
        return data.val
    _, va = time_split(load_training_data(mv_tags.get(C.TAG_TRAIN_UNTIL_DAY), train_path))
    return va


def gate_detail(version: str, train_path=C.TRAIN_FILE) -> dict:
    """같은 검증 구간에서 challenger 와 champion 을 다시 채점해 비교한다 (별칭은 안 바꿈).
    검증 구간 = challenger 학습 데이터(태그 train_until_day 범위)의 시간순 뒤 20%.
    드리프트 재학습 모델(태그 retrain_dir)은 그 폴더의 val.csv 로 비교한다 (_valid_blocks).

    태그 pipeline=stream 인 버전은 training.stream_train.gate_stream_detail 로 보낸다 (로그 단위 게이트).
    통과 조건 (둘 다): 1) F1 >= champion F1 - 허용오차 (champion 없으면 생략)
                       2) 정상 블록 1,000개당 오경보 <= GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL
                          (맞힌 경보는 세지 않는다. 이상이 많은 구간에서 정확한 모델이 떨어지지 않게)
    판정 근거는 버전 태그 gate_reason 에 기록한다.
    """
    version = str(version)
    mv_tags = get_client().get_model_version(C.MODEL_NAME, version).tags or {}
    if mv_tags.get(C.TAG_PIPELINE) == "stream":
        # 로그 단위 모델 (training.stream_train): 검증 24,000블록 로그 단위 재생으로 비교
        from training.stream_train import gate_stream_detail
        return gate_stream_detail(version)
    model_type = mv_tags.get(C.TAG_MODEL_TYPE)
    if model_type and model_type not in C.SERVING_MODEL_TYPES:
        # ② API·Airflow 이미지가 못 불러오는 모델 → 채점 없이 거부 (비교 실험 전용)
        reason = f"서빙 미지원 모델({model_type}): 비교 실험 전용, 승격 대상 아님"
        _tag(get_client(), version, **{C.TAG_GATE_REASON: reason})
        return {"version": version, "decision": C.GATE_REJECT, "passed": False, "reason": reason,
                "challenger": None, "champion": None, "champion_version": _ver(get_version_by_alias(C.ALIAS_CHAMPION))}
    # challenger 가 학습하지 않은 같은 블록에서 둘 다 채점한다
    X_va, y_va = to_xy(_valid_blocks(mv_tags, train_path))

    new = score_version(version, X_va, y_va)
    champ_mv = get_version_by_alias(C.ALIAS_CHAMPION)
    champ_ver = _ver(champ_mv)
    champ = score_version(champ_ver, X_va, y_va) if champ_mv and champ_ver != version else None

    reasons = []
    if champ and new["f1"] < champ["f1"] - C.GATE_F1_TOLERANCE:
        reasons.append(f"F1 {new['f1']:.4f} < champion v{champ_ver} {champ['f1']:.4f}")
    if not new["false_alerts_per_1k_normal"] <= C.GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL:   # NaN(정상 블록 없음)도 거부
        reasons.append(f"정상 1,000개당 오경보 {new['false_alerts_per_1k_normal']:.1f} > "
                       f"{C.GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL:.0f}")
    passed = not reasons
    if passed:
        reason = "첫 모델" if champ is None else f"F1 {new['f1']:.4f} >= champion v{champ_ver} {champ['f1']:.4f}"
    else:
        reason = "; ".join(reasons)

    _tag(get_client(), version, **{C.TAG_GATE_REASON: reason})
    return {"version": version, "decision": C.GATE_PROMOTE if passed else C.GATE_REJECT,
            "passed": passed, "reason": reason, "challenger": new,
            "champion": champ, "champion_version": champ_ver}


def gate(version: str) -> str:
    """[계약] "promote" 또는 "reject". 별칭은 바꾸지 않고 사유를 태그 gate_reason 에 남긴다."""
    return gate_detail(version)["decision"]


# ---------------------------------------------------------------------------
# 승격 · 거부 · 롤백
# ---------------------------------------------------------------------------
def promote(version: str, reason: str | None = None, gate_result: str = "passed") -> None:
    """[계약] version → champion. 기존 champion → previous, 기존 previous → archived."""
    client = get_client()
    version = str(version)
    model_type = client.get_model_version(C.MODEL_NAME, version).tags.get(C.TAG_MODEL_TYPE)
    if model_type and model_type not in C.SERVING_MODEL_TYPES:
        raise ValueError(f"v{version}({model_type}) 은 ② API 가 불러올 수 없어 champion 이 될 수 없습니다")
    cur = get_version_by_alias(C.ALIAS_CHAMPION)
    cur_ver = _ver(cur)
    if cur and cur_ver != version:
        old_prev = _ver(get_version_by_alias(C.ALIAS_PREVIOUS))
        if old_prev and old_prev not in (cur_ver, version):
            _tag(client, old_prev, **{C.TAG_STATUS: "archived"})
        client.set_registered_model_alias(C.MODEL_NAME, C.ALIAS_PREVIOUS, cur_ver)
        _tag(client, cur_ver, **{C.TAG_STATUS: "previous"})
    client.set_registered_model_alias(C.MODEL_NAME, C.ALIAS_CHAMPION, version)
    _drop_alias_if(client, C.ALIAS_CHALLENGER, version)
    tags = {C.TAG_STATUS: "champion", C.TAG_GATE_RESULT: gate_result}
    if reason:
        tags[C.TAG_GATE_REASON] = reason
    _tag(client, version, **tags)
    log.info("승격: v%s → champion (이전 champion: %s)", version, cur_ver or "없음")


def reject(version: str, reason: str | None = None) -> None:
    """[계약] 게이트 탈락. champion 은 그대로. reason 생략 시 gate() 가 남긴 gate_reason 유지."""
    client = get_client()
    version = str(version)
    _drop_alias_if(client, C.ALIAS_CHALLENGER, version)
    tags = {C.TAG_STATUS: "rejected", C.TAG_GATE_RESULT: "rejected"}
    if reason:
        tags[C.TAG_GATE_REASON] = reason
    _tag(client, version, **tags)
    log.info("거부: v%s", version)


def evaluate_and_promote(version: str) -> dict:
    """게이트 → 통과면 promote, 아니면 reject. 자세한 결과(dict)를 돌려준다 (CLI·데모용)."""
    g = gate_detail(version)
    if g["passed"]:
        promote(version, reason=g["reason"])
    else:
        reject(version)
    return {**g, "action": g["decision"]}


def rollback() -> str:
    """[계약] champion 을 previous 로 되돌리고 그 버전(str)을 돌려준다. previous 가 없으면 RuntimeError."""
    client = get_client()
    prev = _ver(get_version_by_alias(C.ALIAS_PREVIOUS))
    cur = _ver(get_version_by_alias(C.ALIAS_CHAMPION))
    if prev is None:
        raise RuntimeError("롤백할 previous 버전이 없습니다")
    client.set_registered_model_alias(C.MODEL_NAME, C.ALIAS_CHAMPION, prev)
    client.delete_registered_model_alias(C.MODEL_NAME, C.ALIAS_PREVIOUS)   # 왕복 롤백 방지
    _tag(client, prev, **{C.TAG_STATUS: "champion"})
    if cur:
        _tag(client, cur, **{C.TAG_STATUS: "rolled_back"})
    log.info("롤백: v%s → v%s", cur, prev)
    return prev


# ---------------------------------------------------------------------------
# 시연용 나쁜 모델
# ---------------------------------------------------------------------------
def make_bad_model_detail(mode: str = C.BAD_MODEL_MODE, threshold: float = C.BAD_MODEL_THRESHOLD) -> dict:
    """시연용 나쁜 모델을 게이트 없이 강제로 champion 에 올린다 (gate_result=forced).

    mode="threshold" (기본) champion 과 같은 모델을 복사하고 threshold 만 0.0 으로 → 모든 블록 경보(100%)
                     ※ 0.02 처럼 0 보다 크면 RF 는 확률이 대부분 0 이라 경보가 거의 늘지 않음
    mode="shuffled"  정답을 섞어 학습한 로지스틱 회귀. 확률이 0.5 근처라 일차별 경보율 1~99% 로 들쭉날쭉
    승격 전에 게이트를 돌려 "게이트였다면 막혔을지" 를 함께 돌려준다.
    """
    client = get_client()
    champ = get_version_by_alias(C.ALIAS_CHAMPION)
    if champ is None:
        raise LookupError("champion 이 있어야 나쁜 모델을 만들 수 있습니다")
    champ_ver = str(champ.version)

    if mode == "shuffled":
        from training.train import train_and_register
        version = train_and_register("logreg", shuffle_labels=True, run_name="bad-model-demo")["version"]
        reason = "시연용: 정답을 섞어 학습한 모델"
    elif mode == "threshold":
        # MLflow 3 은 source 가 models:/m-... 형식이라 create_model_version 으로는 HTTP 서버에서 복사가 막힌다
        mv = client.copy_model_version(f"models:/{C.MODEL_NAME}/{champ_ver}", C.MODEL_NAME)
        version = str(mv.version)
        _tag(client, version, **{C.TAG_THRESHOLD: threshold,
                                 C.TAG_MODEL_TYPE: champ.tags.get(C.TAG_MODEL_TYPE, "unknown")})
        reason = f"시연용: threshold={threshold}"
    else:
        raise ValueError("mode 는 shuffled 또는 threshold")

    why = f"시연용 나쁜 모델 ({reason.removeprefix('시연용: ')}, champion v{champ_ver} 기반)"
    _tag(client, version, **{C.TAG_BAD_MODEL: "true", C.TAG_COPIED_FROM: champ_ver,
                             C.TAG_VERSION_REASON: why, C.TAG_TRIGGER: "demo",
                             C.TAG_BASE_CHAMPION: champ_ver,
                             C.TAG_RETRAIN_DIR: "none"})   # 복사된 재학습 태그를 지워, 폴더가 바뀌어도 시연이 멈추지 않게
    if mode == "threshold":   # 복사본이라 설명이 비어 있음
        client.update_model_version(C.MODEL_NAME, version, description=f"왜 만들었나: {why}")
    would = gate_detail(version)
    promote(version, reason=reason, gate_result="forced")
    return {"bad_version": version, "mode": mode, "previous": champ_ver,
            "gate_would_pass": would["passed"], "gate_would_reason": would["reason"],
            "bad_metrics": would["challenger"]}


def make_bad_model() -> str:
    """[계약] 나쁜 버전을 강제로 champion 에 올리고 그 버전 번호(str)를 돌려준다."""
    return make_bad_model_detail()["bad_version"]


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status")
    for name in ("gate", "promote-check", "promote"):
        sub.add_parser(name).add_argument("version")
    sub.add_parser("rollback")
    bad = sub.add_parser("bad-model")
    bad.add_argument("--mode", choices=("shuffled", "threshold"), default=C.BAD_MODEL_MODE)
    bad.add_argument("--threshold", type=float, default=C.BAD_MODEL_THRESHOLD)
    a = p.parse_args(argv)

    out = {
        "status": lambda: status(),
        "gate": lambda: gate_detail(a.version),
        "promote-check": lambda: evaluate_and_promote(a.version),
        "promote": lambda: (promote(a.version, reason="수동 승격", gate_result="forced"), status())[1],
        "rollback": lambda: {"champion": rollback(), **status()},
        "bad-model": lambda: make_bad_model_detail(a.mode, a.threshold),
    }[a.cmd]()
    print(json.dumps(out, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
