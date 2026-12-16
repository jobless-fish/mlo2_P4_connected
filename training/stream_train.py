"""로그 단위(중간 시점) 모델 학습 → 로그 단위 평가 → MLflow 기록 → 등록(challenger), 그리고 로그 단위 게이트.
① 작업 7번 (기획안 「학습·재학습 흐름」, 「MLflow 에 남기는 것」, 「게이트 기준」).

기존 완성 블록 학습(training.train.run)·게이트(registry.gate_detail)는 그대로 둔다. ②③ 가 지금 그 계약으로 돈다.
여기서 등록한 버전에는 태그 pipeline=stream 이 붙고, registry.gate(version) 이 이 태그를 보고 gate_stream_detail 로 보낸다.

주의: stream 모델 입력은 STREAM_FEATURES(E1~E29 + n_events + elapsed_sec, 31열)다. ② 의 /predict 는 E1~E29(29열)만
보내므로, ② /ingest 가 준비되기 전에 stream 모델이 champion 이 되면 API 예측이 깨진다.
그래서 환경 변수 STREAM_SERVING_READY=1 이 아니면 게이트가 지표를 다 계산한 뒤에도 reject 한다 (사유에 적음).

    python -m training.stream_train --model random_forest              # 임계값 자동 선택 (예산 안 비용 최소)
    python -m training.stream_train --model logreg --threshold 0.5
    python -m training.stream_train --model random_forest --promote    # 등록 후 게이트 → 승격/거부
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import mlflow
import numpy as np
import sklearn
from mlflow.exceptions import MlflowException
from mlflow.models import infer_signature
from mlflow.tracking import MlflowClient

from training import config as C
from training.dataset import data_version
from training.error_cases import build_error_cases, learn_normal_combo_set
from training.features import load_split
from training.log_parser import LogParser
from training.rules import RuleSet
from training.snapshot import latest_snapshot, snapshot_summary
from training.stream_compare import common_params, fit_candidate
from training.stream_eval import StreamReplay, build_replay, choose_threshold, evaluate_stream, type_table
from training.train import SKOPS_TRUSTED_TYPES, _tag_new_version, _trigger, evaluate

log = logging.getLogger(__name__)

PIPELINE_STREAM = "stream"
FEATURES_TAG = "features"            # 버전 태그: "stream"(STREAM_FEATURES) / 없으면 FEATURES


def serving_ready() -> bool:
    return os.getenv("STREAM_SERVING_READY", "").strip().lower() in ("1", "true", "yes")


def _git_commit() -> str:
    try:
        return subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=C.PROJECT_DIR, capture_output=True,
                              text=True, timeout=10).stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def _block_level_metrics(replay: StreamReplay, proba: np.ndarray, threshold: float) -> dict:
    """기존 지표 6종: 블록이 닫힐 때의 마지막 시점 확률로 블록 하나 = 한 건 (참고용)."""
    last_idx = replay.rows.groupby(C.ID_COLUMN, sort=False).tail(1).index
    y = replay.rows.loc[last_idx, C.LABEL_COLUMN].to_numpy()
    return evaluate(y, proba[last_idx], threshold)


def train_stream_and_register(model_type: str = C.DEFAULT_MODEL_TYPE, *, snapshot_path=None,
                              threshold: float | None = None, params: dict | None = None,
                              rules_path=None, events_path=None, train_path=None,
                              reason: str | None = None, run_name: str | None = None) -> dict:
    """반환: {"run_id", "version", "model_type", "threshold", "threshold_choice", "metrics"}. 경로 생략 시 config 값."""
    rules_path, events_path = rules_path or C.RULES_FILE, events_path or C.TRAIN_EVENTS_FILE
    train_path = train_path or C.TRAIN_FILE
    if model_type not in C.SERVING_MODEL_TYPES:
        raise ValueError(f"로그 단위 모델은 {C.SERVING_MODEL_TYPES} 만: {model_type}")
    snapshot_path = Path(snapshot_path) if snapshot_path else latest_snapshot(C.SNAPSHOT_DIR)
    mlflow.set_tracking_uri(C.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(C.EXPERIMENT_NAME)
    client = MlflowClient()
    try:
        base_mv = client.get_model_version_by_alias(C.MODEL_NAME, C.ALIAS_CHAMPION)
        base = str(base_mv.version)
    except MlflowException:
        base = None

    model, used = fit_candidate(model_type, snapshot_path, params)
    replay = build_replay(events_path, train_path, rules_path)
    table, proba = evaluate_stream(replay, model, C.STREAM_FEATURES)
    if threshold is None:
        pick = choose_threshold(table)
        threshold = pick["threshold"] if pick["threshold"] is not None else C.DEFAULT_THRESHOLD
        choice = pick["reason"] if pick["threshold"] is not None else f"{pick['reason']} → 기본값 {threshold}"
    else:
        choice = "직접 지정"
    b = replay.block_results(proba, threshold)
    stream = replay.metrics(b)
    old = _block_level_metrics(replay, proba, threshold)
    data_ver = data_version(snapshot_path)
    summary = snapshot_summary(snapshot_path)
    rules = RuleSet.load(rules_path)
    parser = LogParser.load()
    auto = "로그 단위 첫 학습" if base is None else f"로그 단위 학습 (champion v{base} 와 로그 단위 재생으로 비교)"
    why = f"{reason} — {auto}" if reason else auto

    with mlflow.start_run(run_name=run_name or f"stream-{model_type}", description=why) as r:
        mlflow.log_params({
            "model_type": model_type, **{f"clf__{k}": v for k, v in used.items()}, "threshold": threshold,
            "threshold_choice": choice, "features": "STREAM_FEATURES", "n_features": len(C.STREAM_FEATURES),
            **{k: v for k, v in common_params(snapshot_path, rules_path).items() if v is not None},
            "code_commit": _git_commit(), "sklearn_version": sklearn.__version__,
            "python_version": platform.python_version(),
        })
        mlflow.log_metrics({k: float(stream[k]) for k in C.STREAM_METRICS if stream[k] == stream[k]})
        mlflow.log_metrics(old)
        mlflow.set_tags({"model_type": model_type, "purpose": "train", C.TAG_PIPELINE: PIPELINE_STREAM,
                         C.TAG_VERSION_REASON: why, C.TAG_TRIGGER: _trigger(), C.TAG_DATA_VERSION: data_ver,
                         C.TAG_BASE_CHAMPION: base or "none", "role": "candidate"})
        mlflow.log_dict({"features": C.STREAM_FEATURES}, "features.json")
        mlflow.log_artifact(str(rules_path))                                  # rules.json
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            td = tmp / C.ARTIFACT_TEMPLATE_DIR
            td.mkdir()
            shutil.copy(C.TEMPLATE_FILE, td / C.TEMPLATE_FILE.name)
            (td / C.ARTIFACT_REGEX).write_text(parser.regex_json(), encoding="utf-8")
            mlflow.log_artifacts(str(td), artifact_path=C.ARTIFACT_TEMPLATE_DIR)
            ev = tmp / "evaluation"
            ev.mkdir()
            table.to_csv(ev / "thresholds.csv", index=False)
            type_table(b).to_csv(ev / "types.csv")
            build_error_cases(replay, b, proba, threshold, learn_normal_combo_set(load_split(train_path))) \
                .to_csv(ev / "error_cases.csv", index=False, encoding="utf-8-sig")
            (ev / "snapshot_summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2),
                                                     encoding="utf-8")
            split_summary = Path(train_path).with_name(C.SPLIT_SUMMARY_NAME)
            if split_summary.exists():
                shutil.copy(split_summary, ev / C.SPLIT_SUMMARY_NAME)
            mlflow.log_artifacts(str(ev), artifact_path="evaluation")

        sample = replay.rows[C.STREAM_FEATURES].astype("int64").head(200)
        signature = infer_signature(sample, model.predict_proba(sample)[:, 1])
        trusted = SKOPS_TRUSTED_TYPES.get(model_type)
        info = mlflow.sklearn.log_model(model, name="model", signature=signature, registered_model_name=C.MODEL_NAME,
                                        **({"skops_trusted_types": trusted} if trusted else {}))
        version = str(info.registered_model_version)

    _tag_new_version(client, version, why, threshold=threshold, model_type=model_type, data_ver=data_ver, base=base,
                     metrics=old, data_desc=f"snapshot {summary.get('date')}")
    for k, v in {C.TAG_PIPELINE: PIPELINE_STREAM, FEATURES_TAG: PIPELINE_STREAM,
                 C.TAG_TEMPLATE_DICT_VERSION: parser.version, "rules_hash": rules.rules_hash,
                 C.TAG_TRAIN_RANGE: summary.get("train_range")}.items():
        client.set_model_version_tag(C.MODEL_NAME, version, k, str(v))
    client.set_registered_model_alias(C.MODEL_NAME, C.ALIAS_CHALLENGER, version)
    log.info("등록 완료: v%s (stream, threshold %s) %s", version, threshold,
             json.dumps({k: stream[k] for k in C.STREAM_METRICS}, default=str))
    return {"run_id": r.info.run_id, "version": version, "model_type": model_type, "threshold": threshold,
            "threshold_choice": choice, "metrics": {k: stream[k] for k in C.STREAM_METRICS}}


# ---------------------------------------------------------------------------
# 로그 단위 게이트
# ---------------------------------------------------------------------------
def _version_features(tags: dict) -> list[str]:
    return C.STREAM_FEATURES if tags.get(FEATURES_TAG) == PIPELINE_STREAM else C.FEATURES


def _version_rule_events(client, mv) -> frozenset:
    """버전 run 의 rules.json. 없으면(기존 완성 블록 모델) 지금 로컬 rules.json 을 쓴다."""
    try:
        with tempfile.TemporaryDirectory() as tmp:
            p = mlflow.artifacts.download_artifacts(run_id=mv.run_id, artifact_path=C.ARTIFACT_RULES, dst_path=tmp)
            return RuleSet.load(p).events
    except Exception:   # noqa: BLE001 - 아티팩트가 없으면 로컬 규칙
        return RuleSet.load(C.RULES_FILE).events


def score_stream_version(version: str, replay: StreamReplay) -> dict:
    """버전 하나를 같은 검증 재생으로 채점 (그 버전의 임계값·입력 열·규칙)."""
    from training.registry import get_client, load_version
    client = get_client()
    mv = client.get_model_version(C.MODEL_NAME, str(version))
    model, threshold = load_version(str(version))
    rp = replay.with_rules(_version_rule_events(client, mv))
    proba = rp.proba(model, _version_features(mv.tags or {}))
    m = rp.metrics(rp.block_results(proba, threshold))
    return {**m, "threshold": threshold, "features": "stream" if (mv.tags or {}).get(FEATURES_TAG) == "stream"
            else "block"}


def gate_stream_detail(version: str, replay: StreamReplay | None = None) -> dict:
    """로그 단위 게이트 (초안, 결정 #7). 별칭은 안 바꾸고 사유를 태그 gate_reason 에 남긴다.
    1) 정상 1,000개당 오경보 <= GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL
    2) champion 이 있으면 block_f1 >= champion - 허용오차, 탐지 지연 중앙값(로그 수) <= champion + 허용오차
       없으면 block_f1 >= GATE_MIN_BLOCK_F1_FIRST
    3) STREAM_SERVING_READY 가 아니면 reject (② /ingest 준비 전 보호)
    """
    from training.registry import _tag, _ver, get_client, get_version_by_alias
    version = str(version)
    replay = replay or build_replay()
    new = score_stream_version(version, replay)
    champ_mv = get_version_by_alias(C.ALIAS_CHAMPION)
    champ_ver = _ver(champ_mv)
    champ = score_stream_version(champ_ver, replay) if champ_mv and champ_ver != version else None

    reasons = []
    if new["false_alerts_per_1k_normal"] > C.GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL:
        reasons.append(f"정상 1,000개당 오경보 {new['false_alerts_per_1k_normal']:.1f} > "
                       f"{C.GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL:.0f}")
    if champ:
        if new["block_f1"] < champ["block_f1"] - C.GATE_STREAM_F1_TOLERANCE:
            reasons.append(f"block_f1 {new['block_f1']:.4f} < champion v{champ_ver} {champ['block_f1']:.4f}")
        nd, cd = new["detect_delay_logs_p50"], champ["detect_delay_logs_p50"]
        if nd == nd and cd == cd and nd > cd + C.GATE_DELAY_TOLERANCE_LOGS:
            reasons.append(f"탐지 지연 {nd:g}로그 > champion v{champ_ver} {cd:g}로그")
    elif new["block_f1"] < C.GATE_MIN_BLOCK_F1_FIRST:
        reasons.append(f"첫 학습 block_f1 {new['block_f1']:.4f} < 최소 {C.GATE_MIN_BLOCK_F1_FIRST}")
    if not serving_ready():
        reasons.append("STREAM_SERVING_READY 아님: ② /ingest 가 STREAM_FEATURES 를 받기 전에는 승격하지 않음")
    passed = not reasons
    if passed:
        reason = ("첫 로그 단위 모델" if champ is None else
                  f"block_f1 {new['block_f1']:.4f} >= champion v{champ_ver} {champ['block_f1']:.4f}")
    else:
        reason = "; ".join(reasons)
    _tag(get_client(), version, **{C.TAG_GATE_REASON: reason})
    return {"version": version, "decision": C.GATE_PROMOTE if passed else C.GATE_REJECT, "passed": passed,
            "reason": reason, "challenger": new, "champion": champ, "champion_version": champ_ver,
            "pipeline": PIPELINE_STREAM}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--model", choices=C.SERVING_MODEL_TYPES, default=C.DEFAULT_MODEL_TYPE)
    p.add_argument("--threshold", type=float, default=None, help="생략하면 검증 재생으로 자동 선택")
    p.add_argument("--snapshot", default=None)
    p.add_argument("--reason")
    p.add_argument("--promote", action="store_true", help="등록 후 게이트 → 승격/거부")
    a = p.parse_args(argv)
    res = train_stream_and_register(a.model, snapshot_path=a.snapshot, threshold=a.threshold, reason=a.reason)
    if a.promote:
        from training.registry import evaluate_and_promote
        res["gate"] = evaluate_and_promote(res["version"])
    print(json.dumps(res, indent=2, ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.exit(main())
