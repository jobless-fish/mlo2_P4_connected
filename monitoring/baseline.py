"""비교 기준: champion 이 학습한 블록의 값 표와 항목별 임계값. 모델 버전마다 하나씩 만들어 함께 보관한다.

만들기(build)
- 학습 파일(Event_traces 형태, 시간순)의 앞부분이 기준, 나머지가 val 이다 (기본 96,000 + 24,000)
- 임계값은 지금 모든 항목에 같은 임시값(settings.FIXED_THRESHOLD)을 쓴다. 이 값을 None 으로 두면
  항목마다 기준과 val 의 거리를 임계값으로 쓴다. 정하는 방법은 propose_thresholds 한곳에 있다

저장하는 것 (폴더 하나에 파일 두 개)
  blocks.csv.gz   기준 블록별 값 표. Evidently 가 거리를 잴 때 기준 데이터가 필요해서 표 전체를 둔다
  baseline.json   모델 버전, 기준·val 블록 수, 기준에 있던 이벤트 조합, 항목별 임계값과 구한 방법

불러오기(load_current)
- DRIFT_BASELINE_DIR 이 있으면 그 폴더, 없으면 MLflow 의 champion 버전에 딸린 기준을 쓴다
- 찾지 못하면 오류를 낸다. 다른 기준으로 바꿔 검사하지 않는다

명령줄:
    python -m monitoring.baseline --model-version 3 --out 폴더             # 로컬 폴더에 저장
    python -m monitoring.baseline --model-version 3 --out 폴더 --mlflow    # MLflow 에도 저장
"""
from __future__ import annotations

import argparse
import json
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from monitoring import settings as S
from monitoring.blocks import block_table, combination, exclude_confirmed, parse_events, read_traces
from monitoring.distance import distances, exceeds

BLOCKS_FILE = "blocks.csv.gz"
META_FILE = "baseline.json"


def threshold_method() -> str:
    """임계값을 정한 방법. 기준과 함께 저장해 나중에 확인할 수 있게 한다."""
    if S.FIXED_THRESHOLD is not None:
        return f"모든 항목에 고정값 {S.FIXED_THRESHOLD} (임시값)"
    return "기준과 val 의 Jensen-Shannon 거리 (제안값, 팀 합의 전)"


@dataclass
class Baseline:
    table: pd.DataFrame                     # 기준 블록별 값 표 (blocks.block_table)
    known: set[str]                         # 기준에 있던 이벤트 조합
    thresholds: dict[str, float | None]     # 항목별 임계값. None 이면 기록만 하고 판정하지 않는다
    model_version: str
    val_blocks: int                         # 임계값을 구할 때 쓴 val 블록 수 (확정 패턴 제외 뒤)
    threshold_method: str                   # 임계값을 정한 방법


def propose_thresholds(val_distances: dict[str, float]) -> dict[str, float | None]:
    """항목별 임계값. 고정값이 있으면 읽기 이벤트를 뺀 모든 항목에 그 값을 쓴다.

    고정값이 없으면 기준과 val 의 거리를 쓰고, 거리가 0 인 항목은 None 으로 둔다 (최소 임계값이 정해지지 않았다).
    """
    if S.FIXED_THRESHOLD is not None:
        return {c: None if c in S.READ_EVENTS else S.FIXED_THRESHOLD for c in val_distances}
    return {c: None if c in S.READ_EVENTS or not exceeds(d, 0) else d for c, d in val_distances.items()}


def build(model_version, train_path: Path | str | None = None, reference_blocks: int = S.REFERENCE_BLOCKS,
          val_blocks: int = S.VAL_BLOCKS) -> Baseline:
    """학습 파일에서 기준을 만든다. 파일의 블록 수가 기준 + val 과 다르면 ValueError."""
    path = Path(train_path or S.traces_train_file())
    traces = read_traces(path)
    if len(traces) != reference_blocks + val_blocks:
        raise ValueError(f"{path.name}: 블록이 {len(traces):,}개입니다. 기준 {reference_blocks:,} + val {val_blocks:,} 과 "
                         "같아야 합니다")
    events = parse_events(traces)
    reference, val = (exclude_confirmed(e) for e in (events.iloc[:reference_blocks], events.iloc[reference_blocks:]))
    known = set(reference.map(combination))
    table, val_table = block_table(reference), block_table(val, known)
    return Baseline(table, known, propose_thresholds(distances(table, val_table)), str(model_version), len(val_table),
                    threshold_method())


def save(base: Baseline, folder: Path | str) -> Path:
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    base.table.to_csv(folder / BLOCKS_FILE, index=False, encoding="utf-8")
    meta = {"model_version": base.model_version, "reference_blocks": len(base.table), "val_blocks": base.val_blocks,
            "threshold_method": base.threshold_method, "thresholds": base.thresholds, "known": sorted(base.known)}
    (folder / META_FILE).write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    return folder


def load(folder: Path | str) -> Baseline:
    """폴더에서 불러온다. 파일이 없으면 FileNotFoundError, 내용이 지금 코드의 항목과 다르면 ValueError."""
    folder = Path(folder)
    missing = [n for n in (BLOCKS_FILE, META_FILE) if not (folder / n).is_file()]
    if missing:
        raise FileNotFoundError(f"드리프트 기준이 없습니다: {folder} 에 {', '.join(missing)} 이 없습니다 "
                                "(python -m monitoring.baseline 으로 만듭니다)")
    meta = json.loads((folder / META_FILE).read_text(encoding="utf-8"))
    table = pd.read_csv(folder / BLOCKS_FILE, encoding="utf-8")
    items = [*S.EVENT_ITEMS, *S.FLOW_ITEMS]
    if list(table.columns) != items or set(meta["thresholds"]) != set(items) or len(table) != meta["reference_blocks"]:
        raise ValueError(f"{folder}: 저장된 기준의 항목이나 블록 수가 맞지 않습니다. 기준을 다시 만들어야 합니다")
    return Baseline(table, set(meta["known"]), meta["thresholds"], meta["model_version"], meta["val_blocks"],
                    meta["threshold_method"])


def _client():
    uri = S.mlflow_uri()
    if not uri:
        raise LookupError("드리프트 기준을 찾을 곳이 없습니다. DRIFT_BASELINE_DIR 또는 MLFLOW_TRACKING_URI 를 설정하세요")
    from mlflow.tracking import MlflowClient
    return MlflowClient(tracking_uri=uri)


def save_to_mlflow(base: Baseline, client=None) -> None:
    """base.model_version 을 만든 MLflow 실행(run)에 기준 파일을 붙인다."""
    client = client or _client()
    run_id = client.get_model_version(S.model_name(), base.model_version).run_id
    with tempfile.TemporaryDirectory() as tmp:
        client.log_artifacts(run_id, str(save(base, tmp)), artifact_path=S.BASELINE_ARTIFACT)


def load_from_mlflow(client=None) -> Baseline:
    """지금 champion 버전의 기준을 불러온다. champion 이나 기준이 없으면 LookupError."""
    client = client or _client()
    try:
        mv = client.get_model_version_by_alias(S.model_name(), S.CHAMPION_ALIAS)
    except Exception as e:
        raise LookupError(f"MLflow 에서 {S.model_name()} 의 champion 을 찾지 못했습니다") from e
    with tempfile.TemporaryDirectory() as tmp:
        try:
            return load(client.download_artifacts(mv.run_id, S.BASELINE_ARTIFACT, tmp))
        except ValueError:
            raise
        except Exception as e:
            raise LookupError(f"champion v{mv.version} 에 저장된 드리프트 기준을 불러오지 못했습니다") from e


def load_current() -> Baseline:
    folder = S.baseline_dir()
    return load(folder) if folder else load_from_mlflow()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="드리프트 기준 만들기")
    ap.add_argument("--model-version", required=True, help="이 블록들로 학습한 모델 버전")
    ap.add_argument("--out", required=True, help="저장할 폴더")
    ap.add_argument("--train", help="학습 파일 (기본 data/traces_split/train.csv)")
    ap.add_argument("--reference-blocks", type=int, default=S.REFERENCE_BLOCKS)
    ap.add_argument("--val-blocks", type=int, default=S.VAL_BLOCKS)
    ap.add_argument("--mlflow", action="store_true", help="MLflow 의 그 버전에도 저장")
    a = ap.parse_args(argv)
    base = build(a.model_version, a.train, a.reference_blocks, a.val_blocks)
    print(f"저장: {save(base, a.out)} · 모델 v{base.model_version} · 기준 {len(base.table):,} · val {base.val_blocks:,}")
    print(f"임계값 = {base.threshold_method}")
    for name, t in base.thresholds.items():
        print(f"  {name}: {'없음 (기록만)' if t is None else format(t, '.4f')}")
    if a.mlflow:
        save_to_mlflow(base)
        print("MLflow 저장 완료")
    return 0


if __name__ == "__main__":
    sys.exit(main())
