"""버전별 학습 데이터 기록: 모델 버전이 어떤 블록과 라벨로 학습했는지 그 버전에 남긴다 (재학습 기획안 4차 8장. ④ 구상, 팀 확인 전).

남기는 것
  retrain_data/labels.csv.gz   그 버전을 만든 MLflow 실행(run)에 붙이는 라벨표. 블록 1개 = 1행
                               block_id, batch, split(learn/val), label(0 정상, 1 이상), label_source(truth/champion/review)
  val_range 태그               모델 버전 태그. val 범위 (예: "test1 뒤 48,000블록")
  detected_batch 태그          모델 버전 태그. 드리프트가 감지된 배치 번호. 최초 학습은 "none"

남기지 않는 것
- train_range, data_version, base_champion 태그는 ① 이 학습할 때 붙인다. 여기서는 읽지도 쓰지도 않는다
- E1~E29 횟수와 이벤트 순서는 배치 파일에 있어 다시 올리지 않는다

라벨표를 남기는 이유
- 학습 라벨(champion 판정)과 검수 정답은 운영 DB 에 있고, 정리 작업이 오래된 행을 지운다.
  버전에 남겨 두어야 그 모델이 무엇을 보고 배웠는지 나중에도 확인할 수 있다
- 같은 표는 항상 같은 파일이 된다 (압축 시각을 넣지 않는다)

부르는 곳
- log_retrain_data  재학습한 모델을 등록한 직후 (train_dag, ① 이 호출). 재학습 데이터 폴더를 읽는다
- log_initial       최초 모델(v1)에 한 번. train 전부(확정 패턴 블록 포함)를 앞 96,000 learn, 나머지 val 로 적는다.
                    ① 의 스냅샷(training.snapshot)과 같은 블록이다
"""
from __future__ import annotations

import gzip
import tempfile
from pathlib import Path

import pandas as pd

from monitoring import batches, retrain_data
from monitoring import settings as S
from monitoring.blocks import read_traces

LABELS_FILE = "labels.csv.gz"
SPLIT, LEARN, VAL = "split", "learn", "val"
COLUMNS = [retrain_data.ID, retrain_data.BATCH, SPLIT, retrain_data.LABEL, retrain_data.SOURCE]
NO_BATCH = "none"


def label_table(data: retrain_data.RetrainData) -> pd.DataFrame:
    """학습 표와 val 표 → 라벨표. 학습 블록이 앞이고 행 순서는 그대로다."""
    parts = [table.assign(**{SPLIT: name}) for name, table in ((LEARN, data.learn), (VAL, data.val))]
    return pd.concat(parts, ignore_index=True)[COLUMNS]


def initial_table(train_path: Path | str | None = None, reference_blocks: int = S.REFERENCE_BLOCKS) -> pd.DataFrame:
    """최초 학습의 라벨표. train 의 앞 reference_blocks 개가 learn, 나머지가 val 이고 라벨은 원래 정답이다."""
    path = Path(train_path or S.traces_train_file())
    ids = read_traces(path)["BlockId"]
    if len(ids) <= reference_blocks:
        raise ValueError(f"{path.name}: 블록이 {len(ids):,}개라 learn {reference_blocks:,}개와 val 로 나눌 수 없습니다")
    truth = batches.read_truth(path)
    split = [LEARN] * reference_blocks + [VAL] * (len(ids) - reference_blocks)
    return pd.DataFrame({retrain_data.ID: ids.to_numpy(), retrain_data.BATCH: 0, SPLIT: split,
                         retrain_data.LABEL: truth.reindex(ids.to_numpy()).to_numpy(),
                         retrain_data.SOURCE: S.SOURCE_TRUTH})[COLUMNS]


def write(table: pd.DataFrame, folder: Path | str) -> Path:
    """라벨표를 folder/labels.csv.gz 로 쓴다. 같은 표면 파일 내용이 같다."""
    if list(table.columns) != COLUMNS:
        raise ValueError("라벨표의 열이 다릅니다")
    path = Path(folder) / LABELS_FILE
    text = table.to_csv(index=False, lineterminator="\n").encode("utf-8")
    with open(path, "wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as packed:
        packed.write(text)
    return path


def _client():
    uri = S.mlflow_uri()
    if not uri:
        raise LookupError("학습 데이터 기록을 남길 곳이 없습니다. MLFLOW_TRACKING_URI 를 설정하세요")
    from mlflow.tracking import MlflowClient
    return MlflowClient(tracking_uri=uri)


def _log(version, table: pd.DataFrame, val_range: str, detected_batch: str, client=None) -> None:
    client, version = client or _client(), str(version)
    run_id = client.get_model_version(S.model_name(), version).run_id
    with tempfile.TemporaryDirectory() as tmp:
        write(table, tmp)
        client.log_artifacts(run_id, tmp, artifact_path=S.RETRAIN_ARTIFACT)
    client.set_model_version_tag(S.model_name(), version, S.TAG_VAL_RANGE, val_range)
    client.set_model_version_tag(S.model_name(), version, S.TAG_DETECTED_BATCH, detected_batch)


def log_retrain_data(version, folder: Path | str, client=None) -> None:
    """재학습 데이터 폴더(monitoring.retrain_data)의 라벨표와 범위를 모델 버전 version 에 남긴다."""
    data = retrain_data.load(folder)
    _log(version, label_table(data), data.summary["val_range"], str(data.batch), client)


def log_initial(version, train_path: Path | str | None = None, reference_blocks: int = S.REFERENCE_BLOCKS,
                client=None) -> None:
    """최초 모델 version 에 같은 형식의 기록을 남긴다."""
    table = initial_table(train_path, reference_blocks)
    _log(version, table, f"train 뒤 {int((table[SPLIT] == VAL).sum()):,}블록", NO_BATCH, client)
