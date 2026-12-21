"""여러 파일이 함께 쓰는 도우미. 드리프트·재학습의 뜻을 모르는 것만 둔다.

- require_columns   필요한 열이 없으면 ValueError
- require_files     폴더에 필요한 파일이 없으면 FileNotFoundError
- write_json, read_json   한글을 그대로 두고 UTF-8 로 쓰고 읽는다
- mlflow_client     MLFLOW_TRACKING_URI 의 MLflow 에 접속한다. 주소가 없으면 LookupError
블록 읽기는 monitoring.blocks, 운영 DB 는 monitoring.opsdb, 배치 파일은 monitoring.batches 에 있다.
"""
from __future__ import annotations

import json
from pathlib import Path

from monitoring import settings as S


def require_columns(columns, needed, source: str, hint: str = "") -> None:
    """columns 에 needed 가 모두 있는지 본다. 없으면 "{source}: A, B 열이 없습니다" 에 hint 를 붙여 ValueError."""
    missing = [c for c in needed if c not in columns]
    if missing:
        raise ValueError(f"{source}: {', '.join(missing)} 열이 없습니다" + (f". {hint}" if hint else ""))


def require_files(folder: Path, names, what: str, how: str) -> None:
    """folder 에 names 파일이 모두 있는지 본다. 없으면 FileNotFoundError. what 은 없는 것, how 는 만드는 방법이다."""
    missing = [n for n in names if not (folder / n).is_file()]
    if missing:
        raise FileNotFoundError(f"{what}: {folder} 에 {', '.join(missing)} 이 없습니다 ({how})")


def write_json(path: Path, data) -> None:
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def mlflow_client(no_uri: str):
    """MLflow 클라이언트. MLFLOW_TRACKING_URI 가 비어 있으면 no_uri 문구로 LookupError."""
    uri = S.mlflow_uri()
    if not uri:
        raise LookupError(no_uri)
    from mlflow.tracking import MlflowClient
    return MlflowClient(tracking_uri=uri)
