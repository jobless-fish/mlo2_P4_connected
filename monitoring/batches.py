"""배치 나누기: test 를 시간순으로 잘라 배치 파일로 만든다. 배치 0 은 train 이다.

- 입력은 Event_traces 형태의 CSV (data/traces_split/test.csv) 이고 행 순서가 시간 순서다
- BATCH_BLOCKS(120,000) 블록씩 자르고, 남는 블록은 마지막 배치가 된다.
  455,061 블록이면 배치 1~3 이 120,000 블록, 배치 4 가 95,061 블록이다
- 배치마다 파일 두 개를 만든다
    batch_NN.csv         정답 열(Label·Type)을 뺀 나머지 열. 판정·드리프트 검사·재학습의 입력이다
    batch_NN_truth.csv   BlockId, Label. 검수 정답. 재학습의 val 과 발표용 분석에만 쓴다
  batches.json 에는 배치별 블록 수와 행 범위를 남긴다
- 다음 경우에는 오류를 내고 파일을 만들지 않는다: 열이 없음, BlockId 가 겹침, Label 이 Success·Fail 이 아님,
  폴더에 이번에 만들지 않는 번호의 배치 파일이 남아 있음

배치 번호는 ③ 의 일차(day)와 같은 값으로 쓴다 (팀 확인 전).

명령줄:
    python -m monitoring.batches                            # data/traces_split/test.csv → data/batches/
    python -m monitoring.batches --test 경로.csv --out 폴더
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import pandas as pd

from monitoring import settings as S

ANSWER_COLUMNS = ["Label", "Type"]      # 배치 파일에 넣지 않는 열 (정답과 이상 종류)
TRUTH_COLUMNS = ["BlockId", "Label"]
SUMMARY_FILE = "batches.json"
_NUMBERED = re.compile(r"batch_\d+(_truth)?\.csv")


def number(batch) -> int:
    """배치 번호는 0 이상의 정수다. 아니면 ValueError."""
    if isinstance(batch, bool) or not isinstance(batch, int) or batch < 0:
        raise ValueError(f"배치 번호는 0 이상의 정수입니다: {batch!r}")
    return batch


def name(batch: int) -> str:
    """기획안에서 부르는 이름. 0 → 'train', 2 → 'test2'."""
    return "train" if number(batch) == 0 else f"test{batch}"


def batch_file(batch: int, folder: Path | str | None = None) -> Path:
    """배치의 블록 파일. 배치 0 은 train 파일이다."""
    n = number(batch)
    return S.traces_train_file() if n == 0 else Path(folder or S.batches_dir()) / f"batch_{n:02d}.csv"


def truth_file(batch: int, folder: Path | str | None = None) -> Path:
    """배치의 정답 파일. 배치 0 은 train 파일에 Label 열이 함께 있다."""
    n = number(batch)
    return S.traces_train_file() if n == 0 else Path(folder or S.batches_dir()) / f"batch_{n:02d}_truth.csv"


def drift_file(folder: Path | str | None = None) -> Path:
    """시연용 드리프트 배치의 파일 이름. 이 파일을 만드는 코드는 아직 없다."""
    return Path(folder or S.batches_dir()) / f"batch_{S.DRIFT_DAY}.csv"


def ranges(total: int, size: int | None = None) -> list[tuple[int, int]]:
    """블록 수 → 배치별 행 범위 [시작, 끝). 마지막 배치는 size 보다 작을 수 있다."""
    size = S.BATCH_BLOCKS if size is None else size
    if total <= 0 or size <= 0:
        raise ValueError(f"블록 수와 배치 크기는 1 이상이어야 합니다: 블록 {total}, 배치 크기 {size}")
    return [(start, min(start + size, total)) for start in range(0, total, size)]


def labels(frame: pd.DataFrame, source: str = "") -> pd.Series:
    """BlockId·Label 열 → BlockId 별 정답(0 정상, 1 이상). 빈 값이나 모르는 값을 정상으로 바꾸지 않는다."""
    head = f"{source}: " if source else ""
    known = frame["Label"].isin([S.LABEL_NORMAL, S.LABEL_ANOMALY])
    if not known.all():
        raise ValueError(f"{head}Label 이 {S.LABEL_NORMAL}·{S.LABEL_ANOMALY} 이 아닌 블록이 {int((~known).sum())}개 "
                         f"있습니다 (예: {frame.loc[~known, 'BlockId'].iloc[0]})")
    twice = frame["BlockId"].duplicated()
    if twice.any():
        raise ValueError(f"{head}BlockId 가 겹치는 블록이 {int(twice.sum())}개 있습니다 "
                         f"(예: {frame.loc[twice, 'BlockId'].iloc[0]})")
    return pd.Series((frame["Label"] == S.LABEL_ANOMALY).astype(int).to_numpy(), index=frame["BlockId"].to_numpy(),
                     name="label")


def read_truth(path: Path | str) -> pd.Series:
    """정답 파일(또는 Label 열이 있는 train 파일) → BlockId 별 정답(0/1)."""
    path = Path(path)
    columns = pd.read_csv(path, nrows=0).columns
    missing = [c for c in TRUTH_COLUMNS if c not in columns]
    if missing:
        raise ValueError(f"{path.name}: {', '.join(missing)} 열이 없습니다")
    return labels(pd.read_csv(path, usecols=TRUTH_COLUMNS, dtype=str, keep_default_na=False), path.name)


def split_test(test_path: Path | str | None = None, out_dir: Path | str | None = None,
               size: int | None = None) -> dict:
    """test 파일 → 배치 파일들. batches.json 에 쓴 내용을 돌려준다. 값은 글자 그대로 옮긴다."""
    path, out = Path(test_path or S.traces_test_file()), Path(out_dir or S.batches_dir())
    size = S.BATCH_BLOCKS if size is None else size
    frame = pd.read_csv(path, dtype=str, keep_default_na=False)
    missing = [c for c in ("BlockId", "Label", "Features") if c not in frame.columns]
    if missing:
        raise ValueError(f"{path.name}: {', '.join(missing)} 열이 없습니다. Event_traces 형태의 파일이 필요합니다")
    labels(frame, path.name)
    parts = [{"batch": n, "blocks": stop - start, "row_range": [start, stop - 1],
              "file": batch_file(n, out).name, "truth_file": truth_file(n, out).name}
             for n, (start, stop) in enumerate(ranges(len(frame), size), start=1)]
    made = {p[k] for p in parts for k in ("file", "truth_file")}
    stale = sorted(f.name for f in out.glob("batch_*.csv") if _NUMBERED.fullmatch(f.name) and f.name not in made)
    if stale:
        raise ValueError(f"{out} 에 이번에 만들지 않는 배치 파일이 남아 있습니다: {', '.join(stale)}. "
                         "옮기거나 지운 뒤 다시 실행하세요")
    kept = [c for c in frame.columns if c not in ANSWER_COLUMNS]
    out.mkdir(parents=True, exist_ok=True)
    for p in parts:
        part = frame.iloc[p["row_range"][0]:p["row_range"][1] + 1]
        part[kept].to_csv(out / p["file"], index=False, encoding="utf-8")
        part[TRUTH_COLUMNS].to_csv(out / p["truth_file"], index=False, encoding="utf-8")
    summary = {"source": path.name, "total_blocks": len(frame), "batch_blocks": size, "columns": kept,
               "batches": parts}
    (out / SUMMARY_FILE).write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    return summary


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="test 를 시간순 배치 파일로 나누기")
    ap.add_argument("--test", help="나눌 파일 (기본 data/traces_split/test.csv)")
    ap.add_argument("--out", help="배치 폴더 (기본 data/batches/)")
    a = ap.parse_args(argv)
    path = Path(a.test or S.traces_test_file())
    if not path.exists():
        print(f"파일이 없습니다: {path}", file=sys.stderr)
        return 2
    summary = split_test(path, a.out)
    print(f"{summary['source']}: {summary['total_blocks']:,}블록 → 배치 {len(summary['batches'])}개")
    for b in summary["batches"]:
        print(f"  배치 {b['batch']}: {b['blocks']:,}블록 ({b['file']}, {b['truth_file']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
