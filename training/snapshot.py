"""중간 시점 스냅샷: 블록이 진행되는 중 모든 로그 시점을 학습 행으로 만든다. ① 작업 3번 (기획안 build_snapshot).

운영에서는 로그가 한 줄 들어올 때마다 "지금까지 받은 그 블록의 로그"로 판정한다. 그래서 학습도 완성 블록 한 행이
아니라, 블록의 1번째 로그 시점, 2번째 로그 시점, … 마지막 시점을 각각 한 행으로 쓴다.

한 행 = (split, E1~E29 누적 개수, n_events, elapsed_sec, label, weight)
- n_events: 지금까지 받은 E1~E29 로그 수. elapsed_sec: 블록 첫 로그 ts → 지금 로그 ts (초)
- label: 블록의 최종 정답. 블록이 닫힌 뒤에야 아는 값이지만 학습 정답으로만 쓰고 입력에는 넣지 않는다
- 같은 (split, 특징, 정답) 행은 하나로 합치고 합친 개수를 weight 로 둔다 (학습 때 sample_weight)
- split: features.time_split 과 같은 경계. 앞 96,000블록 learn, 뒤 24,000블록 valid

입력: data/parsed/train_events.parquet (training.log_parser), data/occurrence_split/train.csv (정답)
출력: data/snapshots/<YYYYMMDD>/prefix_train.parquet, snapshot_summary.json

    python -m training.snapshot                 # 오늘 날짜 폴더
    python -m training.snapshot --date 20261216
검증: 블록별 마지막 시점의 누적 개수가 occurrence_split/train.csv 의 E1~E29 와 모두 같아야 한다 (아니면 종료 코드 1).
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

from training import config as C
from training.features import FEATURES, assert_no_leakage, load_split, time_split

log = logging.getLogger(__name__)

GROUP_COLUMNS = [C.SPLIT_COLUMN, *C.STREAM_FEATURES, C.LABEL_COLUMN]
SUMMARY_NAME = "snapshot_summary.json"


def block_table(train: pd.DataFrame) -> pd.DataFrame:
    """train(팀 열) → block_id 별 label, split (time_split 경계)."""
    learn, valid = time_split(train)
    out = pd.concat([learn.assign(**{C.SPLIT_COLUMN: C.SPLIT_LEARN}), valid.assign(**{C.SPLIT_COLUMN: C.SPLIT_VALID})])
    if out[C.LABEL_COLUMN].isna().any():
        raise ValueError("정답이 빈 블록이 있습니다")
    return out[[C.ID_COLUMN, C.LABEL_COLUMN, C.SPLIT_COLUMN]].set_index(C.ID_COLUMN)


def prefix_rows(events: pd.DataFrame, blocks: pd.DataFrame) -> pd.DataFrame:
    """로그 줄 표(line_no, ts, block_id, event_id) → 줄마다 한 행 (합치기 전, 줄 순서).
    열: block_id, E1~E29 누적, n_events, elapsed_sec, label, split, event_id, ts

    E_UNK 줄은 세지 않는다 (학습 데이터에는 0건. 운영에서 E_UNK 는 격리 대상).
    blocks 에 없는 블록의 줄은 빼고, ts 가 빈 줄이 있으면 ValueError.
    """
    ev = events[events["block_id"].isin(blocks.index) & events["event_id"].isin(FEATURES)]
    if ev["ts"].isna().any():
        raise ValueError(f"시각(ts)이 빈 줄이 {int(ev['ts'].isna().sum())}개 있습니다")
    ev = ev.sort_values("line_no", kind="stable")
    block = ev["block_id"].to_numpy()

    codes = pd.Categorical(ev["event_id"], categories=FEATURES).codes
    onehot = np.zeros((len(ev), len(FEATURES)), dtype=np.int32)
    onehot[np.arange(len(ev)), codes] = 1
    counts = pd.DataFrame(onehot, columns=FEATURES, index=ev.index).groupby(block, sort=False).cumsum()

    ts = ev["ts"].astype("int64")
    rows = counts.astype("int32")
    rows[C.N_EVENTS_COLUMN] = rows[FEATURES].sum(axis=1).astype("int32")
    rows[C.ELAPSED_COLUMN] = (ts - ts.groupby(block, sort=False).transform("min")).astype("int64")
    rows[C.LABEL_COLUMN] = blocks[C.LABEL_COLUMN].reindex(block).to_numpy().astype("int8")
    rows[C.SPLIT_COLUMN] = blocks[C.SPLIT_COLUMN].reindex(block).to_numpy()
    rows.insert(0, C.ID_COLUMN, block)
    rows["event_id"] = ev["event_id"].to_numpy()     # 평가(stream_eval)가 규칙·종료 판단에 쓴다. 스냅샷 파일에는 안 들어감
    rows["ts"] = ts.to_numpy()
    return rows.reset_index(drop=True)


def check_final_counts(rows: pd.DataFrame, train: pd.DataFrame) -> dict:
    """블록별 마지막 시점 누적 개수 == 발생 횟수 행렬(train.csv). 하나라도 다르면 passed=False."""
    last = rows.groupby(C.ID_COLUMN, sort=False)[FEATURES].last()
    ref = train.set_index(C.ID_COLUMN)[FEATURES]
    missing = ref.index.difference(last.index)
    common = ref.index.intersection(last.index)
    diff = (last.loc[common, FEATURES].to_numpy() != ref.loc[common, FEATURES].to_numpy()).any(axis=1)
    mismatched = common[diff]
    return {"passed": len(missing) == 0 and len(mismatched) == 0, "blocks_expected": int(len(ref)),
            "blocks_missing": int(len(missing)), "blocks_mismatched": int(len(mismatched)),
            "examples_missing": list(missing[:5]), "examples_mismatched": list(mismatched[:5])}


def collapse(rows: pd.DataFrame) -> pd.DataFrame:
    """같은 (split, 특징, 정답) 행을 하나로 합치고 개수를 weight 로."""
    assert_no_leakage(C.STREAM_FEATURES)
    snap = rows.groupby(GROUP_COLUMNS, sort=False, observed=True).size().rename(C.WEIGHT_COLUMN).reset_index()
    snap[C.WEIGHT_COLUMN] = snap[C.WEIGHT_COLUMN].astype("int64")
    order = {C.SPLIT_LEARN: 0, C.SPLIT_VALID: 1}
    return snap.sort_values([C.SPLIT_COLUMN, C.N_EVENTS_COLUMN, C.ELAPSED_COLUMN],
                            key=lambda s: s.map(order) if s.name == C.SPLIT_COLUMN else s,
                            kind="stable").reset_index(drop=True)


def summarize(rows: pd.DataFrame, snap: pd.DataFrame) -> dict:
    out = {}
    for name in (C.SPLIT_LEARN, C.SPLIT_VALID):
        r, s = rows[rows[C.SPLIT_COLUMN] == name], snap[snap[C.SPLIT_COLUMN] == name]
        out[name] = {"blocks": int(r[C.ID_COLUMN].nunique()),
                     "anomaly_blocks": int(r.loc[r[C.LABEL_COLUMN] == 1, C.ID_COLUMN].nunique()),
                     "prefix_rows": int(len(r)), "anomaly_prefix_rows": int((r[C.LABEL_COLUMN] == 1).sum()),
                     "collapsed_rows": int(len(s)), "weight_sum": int(s[C.WEIGHT_COLUMN].sum())}
    return out


def build_snapshot(events_path=C.TRAIN_EVENTS_FILE, train_path=C.TRAIN_FILE, out_dir=None,
                   snapshot_date: str | None = None) -> tuple[Path, dict]:
    snapshot_date = snapshot_date or date.today().strftime("%Y%m%d")
    out_dir = Path(out_dir) if out_dir else C.SNAPSHOT_DIR / snapshot_date
    train = load_split(train_path)
    events = pd.read_parquet(events_path, columns=["line_no", "ts", "block_id", "event_id"])
    blocks = block_table(train)
    rows = prefix_rows(events, blocks)
    check = check_final_counts(rows, train)
    snap = collapse(rows)

    parse_summary = Path(events_path).with_name(C.PARSE_SUMMARY_FILE.name)
    dict_version = None
    if parse_summary.exists():
        dict_version = json.loads(parse_summary.read_text(encoding="utf-8")).get("template_dict", {}).get("version")
    summary = {
        "date": snapshot_date, "prefix_cuts": C.PREFIX_CUTS, "columns": list(snap.columns),
        "features": C.STREAM_FEATURES, "template_dict_version": dict_version,
        "train_range": f"train_blocks_0_{len(train) - 1}",
        "unknown_lines_skipped": int((events["event_id"] == C.UNKNOWN_EVENT).sum()),
        "final_counts_check": check, "splits": summarize(rows, snap),
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / C.SNAPSHOT_FILE_NAME
    snap.to_parquet(path, index=False)
    (out_dir / SUMMARY_NAME).write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return path, summary


def latest_snapshot(root=C.SNAPSHOT_DIR) -> Path:
    """data/snapshots/<YYYYMMDD>/prefix_train.parquet 중 가장 최근 날짜. 없으면 FileNotFoundError."""
    found = sorted(Path(root).glob(f"*/{C.SNAPSHOT_FILE_NAME}"))
    if not found:
        raise FileNotFoundError(f"스냅샷이 없습니다: {root} (python -m training.snapshot 먼저)")
    return found[-1]


def snapshot_summary(path) -> dict:
    f = Path(path).with_name(SUMMARY_NAME)
    return json.loads(f.read_text(encoding="utf-8")) if f.exists() else {}


def load_snapshot(path, split: str | None = None) -> tuple[pd.DataFrame, pd.Series, pd.Series]:
    """스냅샷 → (X: STREAM_FEATURES, y: label, w: weight). split 을 주면 그 구간만."""
    snap = pd.read_parquet(path)
    if split is not None:
        snap = snap[snap[C.SPLIT_COLUMN] == split]
    assert_no_leakage(C.STREAM_FEATURES)
    return (snap[C.STREAM_FEATURES].astype("int64"), snap[C.LABEL_COLUMN].astype("int64"),
            snap[C.WEIGHT_COLUMN].astype("int64"))


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--events", default=str(C.TRAIN_EVENTS_FILE))
    p.add_argument("--train", default=str(C.TRAIN_FILE))
    p.add_argument("--date", default=None, help="폴더 이름 YYYYMMDD (기본 오늘)")
    p.add_argument("--out-dir", default=None)
    args = p.parse_args(argv)
    path, summary = build_snapshot(args.events, args.train, args.out_dir, args.date)
    print(json.dumps({k: summary[k] for k in ("final_counts_check", "splits", "template_dict_version",
                                               "unknown_lines_skipped")}, ensure_ascii=False, indent=2))
    log.info("저장: %s", path)
    return 0 if summary["final_counts_check"]["passed"] else 1


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.exit(main())
