"""재학습 데이터: 드리프트가 감지된 배치 번호 → 학습 표와 val 표 (재학습 기획안 4차 4·5·6장. ④ 구상, 팀 확인 전).

쓰는 블록
- 최근 3배치(RETRAIN_BATCHES)를 쓴다. train 이 배치 0 이라 배치 1 에서는 [0, 1], 배치 3 에서는 [1, 2, 3] 이다
- 이전 배치는 전부 학습에 넣고, 감지된 배치만 시간순으로 나눈다. 앞부분이 학습, 뒷부분이 val 이다.
  쓰는 배치가 2개면 앞 6/10, 3개면 앞 4/10 (RETRAIN_LEARN_TENTHS, 내림). 그래서 전체가 약 8:2 가 된다
- 확정 패턴이 있는 블록도 넣는다. ① 의 최초 학습(v1)이 train 전체를 썼기 때문이다.
  드리프트 기준을 만들 때만 뺀다 (monitoring.baseline.from_events 가 스스로 뺀다)

라벨(label 열: 0 정상, 1 이상)과 출처(label_source 열)
  truth      배치 0(train)의 학습 블록. 최초 학습에 쓴 원래 정답
  champion   배치 1 이후의 학습 블록. champion 이 운영 중에 낸 판정
  review     val 블록. 검수 정답. 운영 DB 의 labels 표에 판정보다 늦게 들어온다 (값은 test 의 원래 정답)
판정이 없는 블록, 0·1 이 아닌 값이 있으면 오류를 낸다. 정상으로 채우지 않는다.

검수 정답을 기다린다
- val 블록의 정답이 labels 표에 모두 들어온 뒤에 만든다. 덜 들어왔으면 ReviewNotReady 를 낸다 (명령줄은 종료 코드 3).
  재학습은 급하지 않으므로 나중에 다시 실행하면 된다
- 같은 블록의 정답이 여러 번 들어왔으면 arrived_ts 가 가장 늦은 것을 쓴다. 시각이 같으면 나중에 들어간 행을 쓴다

저장하는 것 (폴더 하나, 기본 data/retrain/batch_NN/. 같은 배치를 다시 만들면 덮어쓴다)
  learn.csv, val.csv   block_id, batch, label, label_source, E1~E29, Features. 행 순서가 시간 순서다.
                       ① training.features.load_split 이 그대로 읽는 열 이름이다
  summary.json         쓴 배치, 나눈 위치, 블록 수, 학습 범위·val 범위

champion 판정 (①② 와 정하기 전 임시 규칙)
- ops.db 의 predictions 에서 읽는다. 한 블록에 판정이 여러 번 있으면 한 번이라도 이상(is_anomaly=1)이면 이상이다
- CSV(block_id, is_anomaly)로도 받는다. 규칙은 같다

명령줄:
    python -m monitoring.retrain_data --batch 1                        # 판정과 검수 정답 모두 db/ops.db 에서
    python -m monitoring.retrain_data --batch 1 --decisions 판정.csv --labels 정답.csv   # 운영 DB 없이
종료 코드: 0 만듦, 2 운영 DB 가 없음, 3 검수 정답이 아직 덜 들어옴
"""
from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from monitoring import batches
from monitoring import settings as S
from monitoring.blocks import event_counts, parse_events, read_traces
from monitoring.opsdb import connect, has_table

LEARN_FILE, VAL_FILE, SUMMARY_FILE = "learn.csv", "val.csv", "summary.json"
ID, BATCH, LABEL, SOURCE, TRACE = "block_id", "batch", "label", "label_source", "Features"
COLUMNS = [ID, BATCH, LABEL, SOURCE, *S.FEATURES, TRACE]
DECISION, ARRIVED = "is_anomaly", "arrived_ts"
_WHAT = {S.SOURCE_TRUTH: "원래 정답", S.SOURCE_CHAMPION: "champion 판정", S.SOURCE_REVIEW: "검수 정답"}


class ReviewNotReady(RuntimeError):
    """val 블록의 검수 정답이 아직 다 들어오지 않았다. 나중에 다시 실행하면 된다."""


@dataclass
class RetrainData:
    batch: int                  # 드리프트가 감지된 배치
    learn: pd.DataFrame         # 학습 표 (COLUMNS)
    val: pd.DataFrame           # val 표 (COLUMNS)
    summary: dict


def window(batch: int) -> list[int]:
    """재학습에 쓰는 배치 번호들. 1 → [0, 1], 2 → [0, 1, 2], 4 → [2, 3, 4]."""
    n = batches.number(batch)
    if n < 1:
        raise ValueError("재학습은 배치 1 부터 합니다. 배치 0(train)은 최초 학습입니다")
    return list(range(max(0, n - S.RETRAIN_BATCHES + 1), n + 1))


def learn_blocks(blocks: int, used: int) -> int:
    """감지된 배치의 블록 수와 쓰는 배치 수 → 그 배치에서 학습에 넣는 앞부분 블록 수 (내림)."""
    if used not in S.RETRAIN_LEARN_TENTHS:
        raise ValueError(f"배치 {used}개를 쓸 때 나누는 비율이 없습니다 (settings.RETRAIN_LEARN_TENTHS)")
    return blocks * S.RETRAIN_LEARN_TENTHS[used] // 10


def _pick(values: pd.Series, ids: pd.Series, what: str) -> pd.Series:
    """ids 순서대로 0/1 값을 고른다. 값이 없는 블록이나 0·1 이 아닌 값이 있으면 ValueError."""
    if not values.index.is_unique:
        raise ValueError(f"{what}: 같은 블록이 여러 번 있습니다")
    absent = ~ids.isin(values.index)
    if absent.any():
        raise ValueError(f"{what} 이 없는 블록이 {int(absent.sum()):,}개 있습니다 (예: {ids[absent].iloc[0]})")
    picked = pd.to_numeric(values.reindex(ids.to_numpy()), errors="coerce")
    wrong = ~picked.isin([0, 1]).to_numpy()
    if wrong.any():
        raise ValueError(f"{what} 이 0·1 이 아닌 블록이 {int(wrong.sum()):,}개 있습니다 (예: {ids[wrong].iloc[0]})")
    return picked.astype(int)


def _rows(traces: pd.DataFrame, events: pd.Series, batch: int, values: pd.Series, source: str) -> pd.DataFrame:
    """블록 묶음 하나의 표. events 의 index 는 traces 의 행 번호다."""
    picked = traces.loc[events.index]
    label = _pick(values, picked["BlockId"], f"{batches.name(batch)} 의 {_WHAT[source]}")
    head = pd.DataFrame({ID: picked["BlockId"].to_numpy(), BATCH: batch, LABEL: label.to_numpy(), SOURCE: source})
    return pd.concat([head, event_counts(events).reset_index(drop=True), picked[[TRACE]].reset_index(drop=True)],
                     axis=1)[COLUMNS]


def build(batch: int, decisions: pd.Series, review: pd.Series, folder: Path | str | None = None) -> RetrainData:
    """학습 표와 val 표를 만든다. val 블록의 검수 정답이 덜 들어왔으면 ReviewNotReady.

    decisions  block_id 별 champion 판정(0/1). 배치 1 이후의 학습 블록에 쓴다
    review     block_id 별 검수 정답(0/1). val 블록에 쓴다 (review_labels, read_review)
    folder     배치 파일 폴더 (기본 data/batches/)
    """
    used = window(batch)
    learn, val, parts = [], [], []
    for b in used:
        traces = read_traces(batches.batch_file(b, folder))
        cut = learn_blocks(len(traces), len(used)) if b == batch else len(traces)
        events = parse_events(traces)
        first, rest = events[events.index < cut], events[events.index >= cut]
        source = S.SOURCE_TRUTH if b == 0 else S.SOURCE_CHAMPION
        values = batches.read_truth(batches.truth_file(0)) if b == 0 else decisions
        learn.append(_rows(traces, first, b, values, source))
        if b == batch:
            ids = traces.loc[rest.index, "BlockId"]
            late = ~ids.isin(review.index)
            if late.any():
                raise ReviewNotReady(f"{batches.name(b)} 의 val 블록 {len(ids):,}개 중 검수 정답이 아직 없는 블록이 "
                                     f"{int(late.sum()):,}개 있습니다 (예: {ids[late].iloc[0]}). "
                                     "정답이 다 들어온 뒤 다시 실행하세요")
            val.append(_rows(traces, rest, b, review, S.SOURCE_REVIEW))
        parts.append({"batch": b, "name": batches.name(b), "blocks": len(traces), "split_at": cut,
                      "learn": len(first), "val": len(rest), "learn_label": source})
    learn, val = (pd.concat(t, ignore_index=True) for t in (learn, val))
    if learn.empty or val.empty:
        raise ValueError(f"배치 {batch}: 학습 블록 {len(learn):,}개, val 블록 {len(val):,}개입니다. 둘 다 있어야 합니다")
    twice = pd.concat([learn[ID], val[ID]]).duplicated()
    if twice.any():
        raise ValueError(f"배치 {used} 에 겹치는 블록이 {int(twice.sum()):,}개 있습니다")
    last = parts[-1]
    summary = {
        "batch": batch, "batches": used,
        "learn_range": " + ".join([f"{p['name']} 전부" for p in parts[:-1]]
                                  + [f"{last['name']} 앞 {last['split_at']:,}블록"]),
        "val_range": f"{last['name']} 뒤 {last['blocks'] - last['split_at']:,}블록",
        "learn": {"blocks": len(learn), "anomalies": int(learn[LABEL].sum()),
                  "by_source": {k: int(v) for k, v in learn[SOURCE].value_counts().items()}},
        "val": {"blocks": len(val), "anomalies": int(val[LABEL].sum())},
        "parts": parts,
    }
    return RetrainData(batch, learn, val, summary)


def default_folder(batch: int) -> Path:
    return S.retrain_dir() / f"batch_{batches.number(batch):02d}"


def save(data: RetrainData, folder: Path | str | None = None) -> Path:
    folder = Path(folder or default_folder(data.batch))
    folder.mkdir(parents=True, exist_ok=True)
    data.learn.to_csv(folder / LEARN_FILE, index=False, encoding="utf-8")
    data.val.to_csv(folder / VAL_FILE, index=False, encoding="utf-8")
    (folder / SUMMARY_FILE).write_text(json.dumps(data.summary, ensure_ascii=False, indent=2), encoding="utf-8")
    return folder


def load(folder: Path | str) -> RetrainData:
    """저장한 폴더에서 불러온다. 파일이 없으면 FileNotFoundError, 열이 다르면 ValueError."""
    folder = Path(folder)
    missing = [n for n in (LEARN_FILE, VAL_FILE, SUMMARY_FILE) if not (folder / n).is_file()]
    if missing:
        raise FileNotFoundError(f"재학습 데이터가 없습니다: {folder} 에 {', '.join(missing)} 이 없습니다 "
                                "(python -m monitoring.retrain_data 로 만듭니다)")
    tables = [pd.read_csv(folder / n, dtype={ID: str, SOURCE: str, TRACE: str}, encoding="utf-8")
              for n in (LEARN_FILE, VAL_FILE)]
    if any(list(t.columns) != COLUMNS for t in tables):
        raise ValueError(f"{folder}: 학습 표나 val 표의 열이 다릅니다. 재학습 데이터를 다시 만들어야 합니다")
    summary = json.loads((folder / SUMMARY_FILE).read_text(encoding="utf-8"))
    return RetrainData(summary["batch"], tables[0], tables[1], summary)


def events(table: pd.DataFrame) -> pd.Series:
    """학습 표나 val 표 → 블록별 이벤트 목록 (드리프트 기준을 만들 때 쓴다)."""
    return parse_events(table.rename(columns={ID: "BlockId"}))


def any_anomaly(rows: pd.DataFrame, source: str) -> pd.Series:
    """block_id·is_anomaly 행들 → block_id 별 판정(0/1). 한 번이라도 이상이면 이상이다 (임시 규칙)."""
    missing = [c for c in (ID, DECISION) if c not in rows.columns]
    if missing:
        raise ValueError(f"{source}: {', '.join(missing)} 열이 없습니다")
    values = pd.to_numeric(rows[DECISION], errors="coerce")
    wrong = ~values.isin([0, 1])
    if wrong.any():
        raise ValueError(f"{source}: {DECISION} 가 0·1 이 아닌 행이 {int(wrong.sum()):,}개 있습니다")
    return values.astype(int).groupby(rows[ID].astype(str).to_numpy()).max().rename(DECISION)


def champion_decisions(con, days=None) -> pd.Series:
    """ops.db 의 predictions → block_id 별 champion 판정(0/1). days 를 주면 그 일차(= 배치 번호)의 판정만 읽는다."""
    if not has_table(con, "predictions"):
        raise LookupError("운영 DB 에 predictions 표가 없습니다. champion 판정을 읽을 수 없습니다")
    query, args = f"SELECT block_id, {DECISION} FROM predictions", ()
    if days is not None:
        args = tuple(int(d) for d in days)
        query += f" WHERE day IN ({', '.join('?' * len(args))})"
    rows = pd.DataFrame([tuple(r) for r in con.execute(query, args)], columns=[ID, DECISION])
    return any_anomaly(rows, "predictions")


def latest_label(rows: pd.DataFrame, source: str) -> pd.Series:
    """block_id·label(·arrived_ts) 행들 → block_id 별 검수 정답(0/1). 가장 늦게 들어온 정답을 쓴다.

    행 순서가 들어간 순서다. arrived_ts 열이 있으면 그 값이 가장 늦은 행, 같으면 나중 행을 쓴다.
    """
    missing = [c for c in (ID, LABEL) if c not in rows.columns]
    if missing:
        raise ValueError(f"{source}: {', '.join(missing)} 열이 없습니다")
    values = pd.to_numeric(rows[LABEL], errors="coerce")
    wrong = ~values.isin([0, 1])
    if wrong.any():
        raise ValueError(f"{source}: {LABEL} 이 0·1 이 아닌 행이 {int(wrong.sum()):,}개 있습니다")
    table = pd.DataFrame({ID: rows[ID].astype(str).to_numpy(), LABEL: values.astype(int).to_numpy()})
    if ARRIVED in rows.columns:
        if rows[ARRIVED].isna().any():
            raise ValueError(f"{source}: {ARRIVED} 가 빈 행이 {int(rows[ARRIVED].isna().sum()):,}개 있습니다")
        table = table.assign(**{ARRIVED: rows[ARRIVED].astype(str).to_numpy()}).sort_values(ARRIVED, kind="stable")
    return table.groupby(ID, sort=False)[LABEL].last()


def review_labels(con) -> pd.Series:
    """ops.db 의 labels → block_id 별 검수 정답(0/1). 표가 없으면 LookupError."""
    if not has_table(con, "labels"):
        raise LookupError("운영 DB 에 labels 표가 없습니다. 검수 정답을 읽을 수 없습니다")
    query = f"SELECT block_id, {LABEL}, {ARRIVED} FROM labels ORDER BY rowid"
    return latest_label(pd.DataFrame([tuple(r) for r in con.execute(query)], columns=[ID, LABEL, ARRIVED]), "labels")


def read_decisions(path: Path | str) -> pd.Series:
    """판정 CSV(block_id, is_anomaly) → block_id 별 판정(0/1)."""
    path = Path(path)
    return any_anomaly(pd.read_csv(path, dtype={ID: str}), path.name)


def read_review(path: Path | str) -> pd.Series:
    """정답 CSV(block_id, label, 있으면 arrived_ts) → block_id 별 검수 정답(0/1)."""
    path = Path(path)
    return latest_label(pd.read_csv(path, dtype={ID: str, ARRIVED: str}), path.name)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="재학습 데이터 만들기 (학습 표, val 표)")
    ap.add_argument("--batch", type=int, required=True, help="드리프트가 감지된 배치 번호 (1 이상)")
    ap.add_argument("--decisions", help="champion 판정 CSV (block_id, is_anomaly). 없으면 운영 DB 의 predictions")
    ap.add_argument("--labels", help="검수 정답 CSV (block_id, label, 있으면 arrived_ts). 없으면 운영 DB 의 labels")
    ap.add_argument("--batches", help="배치 폴더 (기본 data/batches/)")
    ap.add_argument("--out", help="저장할 폴더 (기본 data/retrain/batch_NN/)")
    a = ap.parse_args(argv)
    decisions = read_decisions(a.decisions) if a.decisions else None
    review = read_review(a.labels) if a.labels else None
    if decisions is None or review is None:
        if not S.ops_db().exists():
            print(f"운영 DB 가 없습니다: {S.ops_db()} (--decisions 와 --labels 로 CSV 를 줄 수 있습니다)", file=sys.stderr)
            return 2
        con = connect(S.ops_db())
        try:
            decisions = champion_decisions(con) if decisions is None else decisions
            review = review_labels(con) if review is None else review
        finally:
            con.close()
    try:
        data = build(a.batch, decisions, review, folder=a.batches)
    except ReviewNotReady as e:
        print(e, file=sys.stderr)
        return 3
    s = data.summary
    print(f"저장: {save(data, a.out)}")
    print(f"학습 {s['learn']['blocks']:,}블록 (이상 {s['learn']['anomalies']:,}) = {s['learn_range']}")
    print(f"val {s['val']['blocks']:,}블록 (이상 {s['val']['anomalies']:,}) = {s['val_range']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
