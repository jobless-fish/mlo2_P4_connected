"""오류 사례 표 (기획안 「오류 사례 분석 계획」, ① 작업 8번).

검증 재생 결과(StreamReplay.block_results)에서
    미탐: 이상 Type 별 최대 max_per 건
    오탐: 경보 근거(모델·무로그·규칙)별 최대 max_per 건
을 고른다. 같은 묶음 안에서는 자주 나온 개수 조합(블록이 닫힐 때의 E1~E29)부터 고른다.
사례마다 정답·Type, 이벤트 순서, 판정 시점 입력, 확률, 판정, 원인 추정, 운영 영향을 적는다.
원인 추정은 규칙으로 붙인 초안이다. 발표 전에 사람이 확인해 고친다.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from training import config as C
from training.features import FEATURES
from training.stream_eval import REASON_RULE, REASON_SILENCE, StreamReplay

COLUMNS = ["kind", "group", "block_id", "label", "type", "combo_blocks", "events", "decision",
           "decision_n_events", "decision_elapsed_sec", "decision_counts", "prob", "threshold",
           "close_reason", "cause", "impact"]


def _counts_text(row: pd.Series) -> str:
    return " ".join(f"{e}:{int(row[e])}" for e in FEATURES if row[e])


def _decision_row(replay: StreamReplay, block: str, n_events) -> pd.Series:
    r = replay.rows[replay.rows[C.ID_COLUMN] == block]
    if n_events is not None and not pd.isna(n_events):
        r = r[r[C.N_EVENTS_COLUMN] <= int(n_events)]
    return r.iloc[-1]


def build_error_cases(replay: StreamReplay, b: pd.DataFrame, proba: np.ndarray, threshold: float | None,
                      learn_normal_combos: set[tuple] | None = None, max_per: int = 3) -> pd.DataFrame:
    """b = replay.block_results(proba, threshold). learn_normal_combos: 학습 구간 정상 블록의 완성 개수 조합."""
    y = b[C.LABEL_COLUMN].astype(bool)
    a = b["alert"].astype(bool)
    last = replay.rows.groupby(C.ID_COLUMN, sort=False).tail(1).set_index(C.ID_COLUMN)
    combo = last[FEATURES].apply(tuple, axis=1)
    combo_size = combo.map(combo.value_counts())
    seqs = replay.rows.groupby(C.ID_COLUMN, sort=False)["event_id"].agg(list)
    prob_by_row = pd.Series(proba, index=replay.rows.index)

    picks = []
    fn = b[y & ~a].assign(group=lambda d: d.get("type", pd.Series(index=d.index, dtype=object)).astype("string"))
    fp = b[~y & a].assign(group=lambda d: d["alert_reason"])
    for kind, frame in (("미탐", fn), ("오탐", fp)):
        frame = frame.assign(combo_blocks=combo_size.reindex(frame.index))
        for group, g in frame.groupby("group", dropna=False, sort=False):
            for block in g.sort_values("combo_blocks", ascending=False).index[:max_per]:
                picks.append((kind, group, block))

    out = []
    for kind, group, block in picks:
        row = b.loc[block]
        n = row["alert_n_events"] if kind == "오탐" else None
        d = _decision_row(replay, block, n)
        p = float(prob_by_row.loc[d.name]) if kind == "오탐" else float(row["max_prob"])
        seq = seqs[block]
        out.append({
            "kind": kind, "group": "" if pd.isna(group) else str(group), "block_id": block,
            "label": int(row[C.LABEL_COLUMN]), "type": row.get("type"),
            "combo_blocks": int(combo_size.get(block, 0)),
            "events": " ".join(seq[:40]) + (" …" if len(seq) > 40 else ""),
            "decision": row["alert_reason"] if kind == "오탐" else "경보 없음",
            "decision_n_events": int(d[C.N_EVENTS_COLUMN]), "decision_elapsed_sec": int(d[C.ELAPSED_COLUMN]),
            "decision_counts": _counts_text(d), "prob": round(p, 4), "threshold": threshold,
            "close_reason": row["close_reason"],
            "cause": _cause(kind, row, p, threshold, combo.get(block), learn_normal_combos),
            "impact": ("이상 블록을 운영자가 모름: 복제 부족이 이어지면 데이터 손실 위험" if kind == "미탐"
                       else "정상 블록 확인에 운영자 시간 사용, 쌓이면 경보 피로"),
        })
    return pd.DataFrame(out, columns=COLUMNS)


def _cause(kind, row, p, threshold, combo, learn_normal_combos) -> str:
    if kind == "오탐":
        if row["alert_reason"] == REASON_SILENCE:
            return f"종료 규칙: 쓰기 중 {C.WRITE_SILENCE_SEC}초 넘게 로그가 없던 정상 블록"
        if row["alert_reason"] == REASON_RULE:
            return f"규칙: 학습 구간에서 이상 전용이던 {row.get('alert_event')} 가 정상 블록에 나옴"
        return f"피처·임계값: 판정 시점 확률 {p:.2f} >= {threshold}"
    if threshold is not None and p >= threshold / 2:
        return f"임계값: 확률 최대 {p:.2f} < {threshold}"
    if learn_normal_combos and combo in learn_normal_combos:
        return "피처: 같은 E1~E29 개수 조합이 학습 정상 블록에도 있음 (개수만으로 구분 불가)"
    if row["close_reason"] != "after_delete":
        return f"종료 규칙: {row['close_reason']} 로 닫힘 (삭제 단계 신호 전에 끝났을 수 있음)"
    return "데이터: 학습 구간에 드문 조합 (모델이 이상으로 보지 못함)"


def learn_normal_combo_set(train: pd.DataFrame) -> set[tuple]:
    """학습 구간(time_split 앞쪽) 정상 블록의 완성 개수 조합."""
    from training.features import time_split
    learn, _ = time_split(train)
    normal = learn[learn[C.LABEL_COLUMN] == 0]
    return set(normal[FEATURES].astype(int).apply(tuple, axis=1))

