"""블록 구분: 이벤트 순서(Features)를 블록별 값 표로 바꾼다. Evidently·DB·MLflow 를 쓰지 않는다.

입력은 Event_traces 형태의 CSV 이고 BlockId 와 Features("[E5,E22,…]") 만 읽는다. Label·Type 은 읽지 않는다.

블록별 값 표(block_table)의 열
  E1 …           블록 하나에 그 이벤트가 나온 횟수 (확정 패턴 10종을 뺀 19종)
  쓰기 멈춤      이벤트 종류가 E22·E5 뿐
  복제·여분 삭제 E25·E18·E16·E6 중 하나라도 있음, 또는 E21 이 4번 이상, 또는 E21 이 E23 보다 먼저 (E23 없음 포함)
  삭제 오류      E20 있음
  삭제 뒤 저장   E28 있음
  흐름 전체      위 네 묶음의 조합. 겹친 묶음은 " + " 로 잇고, 모두 없으면 "정상 흐름"
  처음 보는 흐름 읽기(E2·E3·E4)를 뺀 이벤트 종류 조합이 기준 블록에 없음
묶음 열은 0/1 이고 한 블록이 여러 묶음에 들어갈 수 있다. 확정 패턴이 있는 블록은 모델이 판정하지 않으므로 표에서 뺀다.

이벤트 횟수 표(event_counts)는 E1~E29 전부의 횟수이고 모델 입력과 같은 열이다. 재학습 표를 만들 때 쓴다 (monitoring.retrain_data).
"""
from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

import pandas as pd

from monitoring import settings as S
from monitoring.common import require_columns

_TRACE = re.compile(r"\[\s*E\d+(\s*,\s*E\d+)*\s*\]")


def read_traces(path: Path | str) -> pd.DataFrame:
    """BlockId, Features 두 열을 읽는다. 열이 없거나 Features 를 해석할 수 없으면 ValueError."""
    path = Path(path)
    needed = [S.RAW_BLOCK, S.RAW_TRACE]
    require_columns(pd.read_csv(path, nrows=0).columns, needed, path.name,
                    "이벤트 횟수(E1~E29)만 있는 예전 형식은 이벤트 순서를 알 수 없어 검사할 수 없습니다. "
                    "Event_traces 형태의 파일이 필요합니다")
    return pd.read_csv(path, usecols=needed, dtype=str)


def parse_events(traces: pd.DataFrame) -> pd.Series:
    """Features 글자열 → 이벤트 이름 목록. 비었거나 형식이 다른 행이 있으면 ValueError."""
    text = traces[S.RAW_TRACE]
    bad = ~text.fillna("").astype(str).str.strip().str.fullmatch(_TRACE)
    if bad.any():
        raise ValueError(f"Features 를 해석할 수 없는 블록이 {int(bad.sum())}개 있습니다 "
                         f"(예: {traces.loc[bad, S.RAW_BLOCK].iloc[0]})")
    return text.map(lambda s: [e.strip() for e in s.strip()[1:-1].split(",")])


def exclude_confirmed(events: pd.Series) -> pd.Series:
    """확정 패턴 이벤트가 하나라도 있는 블록을 뺀다."""
    confirmed = set(S.CONFIRMED_EVENTS)
    return events[events.map(confirmed.isdisjoint).astype(bool)]


def flow_flags(ev: list[str]) -> dict[str, int]:
    """블록 하나의 네 묶음 해당 여부 {'쓰기 멈춤': 0/1, …}."""
    kinds = set(ev)
    first, second = S.ORDER_FIRST_EVENT, S.ORDER_SECOND_EVENT
    in_order = first in kinds and (second not in kinds or ev.index(first) < ev.index(second))
    repeated = ev.count(S.REPEAT_EVENT) >= S.REPEAT_COUNT
    return {
        S.FLOW_STALL: int(bool(kinds) and kinds <= set(S.STALL_EVENTS)),
        S.FLOW_REPLICA: int(bool(kinds & set(S.REPLICA_EVENTS)) or repeated or in_order),
        S.FLOW_DELETE_ERROR: int(S.DELETE_ERROR_EVENT in kinds),
        S.FLOW_STORE_AFTER_DELETE: int(S.STORE_AFTER_DELETE_EVENT in kinds),
    }


def combination(ev: list[str]) -> str:
    """읽기를 뺀 이벤트 종류 조합. 예: 'E11 E22 E5'."""
    return " ".join(sorted(set(ev) - set(S.READ_EVENTS)))


def _count_table(counts: pd.Series, names: list[str]) -> pd.DataFrame:
    """블록별 Counter → names 이벤트의 횟수 표."""
    return pd.DataFrame({e: counts.map(lambda c, e=e: c[e]) for e in names}, index=counts.index)


def event_counts(events: pd.Series) -> pd.DataFrame:
    """블록별 이벤트 횟수 표 (E1~E29 전부). 목록에 없는 이벤트가 있으면 ValueError (빼고 세지 않는다)."""
    counts = events.map(Counter)
    unknown = ~counts.map(set(S.FEATURES).issuperset).astype(bool)
    if unknown.any():
        raise ValueError(f"E1~E29 에 없는 이벤트가 있는 블록이 {int(unknown.sum())}개 있습니다 "
                         f"(예: {sorted(set(counts[unknown].iloc[0]) - set(S.FEATURES))})")
    return _count_table(counts, S.FEATURES).astype("int64")


def block_table(events: pd.Series, known: set[str] | None = None) -> pd.DataFrame:
    """블록별 값 표. known 은 기준 블록에 있던 조합이고, None 이면 이 블록들이 기준이다(처음 보는 흐름이 모두 0)."""
    if events.empty:
        raise ValueError("확정 패턴을 빼고 나니 비교할 블록이 없습니다")
    table = _count_table(events.map(Counter), S.EVENT_ITEMS)
    flags = pd.DataFrame(events.map(flow_flags).tolist(), index=events.index)[S.FLOW_GROUPS]
    table[S.FLOW_GROUPS] = flags
    table[S.FLOW_ALL] = [" + ".join(g for g, v in zip(S.FLOW_GROUPS, row) if v) or S.FLOW_NORMAL
                         for row in flags.itertuples(index=False)]
    table[S.FLOW_NEW] = 0 if known is None else (~events.map(combination).isin(known)).astype(int)
    return table.reset_index(drop=True)
