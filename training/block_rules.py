"""블록 종료·무로그 규칙 (기획안 「블록 종료 기준」, ① 작업 4번). API·monitor_dag·평가가 같은 함수를 쓴다.

블록이 끝났다는 로그는 없으므로, 블록이 어느 단계까지 왔는지(E26·E21 누적 개수)와 마지막 로그 뒤 무로그 시간으로 정한다.

| 단계 (block_state 개수)        | 규칙                                         | 결과            |
| 쓰기 미완료: E26 < 3          | WRITE_SILENCE_SEC(600초) 무로그              | 이상 경보 + 닫기 |
| 쓰기 완료 ~ 삭제 전            | IDLE_CLOSE_SEC(24시간) 무로그                 | 정리용 닫기      |
| 삭제 완료: E21 >= 3            | BLOCK_CLOSE_SEC(1,800초) 무로그               | 닫기            |

시계는 로그 ts 다. now_ts = 지금까지 받은 로그 중 가장 늦은 ts (피드가 멈추면 시계도 멈춰 무로그 경보가 쏟아지지 않는다).
값은 설정(config)이라 재학습으로 바뀌지 않는다. 학습할 때 MLflow 에 block_rules_params() 를 함께 남긴다.

    decide(counts, last_ts, now_ts)            # monitor_dag: 열린 블록 한 행 → None 또는 BlockDecision
    close_point(event_ids, ts)                  # 평가: 블록의 줄 순서 전체 → 몇 번째 줄 뒤에 닫히는지
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Mapping, Sequence

from training import config as C

STAGE_WRITING = "writing"       # 쓰기 미완료
STAGE_STORED = "stored"         # 쓰기 완료, 삭제 전
STAGE_DELETED = "deleted"       # 삭제 완료

REASON_SILENCE = "silence"      # Type 3 무로그 → 이상 (predictions.reason 값)
REASON_AFTER_DELETE = "after_delete"
REASON_IDLE = "idle"
REASON_END_OF_STREAM = "end_of_stream"   # 평가·재생이 끝나 남은 블록을 닫음 (운영에는 없음)


@dataclass(frozen=True)
class BlockRules:
    write_silence_sec: int = C.WRITE_SILENCE_SEC
    after_delete_sec: int = C.BLOCK_CLOSE_SEC
    idle_close_sec: int = C.IDLE_CLOSE_SEC
    write_done_event: str = C.WRITE_DONE_EVENT
    write_done_count: int = C.WRITE_DONE_COUNT
    delete_done_event: str = C.DELETE_DONE_EVENT
    delete_done_count: int = C.DELETE_DONE_COUNT

    def stage(self, counts: Mapping[str, int]) -> str:
        if int(counts.get(self.delete_done_event, 0) or 0) >= self.delete_done_count:
            return STAGE_DELETED
        if int(counts.get(self.write_done_event, 0) or 0) >= self.write_done_count:
            return STAGE_STORED
        return STAGE_WRITING

    def limit_sec(self, stage: str) -> int:
        return {STAGE_WRITING: self.write_silence_sec, STAGE_STORED: self.idle_close_sec,
                STAGE_DELETED: self.after_delete_sec}[stage]


DEFAULT_RULES = BlockRules()


@dataclass(frozen=True)
class BlockDecision:
    close: bool
    alert: bool          # True 면 무로그 이상 경보 (reason=silence)
    reason: str
    stage: str
    silent_sec: int
    close_ts: int        # 규칙이 채워진 시각 = 마지막 로그 ts + 한도


def decide(counts: Mapping[str, int], last_ts: int, now_ts: int,
           rules: BlockRules = DEFAULT_RULES) -> BlockDecision | None:
    """열린 블록 하나 → 닫을지. 아직 아니면 None. now_ts 는 받은 로그 중 가장 늦은 ts."""
    if last_ts is None or now_ts is None:
        raise ValueError("last_ts·now_ts 가 비어 있습니다 (빈 시각을 0 으로 바꾸지 않습니다)")
    stage = rules.stage(counts)
    silent = int(now_ts) - int(last_ts)
    limit = rules.limit_sec(stage)
    if silent < limit:
        return None
    reason = {STAGE_WRITING: REASON_SILENCE, STAGE_STORED: REASON_IDLE, STAGE_DELETED: REASON_AFTER_DELETE}[stage]
    return BlockDecision(True, stage == STAGE_WRITING, reason, stage, silent, int(last_ts) + limit)


@dataclass(frozen=True)
class ClosePoint:
    index: int           # 이 줄(0부터)까지가 블록. 그 뒤 줄은 닫힌 뒤 도착한 줄
    reason: str
    stage: str
    close_ts: int | None # end_of_stream 이면 None
    late_lines: int      # 닫힌 뒤 도착한 줄 수 (운영이면 같은 ID 로 새 블록이 열림)


def close_point(event_ids: Sequence[str], ts: Sequence[int], rules: BlockRules = DEFAULT_RULES,
                end_of_stream: bool = True) -> ClosePoint | None:
    """한 블록의 줄 순서 → 어디서 닫히는지. 연속 두 줄 사이 공백이 그 단계의 한도 이상이면 앞 줄 뒤에 닫힌다.

    전체 로그 재생에서는 다른 블록 로그가 계속 와서 시계가 쉬지 않으므로(원본 연속 줄 공백 최대 19초)
    블록 자신의 공백으로 판단해도 운영과 같다 (감시 주기만큼의 차이는 무시).
    마지막 줄 뒤: end_of_stream=True 면 시간이 계속 흐른다고 보고 그 단계 규칙으로 닫는다.
    False 면 reason=end_of_stream, close_ts=None 으로 닫는다 (재생이 끝나 판단할 수 없음).
    """
    if len(event_ids) != len(ts):
        raise ValueError("event_ids 와 ts 길이가 다릅니다")
    if not len(event_ids):
        return None
    counts: dict[str, int] = {}
    n = len(event_ids)
    for i, (e, t) in enumerate(zip(event_ids, ts)):
        counts[e] = counts.get(e, 0) + 1
        stage = rules.stage(counts)
        limit = rules.limit_sec(stage)
        if i + 1 < n:
            if int(ts[i + 1]) - int(t) >= limit:
                reason = decide(counts, t, int(t) + limit, rules).reason
                return ClosePoint(i, reason, stage, int(t) + limit, n - i - 1)
        else:
            if end_of_stream:
                reason = decide(counts, t, int(t) + limit, rules).reason
                return ClosePoint(i, reason, stage, int(t) + limit, 0)
            return ClosePoint(i, REASON_END_OF_STREAM, stage, None, 0)
    raise AssertionError("도달하지 않음")


def block_rules_params(rules: BlockRules = DEFAULT_RULES) -> dict:
    """MLflow 파라미터로 남길 값 (block_close_sec 등)."""
    d = asdict(rules)
    return {C.PARAM_BLOCK_CLOSE_SEC: d.pop("after_delete_sec"), **{f"block_{k}": v for k, v in d.items()}}
