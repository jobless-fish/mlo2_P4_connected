"""즉시 경보 규칙: 학습 구간에서 이상 블록에만 나오고 정상 블록에는 한 번도 안 나온 이벤트.
로그 단위 조기 탐지 기획안 「로그 한 줄 처리와 규칙·모델 역할 분담」, ① 작업 2번.

- 추출 범위는 train 의 학습 구간(앞 96,000블록, features.time_split)뿐이다. 검증 24,000블록은 쓰지 않는다
  (검증 점수가 규칙 때문에 부풀지 않게). 검증 구간 수치는 참고용으로만 rules.json 에 함께 적는다.
- 결과는 rules.json 하나. 학습할 때 MLflow 아티팩트로 올리고, ② API 는 champion 버전의 rules.json 을 읽는다.
- 이벤트가 규칙 목록에 있으면 모델을 거치지 않고 바로 경보한다 (RuleSet.match).

실행 (저장소 루트, 몇 초):
    python -m training.rules                  # data/occurrence_split/train.csv → data/rules/rules.json
    python -m training.rules --out <경로>
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sys
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from training import config as C
from training.features import FEATURES, load_split, time_split

log = logging.getLogger(__name__)

RULES_FORMAT = 1
# 기획안 v2·v3 가 train 120,000블록 전체로 뽑아 적은 목록. 결과와 다르면 실행 출력·rules.json 에 차이를 남긴다
PLAN_EVENTS = ("E7", "E8", "E10", "E12", "E13", "E14", "E15", "E17", "E19", "E24", "E27", "E29")


def _block_counts(df: pd.DataFrame) -> pd.DataFrame:
    """이벤트별 (이상 블록 수, 정상 블록 수). 블록 수 = 그 이벤트가 1번 이상 나온 블록 개수."""
    present = df[FEATURES] > 0
    anomaly = df[C.LABEL_COLUMN].astype(bool)
    return pd.DataFrame({"anomaly_blocks": present[anomaly].sum(), "normal_blocks": present[~anomaly].sum()})


def extract_rules(learn: pd.DataFrame, min_anomaly_blocks: int = 1) -> list[str]:
    """정상 블록 0개, 이상 블록 min_anomaly_blocks 개 이상인 이벤트 (E 번호 순)."""
    if learn.empty:
        raise ValueError("학습 구간이 비어 있습니다")
    if learn[C.LABEL_COLUMN].isna().any():
        raise ValueError("정답이 빈 블록이 있습니다")
    counts = _block_counts(learn)
    picked = counts[(counts["normal_blocks"] == 0) & (counts["anomaly_blocks"] >= min_anomaly_blocks)]
    return [e for e in FEATURES if e in picked.index]


def rules_hash(events) -> str:
    return hashlib.sha256(",".join(sorted(events, key=lambda e: int(e[1:]))).encode()).hexdigest()[:16]


def build_rules(train: pd.DataFrame, min_anomaly_blocks: int = 1, source: str | None = None) -> dict:
    """train(팀 열, seq 순) → rules.json 내용. 학습/검증은 features.time_split 과 같은 경계."""
    learn, valid = time_split(train)
    events = extract_rules(learn, min_anomaly_blocks)
    lc, vc = _block_counts(learn), _block_counts(valid)
    seq = C.SEQ_COLUMN
    return {
        "format": RULES_FORMAT,
        "events": events,
        "rules_hash": rules_hash(events),
        "criterion": f"학습 구간에서 정상 블록 0개, 이상 블록 {min_anomaly_blocks}개 이상",
        "source": {
            "file": source,
            "learn_blocks": int(len(learn)),
            "learn_seq_range": [int(learn[seq].iloc[0]), int(learn[seq].iloc[-1])] if seq in learn else None,
            "learn_anomaly_blocks": int(learn[C.LABEL_COLUMN].sum()),
            "valid_blocks_not_used": int(len(valid)),
        },
        # 참고: 이벤트별 블록 수. 검증 구간 값은 추출에 쓰지 않았고, 규칙이 검증 정상 블록에 나오면 오경보가 된다
        "per_event": {e: {"learn_anomaly_blocks": int(lc.at[e, "anomaly_blocks"]),
                          "valid_anomaly_blocks": int(vc.at[e, "anomaly_blocks"]),
                          "valid_normal_blocks": int(vc.at[e, "normal_blocks"])} for e in events},
        "plan_diff": {"plan_events": list(PLAN_EVENTS),
                      "missing_from_plan": [e for e in PLAN_EVENTS if e not in events],
                      "added_vs_plan": [e for e in events if e not in PLAN_EVENTS],
                      "missing_detail": {e: {"learn_anomaly_blocks": int(lc.at[e, "anomaly_blocks"]),
                                             "learn_normal_blocks": int(lc.at[e, "normal_blocks"]),
                                             "valid_anomaly_blocks": int(vc.at[e, "anomaly_blocks"]),
                                             "valid_normal_blocks": int(vc.at[e, "normal_blocks"])}
                                         for e in PLAN_EVENTS if e not in events}},
    }


def save_rules(rules: dict, path: str | Path = C.RULES_FILE) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rules, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


@dataclass(frozen=True)
class RuleSet:
    """API·평가가 쓰는 규칙 목록. match(event_id) 가 True 면 즉시 경보."""
    events: frozenset[str]
    rules_hash: str

    @classmethod
    def from_dict(cls, data: dict) -> "RuleSet":
        if data.get("format") != RULES_FORMAT:
            raise ValueError(f"rules.json 형식이 다릅니다: {data.get('format')} (기대 {RULES_FORMAT})")
        events = data.get("events")
        if not isinstance(events, list) or not all(isinstance(e, str) and e in FEATURES for e in events):
            raise ValueError(f"rules.json events 가 E1~E29 목록이 아닙니다: {events}")
        if rules_hash(events) != data.get("rules_hash"):
            raise ValueError("rules.json events 와 rules_hash 가 맞지 않습니다")
        return cls(frozenset(events), data["rules_hash"])

    @classmethod
    def load(cls, path: str | Path = C.RULES_FILE) -> "RuleSet":
        return cls.from_dict(json.loads(Path(path).read_text(encoding="utf-8")))

    def match(self, event_id: str) -> bool:
        return event_id in self.events

    def reason(self, event_id: str) -> str:
        """predictions.reason 에 남길 값 (예: rule:E7)."""
        return f"rule:{event_id}"


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--train", default=str(C.TRAIN_FILE))
    p.add_argument("--out", default=str(C.RULES_FILE))
    p.add_argument("--min-anomaly-blocks", type=int, default=1)
    args = p.parse_args(argv)

    train = Path(args.train).resolve()
    try:    # MLflow 아티팩트에 개인 PC 경로가 남지 않게 저장소 기준 상대 경로로
        source = train.relative_to(C.PROJECT_DIR.resolve()).as_posix()
    except ValueError:
        source = train.name
    rules = build_rules(load_split(train), args.min_anomaly_blocks, source=source)
    out = save_rules(rules, args.out)
    diff = rules["plan_diff"]
    print(json.dumps({"events": rules["events"], "n_events": len(rules["events"]), "rules_hash": rules["rules_hash"],
                      "source": rules["source"], "missing_from_plan": diff["missing_from_plan"],
                      "added_vs_plan": diff["added_vs_plan"], "missing_detail": diff["missing_detail"]},
                     ensure_ascii=False, indent=2))
    if diff["missing_from_plan"] or diff["added_vs_plan"]:
        log.warning("기획안 12종과 다릅니다. 팀에 알리세요: 빠짐 %s, 추가 %s",
                    diff["missing_from_plan"], diff["added_vs_plan"])
    log.info("저장: %s", out)
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.exit(main())
