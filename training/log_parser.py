"""원본 HDFS 로그 한 줄 → (시각, 블록 ID, 이벤트 번호). 로그 단위 조기 탐지 기획안 v2 「로그 한 줄 처리」.

템플릿 사전 (template_dict_v1)
- Loghub HDFS.log_templates.csv 의 29개 템플릿을 정규식으로 바꾼다: [*] → .*?, 나머지는 글자 그대로.
- 로그 본문(헤더 뒤 "컴포넌트: " 다음) 전체가 맞아야 한다(fullmatch). 파일 순서대로 첫 번째로 맞는 EventId.
- 하나도 안 맞으면 E_UNK. 사전 파일 해시가 버전 값이다 (모델 입력 열의 뜻을 정하므로 MLflow 에 함께 남긴다).

한 줄 형식:  081109 203518 143 INFO dfs.DataNode$DataXceiver: Receiving block blk_-16089... src: ... dest: ...
             yyMMdd HHmmss  pid 수준 컴포넌트: 본문

②의 /ingest 는 LogParser.load().parse_line(line) 을, ③의 initial_train 은 parse_train_logs / validate_parse 를 쓴다.

실행 (저장소 루트, 약 몇 분):
    python -m training.log_parser                 # train 블록 줄 파싱 → data/parsed/train_events.parquet + 검증
    python -m training.log_parser --limit 200000  # 앞 20만 줄만 (빠른 확인, 순서 검증은 건너뜀)
검증을 통과하지 못하면 종료 코드 1.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import re
import sys
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd

from training import config as C

log = logging.getLogger(__name__)

WILDCARD = "[*]"
BLOCK_ID_RE = re.compile(r"blk_-?\d+")
HEADER_RE = re.compile(r"^(\d{6}) (\d{6}) (\d+) (\S+) (\S+?): (.*)$")


@dataclass(frozen=True)
class ParsedLine:
    ts: int | None             # 로그 시각, 1970-01-01 기준 초 (원본에 시간대 정보가 없어 UTC 로 취급)
    block_id: str | None       # 본문의 첫 blk_ ID (없으면 None → raw_logs 에만 남기고 블록 상태는 갱신하지 않음)
    event_id: str              # E1 ~ E29 또는 E_UNK
    level: str | None
    component: str | None
    n_blocks: int = 1          # 한 줄에 서로 다른 blk_ ID 수 (원본 HDFS 에서는 항상 0 또는 1)
    n_matches: int = 1         # 맞은 템플릿 수 (check_ambiguous=True 일 때만 셈. 원본 HDFS 에서는 항상 1)


def _template_regex(template: str) -> str:
    return ".*?".join(re.escape(part) for part in template.split(WILDCARD))


def ts_seconds(yymmdd: str, hhmmss: str) -> int:
    """"081109", "203518" → 초. 20yy 로 읽는다."""
    days = date(2000 + int(yymmdd[:2]), int(yymmdd[2:4]), int(yymmdd[4:6])).toordinal() - date(1970, 1, 1).toordinal()
    return days * 86400 + int(hhmmss[:2]) * 3600 + int(hhmmss[2:4]) * 60 + int(hhmmss[4:6])


class LogParser:
    """템플릿 사전 하나 = 파서 하나. 사전 파일이 바뀌면 version 도 바뀐다."""

    def __init__(self, templates: list[tuple[str, str]], version: str):
        if not templates:
            raise ValueError("템플릿이 없습니다")
        self.templates = templates
        self.version = version
        self.patterns = {eid: _template_regex(t) for eid, t in templates}
        # 빠른 거르기: 템플릿의 글자 조각 중 가장 긴 것이 본문에 없으면 정규식을 돌리지 않는다
        self._compiled = [(eid, re.compile(self.patterns[eid], re.DOTALL),
                           max((p for p in t.split(WILDCARD)), key=len)) for eid, t in templates]

    @classmethod
    def load(cls, path: str | Path | None = None) -> "LogParser":
        path = Path(path or C.TEMPLATE_FILE)
        raw = path.read_bytes()
        df = pd.read_csv(path, dtype=str)
        missing = {"EventId", "EventTemplate"} - set(df.columns)
        if missing:
            raise ValueError(f"템플릿 파일에 열이 없습니다: {sorted(missing)} ({path})")
        templates = list(zip(df["EventId"], df["EventTemplate"]))
        return cls(templates, template_dict_version(raw))

    def regex_json(self) -> str:
        """MLflow 아티팩트 regex.json 내용 (기획안 「MLflow 기록 항목」)."""
        return json.dumps({"name": C.TEMPLATE_DICT_NAME, "version": self.version, "match": "fullmatch, 첫 번째",
                           "unknown": C.UNKNOWN_EVENT, "patterns": self.patterns}, ensure_ascii=False, indent=2)

    def match(self, content: str, check_ambiguous: bool = False) -> tuple[str, int]:
        """본문 → (EventId, 맞은 템플릿 수). 맞는 게 없으면 (E_UNK, 0)."""
        first, count = C.UNKNOWN_EVENT, 0
        for eid, rx, piece in self._compiled:
            if piece in content and rx.fullmatch(content):
                if count == 0:
                    first = eid
                count += 1
                if not check_ambiguous:
                    break
        return first, count

    def parse_line(self, line: str, check_ambiguous: bool = False) -> ParsedLine:
        line = line.rstrip("\r\n")
        m = HEADER_RE.match(line)
        if m:
            ts, level, component, content = ts_seconds(m.group(1), m.group(2)), m.group(4), m.group(5), m.group(6)
        else:   # 헤더가 깨진 줄: 시각은 모르고, 줄 전체를 본문으로 본다
            ts, level, component, content = None, None, None, line
        blocks = list(dict.fromkeys(BLOCK_ID_RE.findall(content)))
        event_id, n_matches = self.match(content, check_ambiguous)
        return ParsedLine(ts, blocks[0] if blocks else None, event_id, level, component,
                          n_blocks=len(blocks), n_matches=n_matches)


def template_dict_version(raw: bytes) -> str:
    """사전 파일 해시 (sha256 앞 16자리). 줄바꿈 차이(CRLF/LF)는 같은 사전으로 본다."""
    return hashlib.sha256(raw.replace(b"\r\n", b"\n")).hexdigest()[:16]


def read_train_block_ids(path: str | Path = C.TRAIN_FILE) -> list[str]:
    """학습 블록 ID (원본 행 순서). 분할 파일은 원본 열(BlockId) 그대로다."""
    df = pd.read_csv(path, usecols=lambda c: c in (C.RAW_ID_COLUMN, C.ID_COLUMN))
    col = C.RAW_ID_COLUMN if C.RAW_ID_COLUMN in df else C.ID_COLUMN
    return df[col].astype(str).tolist()


# ---------------------------------------------------------------------------
# initial_train 의 parse_logs · validate_parse
# ---------------------------------------------------------------------------
EVENT_COLUMNS = ["line_no", "ts", "block_id", "event_id", "level", "component"]


def parse_train_logs(log_path: str | Path = C.RAW_LOG_PATH, block_ids=None, parser: LogParser | None = None,
                     limit: int | None = None) -> tuple[pd.DataFrame, dict]:
    """원본 로그에서 train 블록의 줄만 골라 파싱한다. 줄 번호가 아니라 블록 ID 로 고른다
    (test 블록 줄이 train 블록 줄 사이에 섞여 있다).

    반환: (줄별 표 EVENT_COLUMNS, 집계). 집계의 multi_match·multi_block·unknown 은 검증에 쓴다.
    """
    parser = parser or LogParser.load()
    wanted = set(block_ids if block_ids is not None else read_train_block_ids())
    rows: list[tuple] = []
    stats = {"lines_read": 0, "lines_no_block": 0, "lines_bad_header": 0, "lines_selected": 0,
             "unknown": 0, "multi_match": 0, "multi_block": 0}
    started = time.time()
    with open(log_path, encoding="utf-8", errors="replace") as f:
        for line_no, line in enumerate(f, start=1):
            if limit is not None and line_no > limit:
                break
            stats["lines_read"] += 1
            found = BLOCK_ID_RE.search(line)
            if not found:
                stats["lines_no_block"] += 1
                continue
            if found.group(0) not in wanted:
                # 다른 blk_ 가 같은 줄에 있을 수도 있으니 한 번 더 확인
                if not any(b in wanted for b in BLOCK_ID_RE.findall(line)):
                    continue
            p = parser.parse_line(line, check_ambiguous=True)
            stats["lines_selected"] += 1
            stats["unknown"] += p.event_id == C.UNKNOWN_EVENT
            stats["multi_match"] += p.n_matches > 1
            stats["multi_block"] += p.n_blocks > 1
            stats["lines_bad_header"] += p.ts is None
            rows.append((line_no, p.ts, p.block_id, p.event_id, p.level, p.component))
            if stats["lines_selected"] % 500_000 == 0:
                log.info("파싱 %d줄 선택 (읽은 줄 %d, %.0f초)", stats["lines_selected"], line_no, time.time() - started)
    events = pd.DataFrame(rows, columns=EVENT_COLUMNS)
    events = events.astype({"line_no": "int64", "ts": "Int64"})
    stats.update({"blocks_wanted": len(wanted), "blocks_found": int(events["block_id"].nunique()),
                  "template_dict_version": parser.version, "seconds": round(time.time() - started, 1)})
    return events, stats


def _trace_sequences(traces_path: str | Path, block_ids: set[str] | None = None) -> dict[str, list[str]]:
    tr = pd.read_csv(traces_path, usecols=[C.RAW_ID_COLUMN, "Features"])
    if block_ids is not None:
        tr = tr[tr[C.RAW_ID_COLUMN].isin(block_ids)]
    return {b: [e.strip() for e in f.strip("[]").split(",") if e.strip()]
            for b, f in zip(tr[C.RAW_ID_COLUMN], tr["Features"])}


def validate_parse(events: pd.DataFrame, stats: dict, traces_path: str | Path = C.TRACES_TRAIN_FILE,
                   check_order: bool = True, max_examples: int = 5) -> dict:
    """기획안 validate_parse: E_UNK 0건, 두 템플릿에 동시에 맞는 줄 0건, 한 줄 여러 블록 0건,
    블록별 이벤트 순서가 traces_split/train.csv 와 100% 일치. 하나라도 어긋나면 passed=False."""
    checks = {
        "unknown_zero": stats["unknown"] == 0,
        "multi_match_zero": stats["multi_match"] == 0,
        "multi_block_zero": stats["multi_block"] == 0,
        "bad_header_zero": stats["lines_bad_header"] == 0,
    }
    result: dict = {"checks": checks, "stats": stats}
    if check_order:
        seqs = _trace_sequences(traces_path)
        parsed = events.sort_values("line_no", kind="stable").groupby("block_id", sort=False)["event_id"].agg(list)
        missing = [b for b in seqs if b not in parsed.index]
        extra = [b for b in parsed.index if b not in seqs]
        mismatched = [b for b in parsed.index if b in seqs and parsed[b] != seqs[b]]
        checks["all_blocks_found"] = not missing
        checks["no_extra_blocks"] = not extra
        checks["order_match_100"] = not mismatched
        result["order"] = {"blocks_expected": len(seqs), "blocks_parsed": int(len(parsed)),
                           "missing": len(missing), "extra": len(extra), "mismatched": len(mismatched),
                           "examples_missing": missing[:max_examples], "examples_mismatched": [
                               {"block_id": b, "parsed": parsed[b][:30], "traces": seqs[b][:30]}
                               for b in mismatched[:max_examples]]}
    result["passed"] = all(checks.values())
    return result


def save_events(events: pd.DataFrame, summary: dict, out_file: Path = C.TRAIN_EVENTS_FILE,
                summary_file: Path = C.PARSE_SUMMARY_FILE) -> None:
    out_file.parent.mkdir(parents=True, exist_ok=True)
    events.to_parquet(out_file, index=False)
    summary_file.write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--log", default=str(C.RAW_LOG_PATH), help="원본 HDFS.log")
    p.add_argument("--templates", default=str(C.TEMPLATE_FILE))
    p.add_argument("--train", default=str(C.TRAIN_FILE), help="train 블록 목록 (BlockId 열)")
    p.add_argument("--traces", default=str(C.TRACES_TRAIN_FILE), help="순서 검증 기준")
    p.add_argument("--out", default=str(C.TRAIN_EVENTS_FILE))
    p.add_argument("--limit", type=int, default=None, help="앞 N줄만 (순서 검증 생략)")
    args = p.parse_args(argv)

    parser = LogParser.load(args.templates)
    events, stats = parse_train_logs(args.log, read_train_block_ids(args.train), parser, args.limit)
    result = validate_parse(events, stats, args.traces, check_order=args.limit is None)
    result["template_dict"] = {"name": C.TEMPLATE_DICT_NAME, "version": parser.version, "file": args.templates}
    out = Path(args.out)
    save_events(events, result, out, out.with_name(C.PARSE_SUMMARY_FILE.name))
    print(json.dumps({k: result[k] for k in ("passed", "checks")} | {"order": result.get("order", {}),
                     "stats": stats}, ensure_ascii=False, indent=2, default=str))
    log.info("저장: %s (%d줄)", out, len(events))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sys.exit(main())
