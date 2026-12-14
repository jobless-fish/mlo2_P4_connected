"""송신기: 일차 파일의 블록을 한 건씩 /predict로 보내 "데이터가 계속 들어오는 상황"을 만든다.

사용 예 (저장소 루트에서)
    python streamer/send.py --day 5 --rate 10 --limit 2000 --api http://localhost:8000   # 시연 (약 200초)
    python streamer/send.py --file data/day_drift.csv --rate 20                          # 드리프트 시연

동작
  1. 일차 파일을 seq(원본 행 번호) 순서대로 읽는다. seq가 없으면 파일 순서 그대로.
  2. 정답(label)은 빼고 E1~E29만 /predict로 보낸다. --rate(초당 건수)에 맞춰 쉰다.
  3. 정답은 labels 표에 따로 넣는다. --label-delay 초만큼 늦게 넣어 "정답은 나중에 도착"을 흉내 낼 수 있다.
  4. API가 응답하지 않으면 1초, 2초, 4초 간격으로 3번 다시 시도하고, 그래도 안 되면 그 건을 건너뛰고 기록한다.
     송신기 자체는 멈추지 않는다.
  5. 끝나면 판정·이상·보류·거절·실패 건수와 응답시간(p50/p95)을 출력한다.
     - 보류(202): 미지 템플릿이 있어 API 가 판정을 미룸 → quarantine 에 기록됨. 재시도하지 않는다
     - 거절(422): 깨진 입력 → quarantine 에 기록됨. 다시 보내도 같으므로 재시도하지 않는다
     - 실패: API 가 응답하지 않음(재시도 후에도) → ③ 이 [실패] 알림

입력 파일 열: block_id(또는 BlockId), E1~E29, label(0/1 또는 Success/Fail), seq(선택)
  E1~E29 밖의 E 열(E30 등)이 있으면 0이 아닌 값만 같이 보낸다 (미지 템플릿 시연, dev/make_unknown_samples.py)
"""

import argparse
import collections
import logging
import re
import sys
import time
from pathlib import Path

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from api import db  # noqa: E402
from api.features import FEATURES  # noqa: E402

log = logging.getLogger("streamer")
RETRY_WAITS = (1, 2, 4)


def load_rows(path: Path, limit: int | None) -> pd.DataFrame:
    df = pd.read_csv(path)
    if "block_id" not in df.columns and "BlockId" in df.columns:
        df = df.rename(columns={"BlockId": "block_id"})
    if "label" not in df.columns and "Label" in df.columns:
        df = df.rename(columns={"Label": "label"})
    missing = [c for c in ["block_id", *FEATURES] if c not in df.columns]
    if missing:
        raise SystemExit(f"{path}에 필요한 열이 없습니다: {missing}")
    if "seq" in df.columns:
        df = df.sort_values("seq", kind="stable")
    if "label" in df.columns and df["label"].dtype == object:
        df["label"] = (df["label"].astype(str).str.lower() == "fail").astype(int)
    return df.head(limit) if limit else df


def extra_template_columns(df: pd.DataFrame) -> list[str]:
    """E1~E29 밖의 템플릿 열 (E30 등). 미지 템플릿 시연 파일에만 있다."""
    known = set(FEATURES)
    return [c for c in df.columns if re.fullmatch(r"E[1-9][0-9]*", str(c)) and c not in known]


def make_counts(rec: dict, extra: list[str]) -> dict:
    counts = {f: int(rec[f]) for f in FEATURES}
    for c in extra:  # 미지 템플릿은 0이 아닐 때만 보낸다
        if pd.notna(rec[c]) and int(rec[c]) != 0:
            counts[c] = int(rec[c])
    return counts


def post_with_retry(session: requests.Session, url: str, payload: dict, timeout: float):
    """(응답 JSON 또는 None, 걸린 ms 또는 None, 결과) 를 돌려준다.
    결과: "ok"(200 판정) · "held"(202 보류) · "rejected"(422 거절) · "failed"(재시도 후에도 응답 없음·5xx)."""
    for attempt, wait in enumerate((0, *RETRY_WAITS)):
        if wait:
            time.sleep(wait)
        start = time.perf_counter()
        try:
            r = session.post(url, json=payload, timeout=timeout)
            ms = (time.perf_counter() - start) * 1000
            if r.status_code == 200:
                return r.json(), ms, "ok"
            if r.status_code == 202:  # 미지 템플릿 → 보류. 다시 보내도 같다
                return r.json(), ms, "held"
            if r.status_code == 422:  # 깨진 입력 → 거절. 다시 보내도 같다
                log.warning("거절(422) %s: %s", payload.get("block_id"), r.text[:200])
                return None, ms, "rejected"
            log.warning("시도 %d: HTTP %s %s", attempt + 1, r.status_code, r.text[:200])
        except requests.RequestException as e:
            log.warning("시도 %d: %s", attempt + 1, e)
    return None, None, "failed"


def main() -> None:
    ap = argparse.ArgumentParser(description="일차 파일을 /predict로 1건씩 보낸다")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--day", type=int, help="일차 번호 (data/day_05.csv처럼 읽음)")
    src.add_argument("--file", type=Path, help="직접 지정할 파일 (예: data/day_drift.csv)")
    ap.add_argument("--data-dir", type=Path, default=Path("data"))
    ap.add_argument("--rate", type=float, default=20.0, help="초당 보낼 건수")
    ap.add_argument("--limit", type=int, default=None, help="앞에서부터 이 건수만 보냄")
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--timeout", type=float, default=3.0, help="요청 하나의 제한 시간(초)")
    ap.add_argument("--label-delay", type=float, default=0.0, help="정답을 이 초만큼 늦게 labels에 기록")
    ap.add_argument("--no-labels", action="store_true", help="정답을 기록하지 않음")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    path = args.file or args.data_dir / f"day_{args.day:02d}.csv"
    day = args.day if args.day is not None else None
    df = load_rows(path, args.limit)
    has_label = "label" in df.columns and not args.no_labels
    db.init_db()

    url = args.api.rstrip("/") + "/predict"
    session = requests.Session()
    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    pending = collections.deque()  # (기록할 시각, block_id, label)
    extra = extra_template_columns(df)
    if extra:
        log.info("미지 템플릿 열 %s 도 같이 보냅니다 (API 가 202 보류 예정)", extra)
    sent = anomalies = failed = held = rejected = 0
    latencies: list[float] = []
    failed_ids: list[str] = []
    next_at = time.perf_counter()
    log.info("%s에서 %d건을 초당 %.1f건으로 보냅니다 → %s", path, len(df), args.rate, url)

    for row in df.itertuples(index=False):
        rec = row._asdict()
        payload = {"block_id": str(rec["block_id"]), "day": day, "counts": make_counts(rec, extra)}
        if int(rec.get("broken") or 0):  # 깨진 입력 시연 열: 음수 값을 넣어 보낸다
            payload["counts"]["E1"] = -1
        res, ms, outcome = post_with_retry(session, url, payload, args.timeout)
        if outcome == "failed":
            failed += 1
            failed_ids.append(payload["block_id"])
        elif outcome == "held":
            held += 1
            latencies.append(ms)
        elif outcome == "rejected":
            rejected += 1
        else:
            sent += 1
            anomalies += int(res["is_anomaly"])
            latencies.append(ms)
        if has_label:
            pending.append((time.monotonic() + args.label_delay, payload["block_id"], int(rec["label"])))
        while pending and pending[0][0] <= time.monotonic():
            _, b, lab = pending.popleft()
            db.save_label(b, day, lab)
        done = sent + held + rejected + failed
        if done % 500 == 0:
            log.info("진행: %d건 (이상 %d, 보류 %d, 거절 %d, 실패 %d)", done, anomalies, held, rejected, failed)
        next_at += interval
        sleep = next_at - time.perf_counter()
        if sleep > 0:
            time.sleep(sleep)
        else:
            next_at = time.perf_counter()  # 밀렸으면 따라잡으려 몰아 보내지 않음

    while pending:  # 남은 정답은 마저 기록
        t, b, lab = pending.popleft()
        time.sleep(max(0.0, t - time.monotonic()))
        db.save_label(b, day, lab)

    lat = pd.Series(latencies) if latencies else pd.Series([float("nan")])
    print(f"\n판정 {sent}건 · 이상 판정 {anomalies} ({anomalies / max(sent, 1):.2%}) · "
          f"보류(미지 템플릿) {held} · 거절(깨진 입력) {rejected} · 실패 {failed}")
    print(f"응답시간 p50 {lat.quantile(0.5):.1f} ms · p95 {lat.quantile(0.95):.1f} ms (재시도 포함 왕복 기준)")
    if failed_ids:
        print("실패한 블록 (앞 10개):", ", ".join(failed_ids[:10]))


if __name__ == "__main__":
    main()
