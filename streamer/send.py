"""송신기: 배치 파일의 블록을 API 로 보내 "데이터가 계속 들어오는 상황"을 만든다.

사용 예 (저장소 루트에서)
    python streamer/send.py --batch 1                                    # 배치 1 전체를 1,000건씩 묶어 빠르게
    python streamer/send.py --batch 1 --single --rate 10 --limit 2000    # 한 건씩 천천히 (시연, 약 200초)
    python streamer/send.py --file data/unknown_samples.csv --rate 20    # 샘플 파일 (배치에 속하지 않음)

동작
  1. --batch N 은 data/batches/batch_NN.csv 와 정답 파일을, --file 은 그 파일을 순서대로 읽는다. 배치 번호는 batch 칸에 남는다.
     --file 로 보낸 판정은 batch 칸이 비어 있고 드리프트 검사·재학습에 쓰이지 않는다.
  2. 정답(label)은 빼고 E1~E29만 보낸다 (묶음은 /predict/batch, 한 건씩은 /predict). --rate(초당 건수)에 맞춰 쉰다.
  3. 정답은 labels 표에 따로 넣는다. --label-delay 초만큼 늦게 넣어 "정답은 나중에 도착"을 흉내 낼 수 있다.
  4. API가 응답하지 않으면 1초, 2초, 4초 간격으로 3번 다시 시도하고, 그래도 안 되면 그 건을 건너뛰고 기록한다.
     송신기 자체는 멈추지 않는다.
  5. 끝나면 판정·이상·보류·거절·실패 건수와 응답시간(p50/p95)을 출력한다.
     - 보류(202): 미지 템플릿이 있어 API 가 판정을 미룸 → quarantine 에 기록됨. 재시도하지 않는다
     - 거절(422): 깨진 입력 → quarantine 에 기록됨. 다시 보내도 같으므로 재시도하지 않는다
     - 실패: API 가 응답하지 않음(재시도 후에도) → ③ 이 [실패] 알림

--file 입력 열: block_id(또는 BlockId), E1~E29, label(0/1 또는 Success/Fail), seq(선택)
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
    if re.fullmatch(r"day_(\d+|drift)\.csv", Path(path).name):   # day-ok: 옛 일차 파일은 보내지 않는다
        raise SystemExit(f"{path} 는 옛 일차 파일이라 보내지 않습니다. 배치로 보내세요: python streamer/send.py --batch 1")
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


# ---------------------------------------------------------------------------
# 배치 송신 (블록 단위 운영, 12/21): data/batches/batch_NN.csv 를 /predict/batch(save=true)로 묶어 보낸다
# ---------------------------------------------------------------------------
BATCH_CHUNK = 1000   # /predict/batch 한 번에 보내는 최대 건수 (api/schemas.py BatchRequest 와 같음)


def load_batch(batch: int, folder: Path | None = None, limit: int | None = None, offset: int = 0) -> pd.DataFrame:
    """batch_NN.csv(BlockId, Features…) + batch_NN_truth.csv(BlockId, Label) → block_id, E1~E29, label.

    이벤트 순서(Features)를 ④ monitoring.blocks 의 parse_events·event_counts 로 횟수로 바꾼다.
    정답 파일은 ④ monitoring.batches.read_truth 로 읽는다 (Success=0, Fail=1, 빈 값·모르는 값은 오류).
    """
    from monitoring import batches as B
    from monitoring import blocks
    traces = blocks.read_traces(B.batch_file(batch, folder))
    if offset:      # offset 번째 블록부터. 끝에 닿으면 처음으로 돌아가 이어진다 (24시간 재생)
        at = offset % max(len(traces), 1)
        traces = pd.concat([traces.iloc[at:], traces.iloc[:at]], ignore_index=True)
    if limit:
        traces = traces.head(limit).reset_index(drop=True)
    counts = blocks.event_counts(blocks.parse_events(traces))[FEATURES]
    df = pd.concat([traces[["BlockId"]].rename(columns={"BlockId": "block_id"}), counts], axis=1)
    truth = B.read_truth(B.truth_file(batch, folder))
    missing = ~df["block_id"].isin(truth.index)
    if missing.any():
        raise SystemExit(f"정답 파일에 없는 블록이 {int(missing.sum())}개 있습니다 (예: {df.loc[missing, 'block_id'].iloc[0]})")
    df["label"] = df["block_id"].map(truth).astype(int)
    return df


def post_batch(session: requests.Session, url: str, items: list[dict], timeout: float):
    """묶음 하나를 save=true 로 보낸다. (결과 목록 또는 None, 결과) — 결과: ok · rejected(422) · failed."""
    for attempt, wait in enumerate((0, *RETRY_WAITS)):
        if wait:
            time.sleep(wait)
        try:
            r = session.post(url, json={"items": items, "save": True}, timeout=timeout)
            if r.status_code == 200:
                return r.json()["results"], "ok"
            if r.status_code == 422:
                log.warning("묶음 거절(422): %s", r.text[:200])
                return None, "rejected"
            log.warning("묶음 시도 %d: HTTP %s %s", attempt + 1, r.status_code, r.text[:200])
        except requests.RequestException as e:
            log.warning("묶음 시도 %d: %s", attempt + 1, e)
    return None, "failed"


def send_blocks(session, api: str, df: pd.DataFrame, batch: int, chunk: int, rate: float, timeout: float,
                labels: bool = True, label_delay: float = 0.0) -> dict:
    """블록들을 묶어 보낸다. 묶음이 422 면 그 묶음만 한 건씩 /predict 로 보내 깨진 블록만 거절되게 한다.
    정답은 그 묶음의 판정을 보낸 뒤 labels 에 넣는다 (label_delay 초 늦게)."""
    url_batch, url_one = api + "/predict/batch", api + "/predict"
    stats = {"judged": 0, "anomalies": 0, "held": 0, "rejected": 0, "failed": 0}
    interval = chunk / rate if rate > 0 else 0.0
    pending = collections.deque()   # (기록할 시각, 정답 줄들)
    next_at = time.perf_counter()
    for start in range(0, len(df), chunk):
        part = df.iloc[start:start + chunk]
        items = [{"block_id": str(r.block_id), "batch": batch, "counts": {f: int(getattr(r, f)) for f in FEATURES}}
                 for r in part.itertuples(index=False)]
        results, outcome = post_batch(session, url_batch, items, timeout)
        if outcome == "rejected":   # 한 건씩 다시 보내 어떤 블록이 깨졌는지 가린다 (API 가 quarantine 에 기록)
            results = []
            for it in items:
                res, _, one = post_with_retry(session, url_one, it, timeout)
                results.append(res if one in ("ok", "held") else {"_outcome": one})
            outcome = "ok"
        if outcome == "failed":
            stats["failed"] += len(items)
        else:
            for res in results:
                if "_outcome" in res:
                    stats[res["_outcome"]] += 1
                elif res.get("status") == "held":
                    stats["held"] += 1
                else:
                    stats["judged"] += 1
                    stats["anomalies"] += int(res["is_anomaly"])
            if labels:
                pending.append((time.monotonic() + label_delay,
                                [(str(b), batch, int(lab)) for b, lab in zip(part["block_id"], part["label"])]))
        while pending and pending[0][0] <= time.monotonic():
            db.save_labels(pending.popleft()[1])
        done = min(start + chunk, len(df))
        if done % (chunk * 10) == 0 or done == len(df):
            log.info("진행: %d/%d (이상 %d, 보류 %d, 거절 %d, 실패 %d)", done, len(df), stats["anomalies"],
                     stats["held"], stats["rejected"], stats["failed"])
        next_at += interval
        sleep = next_at - time.perf_counter()
        if sleep > 0:
            time.sleep(sleep)
        else:
            next_at = time.perf_counter()
    while pending:      # 남은 정답은 마저 기록
        due, rows = pending.popleft()
        time.sleep(max(0.0, due - time.monotonic()))
        db.save_labels(rows)
    return stats


def gaps(df: pd.DataFrame, batch: int) -> dict:
    """그 배치에서 판정·정답이 빠진 블록. 보류(quarantine)된 블록은 판정이 없는 게 정상이라 따로 센다."""
    ids = set(df["block_id"].astype(str))
    held = ids & db.present_ids("quarantine", batch)
    return {"no_prediction": ids - db.present_ids("predictions", batch) - held,
            "no_label": ids - db.present_ids("labels", batch), "held": held}


def run_batch(args) -> int:
    batch = args.batch
    df = load_batch(batch, args.batches_dir, args.limit, args.offset)
    db.init_db()
    session = requests.Session()
    api = args.api.rstrip("/")
    log.info("배치 %d: %d블록을 %d건씩 묶어 초당 %.0f건으로 보냅니다 → %s/predict/batch", batch, len(df), args.chunk,
             args.rate, api)
    if args.only_missing:   # 이미 한 번 보낸 배치: 전체를 다시 보내지 않고 빠진 블록만
        log.info("빠진 블록만 다시 보냅니다")
        stats = {"judged": 0, "anomalies": 0, "held": 0, "rejected": 0, "failed": 0}
    else:
        stats = send_blocks(session, api, df, batch, args.chunk, args.rate, args.timeout,
                            label_delay=args.label_delay)
    for round_no in range(1, args.refill + 1):     # 빠진 블록 다시 보내기 (재학습 데이터는 모든 블록이 있어야 만들어진다)
        g = gaps(df, batch)
        if not g["no_prediction"] and not g["no_label"]:
            break
        log.info("빠진 블록 다시 보내기 %d회차: 판정 없음 %d · 정답 없음 %d", round_no, len(g["no_prediction"]),
                 len(g["no_label"]))
        if g["no_prediction"]:
            redo = df[df["block_id"].isin(g["no_prediction"])]
            for k, v in send_blocks(session, api, redo, batch, args.chunk, args.rate, args.timeout, labels=False).items():
                stats[k] += v if k != "failed" else 0
            stats["failed"] = len(gaps(df, batch)["no_prediction"])
        g = gaps(df, batch)
        if g["no_label"]:
            part = df[df["block_id"].isin(g["no_label"])]
            db.save_labels([(str(b), batch, int(lab)) for b, lab in zip(part["block_id"], part["label"])])
    g = gaps(df, batch)
    print(f"\n배치 {batch}: {len(df):,}블록 · 판정 {len(df) - len(g['no_prediction']) - len(g['held']):,} · "
          f"이번 실행 이상 판정 {stats['anomalies']:,} · 보류 {len(g['held'])} · 판정 없음 {len(g['no_prediction'])} · "
          f"정답 없음 {len(g['no_label'])}")
    ok = not g["no_prediction"] and not g["no_label"] and not g["held"]
    print("완료: predictions·labels 에 모든 블록이 있습니다" if ok else
          "미완료: 위 빠진 블록이 남아 있습니다 (보류 블록은 배치 파일에 E1~E29 밖 이벤트가 있다는 뜻이라 데이터를 확인해야 합니다)")
    return 0 if ok else 1


def main() -> None:
    ap = argparse.ArgumentParser(description="배치 파일이나 샘플 파일을 API 로 보낸다")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--batch", type=int, help="배치 번호 (data/batches/batch_01.csv·batch_01_truth.csv)")
    src.add_argument("--file", type=Path, help="직접 지정할 샘플 파일 (예: data/unknown_samples.csv). batch 칸은 비워 둔다")
    ap.add_argument("--batches-dir", type=Path, default=None, help="배치 폴더 (기본 data/batches, ④ settings 와 같음)")
    ap.add_argument("--single", action="store_true", help="--batch: 묶지 않고 /predict 로 한 건씩")
    ap.add_argument("--rate", type=float, default=None,
                    help="초당 보낼 건수. 기본은 한 건씩 보낼 때 20, 묶어 보낼 때 제한 없음(0)")
    ap.add_argument("--offset", type=int, default=0, help="--batch: 이 번째 블록부터 (0부터, 끝에 닿으면 처음으로)")
    ap.add_argument("--limit", type=int, default=None, help="앞에서부터 이 건수만 보냄")
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--timeout", type=float, default=3.0, help="요청 하나의 제한 시간(초)")
    ap.add_argument("--label-delay", type=float, default=0.0, help="정답을 이 초만큼 늦게 labels에 기록")
    ap.add_argument("--no-labels", action="store_true", help="한 건씩 보낼 때 정답을 기록하지 않음")
    ap.add_argument("--chunk", type=int, default=BATCH_CHUNK, help="--batch: 한 번에 묶어 보낼 건수 (최대 1000)")
    ap.add_argument("--only-missing", action="store_true", help="--batch: 전체를 보내지 않고 빠진 블록만 다시 보냄")
    ap.add_argument("--refill", type=int, default=3, help="--batch: 빠진 블록을 다시 보내는 최대 횟수")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    one_by_one = args.single or args.file is not None
    if args.rate is None:
        args.rate = 20.0 if one_by_one else 0.0
    if not one_by_one:
        args.chunk = max(1, min(args.chunk, BATCH_CHUNK))
        sys.exit(run_batch(args))

    batch = args.batch
    path = args.file or f"배치 {batch}"
    df = load_rows(args.file, args.limit) if args.file else load_batch(batch, args.batches_dir, args.limit, args.offset)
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
        payload = {"block_id": str(rec["block_id"]), "batch": batch, "counts": make_counts(rec, extra)}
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
            db.save_label(b, batch, lab)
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
        db.save_label(b, batch, lab)

    lat = pd.Series(latencies) if latencies else pd.Series([float("nan")])
    print(f"\n판정 {sent}건 · 이상 판정 {anomalies} ({anomalies / max(sent, 1):.2%}) · "
          f"보류(미지 템플릿) {held} · 거절(깨진 입력) {rejected} · 실패 {failed}")
    print(f"응답시간 p50 {lat.quantile(0.5):.1f} ms · p95 {lat.quantile(0.95):.1f} ms (재시도 포함 왕복 기준)")
    if failed_ids:
        print("실패한 블록 (앞 10개):", ", ".join(failed_ids[:10]))


if __name__ == "__main__":
    main()
