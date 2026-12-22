"""시간순 로그 재생으로 장애 감지·알림 도달 지연을 잰다 (평가 1-4 · 2-4).

정상 구간(이상이 거의 없는 부분) → 장애 구간(이상이 몰린 부분)을 실제 속도로 API 에 보내면서, ③ 감시 한 주기
(`python dags/common/jobs.py monitor`)를 주기마다 실제로 돌린다. 끝나면 ② 송신 기록과
③ alert_timing · alerts 를 이어 붙여 아래를 잰다.

  블록 도착 → 판정          송신기가 보낸 순간부터 API 판정 응답까지 (장애 블록만, p50·p95)
  장애 시작 → 첫 이상 판정   창 안 첫 실제 장애 블록(정답 기준)의 도착 → ③ 이 본 첫 이상 판정
  첫 이상 판정 → 조건 충족   알림 조건(이상 ≥ 10건 · 비율 ≥ 4%)을 채울 때까지 쌓이는 시간
  조건 충족 → 발송           감시 주기를 기다린 시간 + 집계·발송 (③ jobs.py latency 와 같은 정의)
  장애 시작 → 발송           운영자가 체감하는 전체 지연
  구간별                     정상 구간 알림 수(오탐) · 장애 구간 첫 알림까지 · 반복 억제된 알림 수

사용 예 (저장소 루트, API 가 떠 있고 data/batches/batch_NN.csv 가 있는 상태)
    python streamer/replay_latency.py --scenario 4@31200:600,3@1800:2400,4@5400:600 --rate 20 --monitor-every 30
  (배치 번호@시작 블록:건수. 정상 구간은 배치 4, 장애 구간은 배치 3 의 이상이 몰린 부분. 구간 건수를 주기 30초 × 초당 20건 = 600 의 배수로 두면 구간과 ③ 판정 창이 섞이지 않는다)

③ 감시는 지금 환경 변수(DEMO_MODE · ALERT_RATE · OPS_DB · API_URL …)를 그대로 물려받는다.
결과: reports/part2/latency.md · latency_alerts.csv · latency_segments.csv · latency_sent.csv
"""

from __future__ import annotations

import argparse
import logging
import os
import sqlite3
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from api import db  # noqa: E402
from streamer.send import load_batch, make_counts, post_with_retry  # noqa: E402

log = logging.getLogger("replay_latency")
KST = timezone(timedelta(hours=9))


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def parse_ts(value) -> datetime | None:
    if value is None or (isinstance(value, float) and pd.isna(value)) or str(value).strip() == "":
        return None
    stamp = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00").replace(" ", "T"))
    return stamp if stamp.tzinfo else stamp.replace(tzinfo=timezone.utc)


def parse_scenario(text: str) -> list[tuple[int, int, int | None]]:
    """'4@31200:600,3:2000' → [(4, 31200, 600), (3, 0, 2000)] = (배치, 시작 블록, 건수). 건수를 빼면 그 배치 전부."""
    out = []
    for part in text.split(","):
        where, _, n = part.strip().partition(":")
        batch, _, start = where.partition("@")
        out.append((int(batch), int(start or 0), int(n) if n else None))
    return out


# ---------------------------------------------------------------- ③ 감시 주기 (실제로 돌림)
class MonitorLoop:
    """주기 경계 + 여유(grace) 초마다 ③ 감시 한 주기를 하위 프로세스로 돌린다."""

    def __init__(self, every: float, grace: float, cmd: list[str]):
        self.every, self.grace, self.cmd = every, grace, cmd
        self.stop = threading.Event()
        self.runs: list[dict] = []
        self.thread = threading.Thread(target=self._loop, daemon=True)

    def run_once(self) -> None:
        began = utcnow()
        r = subprocess.run(self.cmd, cwd=ROOT, capture_output=True, text=True, timeout=120)
        self.runs.append({"at": began, "rc": r.returncode})
        if r.returncode != 0:
            log.warning("③ 감시 실패 rc=%s: %s", r.returncode, (r.stderr or r.stdout)[-300:])

    def _loop(self) -> None:
        while not self.stop.is_set():
            now = time.time()
            nxt = (now // self.every + 1) * self.every + self.grace
            if self.stop.wait(nxt - now):
                break
            self.run_once()

    def start(self):
        self.thread.start()
        return self

    def finish(self) -> None:
        """마지막 창이 닫힐 때까지 기다렸다가 한 번 더 돌리고 멈춘다."""
        now = time.time()
        time.sleep(max(0.0, (now // self.every + 1) * self.every + self.grace - now))
        self.stop.set()
        self.thread.join(timeout=5)
        self.run_once()


# ---------------------------------------------------------------- 재생 (송신 시각 기록)
def replay(api: str, segments: list[tuple[int, int, int | None]], batches_dir: Path | None, rate: float, timeout: float) -> pd.DataFrame:
    session = requests.Session()
    url = api.rstrip("/") + "/predict"
    interval = 1.0 / rate if rate > 0 else 0.0
    rows = []
    for seg_no, (batch, start, limit) in enumerate(segments, 1):
        df = load_batch(batch, batches_dir, limit, start)
        log.info("구간 %d: 배치 %d %d번째부터 %d건 (실제 이상 %.2f%%)", seg_no, batch, start, len(df),
                 100 * df["label"].mean() if "label" in df else float("nan"))
        next_at = time.perf_counter()
        for rec in df.to_dict("records"):
            sent_at = utcnow()
            payload = {"block_id": str(rec["block_id"]), "batch": batch, "counts": make_counts(rec, [])}
            res, ms, outcome = post_with_retry(session, url, payload, timeout)
            label = int(rec["label"]) if "label" in rec else None
            if label is not None:
                db.save_label(payload["block_id"], batch, label)
            rows.append({"segment": seg_no, "batch": batch, "block_id": payload["block_id"], "label": label,
                         "sent_at": sent_at, "outcome": outcome, "ms": ms,
                         "is_anomaly": (res or {}).get("is_anomaly") if outcome == "ok" else None})
            next_at += interval
            sleep = next_at - time.perf_counter()
            if sleep > 0:
                time.sleep(sleep)
            else:
                next_at = time.perf_counter()
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- 분석
def read_timings(db_path: str, since: datetime) -> pd.DataFrame:
    con = sqlite3.connect(db_path, timeout=5)
    try:
        df = pd.read_sql("SELECT * FROM alert_timing WHERE kind = 'anomaly'", con)
    except Exception:  # 표가 없으면 ③ 이 아직 알림을 정한 적 없음
        return pd.DataFrame()
    finally:
        con.close()
    if df.empty:
        return df
    df["decided"] = df["decided_at"].map(parse_ts)
    return df[df["decided"] >= since].reset_index(drop=True)


def secs(a: datetime | None, b: datetime | None) -> float | None:
    if a is None or b is None or pd.isna(a) or pd.isna(b):
        return None
    return round((b - a).total_seconds(), 1)


def secs_from_send(sent_at, judged_at) -> float | None:
    """송신 시각(마이크로초) → 판정 시각(predictions.ts, 초 단위 기록). 1초 미만 음수는 기록 단위 오차라 0 으로 본다."""
    v = secs(sent_at, judged_at)
    return None if v is None else (0.0 if -1.0 < v <= 0 else v)


def analyze(sent: pd.DataFrame, timings: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """알림 줄마다 지연, 구간마다 요약."""
    alerts = []
    for t in timings.to_dict("records"):
        ws, we = parse_ts(t["window_start"]), parse_ts(t["window_end"])
        in_win = sent[(sent["sent_at"] >= ws) & (sent["sent_at"] < we)]
        faults = in_win[in_win["label"] == 1]
        start = faults["sent_at"].min() if len(faults) else None
        first, rule, sent_at = parse_ts(t.get("first_anomaly_ts")), parse_ts(t.get("rule_met_ts")), parse_ts(t.get("sent_at"))
        alerts.append({
            "window_start": ws, "window_end": we, "total": t["total"], "anomalies": t["anomalies"],
            "segment": int(in_win["segment"].mode().iloc[0]) if len(in_win) else None,
            "sent": sent_at is not None, "skipped": t.get("skipped") or "",
            "fault_start": start, "first_anomaly": first, "rule_met": rule, "sent_at": sent_at,
            "start_to_first_s": secs_from_send(start, first), "first_to_rule_s": secs(first, rule),
            "rule_to_sent_s": secs(rule, sent_at), "start_to_sent_s": secs(start, sent_at),
        })
    alerts = pd.DataFrame(alerts)

    segs = []
    for seg, g in sent.groupby("segment"):
        seg_start, seg_end = g["sent_at"].min(), g["sent_at"].max()
        a = alerts[alerts["segment"] == seg] if len(alerts) else alerts
        sent_alerts = a[a["sent"]] if len(a) else a
        judged = g[g["outcome"] == "ok"]
        faults = g[g["label"] == 1]
        first_fault = faults["sent_at"].min() if len(faults) else None
        first_alert = sent_alerts["sent_at"].min() if len(sent_alerts) else None
        segs.append({
            "segment": seg, "batch": int(g["batch"].iloc[0]), "blocks": len(g),
            "true_rate": round(g["label"].mean(), 4), "pred_rate": round(judged["is_anomaly"].astype(float).mean(), 4),
            "start": seg_start, "end": seg_end,
            "alerts_sent": len(sent_alerts), "alerts_suppressed": int((a["skipped"] != "").sum()) if len(a) else 0,
            "first_fault_to_first_alert_s": secs(first_fault, first_alert),
            "fault_block_ms_p50": round(faults["ms"].median(), 1) if len(faults) else None,
            "fault_block_ms_p95": round(faults["ms"].quantile(0.95), 1) if len(faults) else None,
            "failed": int((g["outcome"] == "failed").sum()),
        })
    return alerts, pd.DataFrame(segs)


def fmt_ms(v) -> str:
    return "-" if v is None or pd.isna(v) else f"{v}"


def fmt_s(v) -> str:
    return "-" if v is None or pd.isna(v) else f"{v}초"


def to_markdown(alerts: pd.DataFrame, segs: pd.DataFrame, info: dict) -> str:
    k = lambda d: d.astimezone(KST).strftime("%H:%M:%S") if isinstance(d, datetime) else "-"  # noqa: E731
    lines = ["# ② 시간순 재생 · 장애 감지와 알림 도달 지연", "",
             f"- 측정: {info['when']} KST · 시나리오 {info['scenario']} · 초당 {info['rate']}건 · ③ 감시 {info['every']}초 주기",
             f"- 알림 기준: {info['rule']}", "",
             "## 구간별", "",
             "| 구간 | 배치 | 블록 | 실제 이상 | 판정 이상 | 알림 발송 | 반복 억제 | 첫 장애 블록 → 첫 알림 | 장애 블록 판정 p50/p95 | 실패 |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    for s in segs.to_dict("records"):
        lines.append(f"| {s['segment']} ({k(s['start'])}~{k(s['end'])}) | {s['batch']} | {s['blocks']:,} | {s['true_rate']:.2%} | "
                     f"{s['pred_rate']:.2%} | {s['alerts_sent']} | {s['alerts_suppressed']} | "
                     f"{fmt_s(s['first_fault_to_first_alert_s'])} | "
                     f"{fmt_ms(s['fault_block_ms_p50'])} / {fmt_ms(s['fault_block_ms_p95'])} ms | {s['failed']} |")
    quiet = segs[segs["alerts_sent"] == 0]["segment"].tolist()
    lines += ["", "## 알림 판단마다 (③ alert_timing + ② 송신 기록)", "",
              "| 판정 창 | 구간 | 이상/전체 | 발송 | 장애 시작 → 첫 이상 판정 | 첫 이상 → 조건 충족 | 조건 충족 → 발송 | **장애 시작 → 발송** |",
              "|---|---|---|---|---|---|---|---|"]
    for a in alerts.to_dict("records") if len(alerts) else []:
        f = fmt_s
        lines.append(f"| {k(a['window_start'])}~{k(a['window_end'])} | {'-' if a['segment'] is None or pd.isna(a['segment']) else int(a['segment'])} | {a['anomalies']}/{a['total']} | "
                     f"{'보냄' if a['sent'] else '억제(' + a['skipped'] + ')'} | {f(a['start_to_first_s'])} | {f(a['first_to_rule_s'])} | "
                     f"{f(a['rule_to_sent_s'])} | **{f(a['start_to_sent_s'])}** |")
    sent = alerts[alerts["sent"]] if len(alerts) else alerts
    if len(sent):
        v = sent["start_to_sent_s"].dropna()
        lines += ["", f"- 보낸 알림 {len(sent)}건 · 장애 시작 → 발송 중앙값 **{v.median():.1f}초**, 최대 {v.max():.1f}초" if len(v) else ""]
    lines += ["", f"- 알림이 안 나간 구간 번호: {quiet or '없음'} — 정상 구간 오탐 여부 확인용"]
    lines += ["", "정의: 장애 시작 = 판정 창 안 첫 실제 장애 블록(정답)의 송신 시각 · 첫 이상 판정·조건 충족·발송 = ③ alert_timing",
              "· 블록 판정 = 송신기 요청~응답 왕복(재시도 포함) · 반복 억제 = ③ 가 같은 실행·쿨다운으로 보내지 않은 판단",
              "· 판정 시각(predictions.ts)은 초 단위로 기록돼 '장애 시작 → 첫 이상 판정'은 1초 미만 오차가 있다 (음수는 0 으로 표시)"]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="정상 → 장애 구간을 시간순 재생하며 ③ 감시를 돌리고 지연을 잰다")
    ap.add_argument("--scenario", default="4@31200:600,3@1800:2400,4@5400:600", help="배치@시작:건수 를 쉼표로 (재생 순서)")
    ap.add_argument("--rate", type=float, default=20.0)
    ap.add_argument("--api", default=os.getenv("API_URL", "http://localhost:8000"))
    ap.add_argument("--batches-dir", type=Path, default=None, help="배치 폴더 (기본 data/batches)")
    ap.add_argument("--timeout", type=float, default=3.0)
    ap.add_argument("--monitor-every", type=float, default=float(os.getenv("MONITOR_EVERY_SEC", "30")),
                    help="③ 감시 주기(초). ③ 설정 MONITOR_EVERY_SEC 와 같게")
    ap.add_argument("--grace", type=float, default=2.0, help="주기 경계 뒤 몇 초에 ③ 를 돌릴지")
    ap.add_argument("--no-monitor", action="store_true", help="③ 감시를 돌리지 않음 (이미 Airflow 가 돌 때)")
    ap.add_argument("--no-align", action="store_true", help="③ 판정 창 경계를 기다리지 않고 바로 시작")
    ap.add_argument("--out", type=Path, default=Path("reports/part2"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    env_note = f"ALERT_RATE={os.getenv('ALERT_RATE', '0.04')} · ALERT_MIN_ANOMALIES={os.getenv('ALERT_MIN_ANOMALIES', '10')}"
    os.environ.setdefault("API_URL", args.api)
    os.environ.setdefault("MONITOR_EVERY_SEC", str(int(args.monitor_every)))
    db.init_db()
    since = utcnow()
    loop = None
    if not args.no_monitor:
        loop = MonitorLoop(args.monitor_every, args.grace, [sys.executable, "dags/common/jobs.py", "monitor"]).start()
    if not args.no_align:  # ③ 판정 창 경계에서 시작해 구간과 창이 섞이지 않게 (구간 건수 = 주기 × 초당 건수의 배수 권장)
        now = time.time()
        wait = (now // args.monitor_every + 1) * args.monitor_every + 0.2 - now
        log.info("③ 판정 창 경계까지 %.1f초 기다렸다 시작합니다", wait)
        time.sleep(wait)
    sent = replay(args.api, parse_scenario(args.scenario), args.batches_dir, args.rate, args.timeout)
    if loop:
        loop.finish()
    timings = read_timings(db.db_path(), since)
    alerts, segs = analyze(sent, timings)

    args.out.mkdir(parents=True, exist_ok=True)
    sent.to_csv(args.out / "latency_sent.csv", index=False)
    alerts.to_csv(args.out / "latency_alerts.csv", index=False)
    segs.to_csv(args.out / "latency_segments.csv", index=False)
    md = to_markdown(alerts, segs, {"when": since.astimezone(KST).strftime("%Y-%m-%d %H:%M"), "scenario": args.scenario,
                                     "rate": args.rate, "every": int(args.monitor_every), "rule": env_note})
    (args.out / "latency.md").write_text(md, encoding="utf-8")
    print("\n" + md)
    if loop:
        print(f"③ 감시 {len(loop.runs)}회 (실패 {sum(r['rc'] != 0 for r in loop.runs)}회)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
