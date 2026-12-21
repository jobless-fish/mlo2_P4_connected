"""DAG 태스크가 부르는 일 (기획서 5-3 ~ 5-5). DAG 파일과 떼어 두어 Airflow 없이도 돌고 시험할 수 있다.

①·④ 코드는 계약대로 부른다 (저장소 루트를 import 경로에 넣는다).
    training.train.run(model_type, until_day) → 새 버전 번호 (challenger). until_day 는 ③ 이 정한다 (16장 #16)
    training.registry.gate(ver)        → "promote" | "reject"
    training.registry.promote(ver) / reject(ver) / rollback() → 되돌린 버전 / make_bad_model() → 버전
    monitoring.drift.run_drift(day, current_path) → 감지되면 True (리포트 저장·drift 표 기록은 ④)

Airflow 가 Day 1~2 에 안 뜨면 같은 일을 순수 Python 으로 돌린다 (기획서 8-3 대응):
    python dags/common/jobs.py loop          # monitor 주기마다 감시, drift 주기마다 드리프트 검사
    python dags/common/jobs.py monitor       # 감시 한 번
    python dags/common/jobs.py drift [--day drift]
    python dags/common/jobs.py train [--model-type auto] [--day 1]   # auto = LR·RF 비교. --day 없으면 송신이 끝난 마지막 배치
    python dags/common/jobs.py bad-model     # 시연 6단계: 나쁜 모델 강제 투입 + /reload
    python dags/common/jobs.py cleanup       # 24시간 운영: 오래된 판정·정답·Airflow 로그 정리
    python dags/common/jobs.py export        # 24시간 운영: 운영 요약을 Cloudflare D1 에 올리기
    python dags/common/jobs.py hub-push [--force]   # 운영 기록을 뷰엉이 허브로 (PC 가 꺼져도 허브에서 대시보드가 보이게)
    python dags/common/jobs.py latency [--csv docs/evidence/2-4/alert_latency.csv]   # 알림 판정 창·발송 시각과 지연(초)
"""
from __future__ import annotations

import csv
import importlib
import logging
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

if __package__ in (None, ""):  # 파일을 직접 실행할 때
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import api, checks  # noqa: E402
from common import settings as cfg  # noqa: E402
from common.notify import notify  # noqa: E402
from common.opsdb import (ALERT_TIMING, Bucket, alert_timings, buckets, day_activity, drift_checked_at,  # noqa: E402
                          drift_judged, drift_row, iso, latest_version, log_alert_timing, log_retrain_run, opened,
                          parse_ts,
                          prune_before, recent_batches, rows_after, utcnow, window_rows)

log = logging.getLogger("hdfs.jobs")


def project(name: str):
    """①④ 모듈을 불러온다. 저장소 루트(PROJECT_DIR)를 import 경로에 넣는다."""
    root = str(cfg.S.project_dir)
    if root not in sys.path:
        sys.path.insert(0, root)
    return importlib.import_module(name)


# ── monitor_dag ────────────────────────────────────────────────

def check_api_health() -> dict:
    """GET /health. 실패하면 예외 → Airflow 가 재시도 → 끝내 실패하면 on_failure 알림 (시연 4단계)."""
    info = api.health()
    return {"version": api.version_of(info)}


def aggregate(start: datetime, end: datetime, version_hint: str | None = None) -> dict:
    """실행 구간 [start, end) 의 판정을 집계한다. 롤백 판단용으로 앞선 주기들도 같은 폭으로 함께 센다.

    구간을 실행 시각이 아니라 실행 구간에 고정해서, 같은 실행을 다시 돌려도 결과가 같다 (멱등성).
    """
    s = cfg.S
    width = end - start if end > start else s.monitor_every
    n = max(s.rollback_cycles, 1)
    edges = [(end - width * (i + 1), end - width * i) for i in reversed(range(n))]  # 오래된 것 → 지금
    window = (end - s.alert_window, end)   # [이상] 판정 창 (감시 주기와 따로, ALERT_WINDOW_SEC)
    with opened(s.ops_db) as con:
        bs = buckets(con, edges + ([window] if window != edges[-1] else []))
        champion = version_hint or api.served_version() or latest_version(con)
    alert = bs.pop() if len(bs) > len(edges) else bs[-1]
    cur = bs[-1]
    return {
        "start": iso(start), "end": iso(end), "champion": champion,
        "total": cur.total, "anomalies": cur.anomalies, "rate": cur.rate,
        "days": sorted(cur.days), "examples": cur.examples(3),
        "buckets": [_dump(b) for b in bs],
        "alert": _dump(alert),
    }


def _dump(b: Bucket) -> dict:
    return {"start": iso(b.start), "end": iso(b.end), "total": b.total, "anomalies": b.anomalies,
            "by_version": b.by_version, "days": sorted(b.days), "examples": b.examples(3)}


def _load(d: dict) -> Bucket:
    b = Bucket(parse_ts(d["start"]), parse_ts(d["end"]), d["total"], d["anomalies"],
               by_version={k: list(v) for k, v in d["by_version"].items()}, days=set(d["days"]))
    b.top = [(1.0 - i * 1e-6, x) for i, x in enumerate(d.get("examples", []))]  # 순서 유지
    return b


def _alert_bucket(summary: dict) -> Bucket:
    """[이상] 판정 창 (옛 요약에는 없으니 이번 주기 구간)."""
    return _load(summary.get("alert") or summary["buckets"][-1])


def decide_alert(summary: dict) -> bool:
    return checks.decide_alert(_alert_bucket(summary))


def send_alert(summary: dict) -> dict:
    """Slack #alerts + 메일. 같은 구간은 한 번만, 같은 제목은 쿨다운 동안 한 번만.
    묶음 알림(ALERT_GROUP_GAP_SEC)이 켜져 있으면 같은 장애가 이어지는 동안은 새로 알리지 않고
    ALERT_REMIND_SEC 마다 '[이상 지속]' 만 보낸다 (피드백 1, checks.incident).
    보냈든 건너뛰었든 판정 창·발송 시각을 alert_timing 에 남긴다 (평가 2-4 탐지 지연, 3-1 반복 억제).
    묶음 판단도 이 기록(앞서 조건을 채운 감시들)으로 한다."""
    s = cfg.S
    b = _alert_bucket(summary)
    version = summary.get("champion") or b.main_version()
    decided = utcnow()
    inc = checks.incident(_earlier_checks(b.end), b.end, s)
    tag = checks.kst_range(b.start, b.end)
    if inc["state"] == "ongoing":
        out = {"kind": "anomaly", "message": checks.alert_message(b, version, s), "sent_to": "",
               "skipped": f"묶음 ({checks.kst_range(inc['since'], b.end)} 같은 장애)", "ts": iso(decided)}
    elif inc["state"] == "remind":
        out = notify("anomaly", checks.remind_message(b, version, inc, s), tag=tag)
    else:
        out = notify("anomaly", checks.alert_message(b, version, s), tag=tag,
                     cooldown=s.alert_cooldown, cooldown_key="[이상]")
    out["incident"] = {"state": inc["state"], "since": iso(inc["since"]), "checks": inc["checks"]}
    timing = record_timing(b, version, decided, out)
    if timing is not None:
        out["timing"] = timing
    return out


def _earlier_checks(end: datetime) -> list[tuple[datetime, datetime | None]]:
    """앞서 [이상] 조건을 채운 감시들 (창 끝, 보냈으면 그 창 끝) — alert_timing 에서. 묶음이 꺼져 있으면 읽지 않는다.
    간격은 판정 창 끝끼리 잰다 (스케줄러가 늦게 돌거나 다시 돌려도 같은 판단)."""
    s = cfg.S
    if not s.alert_group_gap:
        return []
    try:
        with opened(s.ops_db) as con:
            rows = alert_timings(con, limit=5000)
    except sqlite3.Error as error:
        log.warning("alert_timing 을 읽지 못해 새 장애로 봅니다: %s", error)
        return []
    out = []
    for r in rows:
        at = parse_ts(r.get("window_end"))
        if r.get("kind") == "anomaly" and at is not None and at < end:
            out.append((at, None if r.get("skipped") or not r.get("sent_at") else at))   # 보낸 감시의 창 끝
    return out


def record_timing(b: Bucket, version: str | None, decided: datetime, out: dict, kind: str = "anomaly") -> dict | None:
    """알림 한 건의 판정 창 시각을 alert_timing 에 한 줄 남기고 그 줄(+지연 초)을 돌려준다.
    알림은 이미 보냈으므로 기록에 실패해도 경고만 남기고 None (알림·태스크를 실패시키지 않는다)."""
    try:
        with opened(cfg.S.ops_db) as con:
            row = {"kind": kind, "window_start": iso(b.start), "window_end": iso(b.end),
                   "total": b.total, "anomalies": b.anomalies,      # 알림 문구의 숫자와 같게
                   **checks.window_timing(window_rows(con, b.start, b.end)),
                   "decided_at": iso(decided), "sent_at": None if out.get("skipped") else out.get("ts"),
                   "sent_to": out.get("sent_to", ""), "skipped": out.get("skipped", ""),
                   "model_version": None if version in (None, "") else str(version)}
            log_alert_timing(con, row)
    except Exception as error:
        log.warning("알림 시각 기록(alert_timing)에 실패했습니다 (알림은 그대로): %s: %s", type(error).__name__, error)
        return None
    return {**row, **checks.latency(row)}


def check_spike(summary: dict) -> bool:
    return checks.check_spike([_load(d) for d in summary["buckets"]], summary.get("champion"))


def rollback(summary: dict, run: str | None = None) -> dict:
    """① rollback() → ② POST /reload → "[롤백] … champion v4 → v3" 알림. API 가 이전 버전으로 판정을 이어 간다."""
    bad = summary.get("champion")
    back = project("training.registry").rollback()
    back = None if back is None else str(back)
    got = api.version_of(api.reload())
    if back and got and got != back:
        raise api.ApiError(f"/reload 뒤 버전 {got} 이 롤백한 버전 {back} 과 다릅니다")
    recent = [_load(d) for d in summary["buckets"]]
    b = recent[-1]
    tag = checks.kst_range(b.start, b.end) + (f"{checks.SEP}실행 {run}" if run else "")
    return notify("rollback", checks.rollback_message(recent, bad, back or got, api_version=got), tag=tag)


def monitor_once(now: datetime | None = None) -> dict:
    """감시 한 주기 (Airflow 없이 돌릴 때). 구간 끝을 주기 경계에 맞춘다."""
    s = cfg.S
    now = now or utcnow()
    step = int(s.monitor_every.total_seconds())
    end = datetime.fromtimestamp(int(now.timestamp()) // step * step, timezone.utc)
    health = check_api_health()
    summary = aggregate(end - s.monitor_every, end, health.get("version"))
    out = {"summary": summary, "alert": None, "rollback": None}
    if decide_alert(summary):
        out["alert"] = send_alert(summary)
    if check_spike(summary):
        out["rollback"] = rollback(summary)
    return out


# ── train_dag ──────────────────────────────────────────────────

def resolve_until_day(day=None, now: datetime | None = None) -> int | None:
    """재학습할 배치 (checks.until_day). 숫자가 아니면 ops.db 에서 송신이 끝난 마지막 숫자 배치."""
    text = "" if day is None else str(day).strip()
    if text.isdigit():
        return int(text)
    s = cfg.S
    with opened(s.ops_db) as con:
        activity = day_activity(con, s.noday_as, s.noday_min)
    return checks.until_day(text, activity, now or utcnow(), s.drift_quiet)


class ReviewWait(Exception):
    """④ ReviewNotReady: 검수 정답이 덜 와서 재학습 데이터를 아직 못 만든다. 실패가 아니라 나중에 다시."""

    def __init__(self, batch: int, reason: str):
        super().__init__(reason)
        self.batch, self.reason = batch, reason


def prepare_retrain(day=None, now: datetime | None = None) -> dict:
    """④ retrain_data.build → save 로 재학습 폴더를 만든다 (train_dag 첫 단계).

    {"batch": 3, "folder": "…/data/retrain/batch_03"}. 재학습할 배치가 없으면 {"batch": None, "folder": None}
    (→ run(model_type), 최초 학습과 같은 데이터). 정답이 덜 왔으면 ReviewWait.
    champion 판정은 운영 DB predictions, 검수 정답은 labels 에서 ④ 함수가 읽는다.
    """
    batch = resolve_until_day(day, now)
    if batch is None:
        log.info("재학습 데이터: %s (요청 일차 %r)", checks.until_text(None), day)
        return {"batch": None, "folder": None}
    rd = project("monitoring.retrain_data")
    with opened(cfg.S.ops_db) as con:
        decisions, review = rd.champion_decisions(con), rd.review_labels(con)
    try:
        folder = rd.save(rd.build(batch, decisions, review))
    except rd.ReviewNotReady as wait:
        raise ReviewWait(batch, str(wait)) from None
    log.info("재학습 데이터: %s (요청 일차 %r)", checks.until_text(batch, folder), day)
    return {"batch": batch, "folder": str(folder)}


def wait_review(day=None, now: datetime | None = None, tag: str | None = None) -> dict | None:
    """prepare_retrain 을 해 보고, 정답이 덜 왔으면 None (train_dag 센서가 나중에 다시 부른다).
    처음 기다릴 때 #pipeline 에 한 번 알린다 (tag 가 같으면 다시 보내지 않는다)."""
    try:
        return prepare_retrain(day, now)
    except ReviewWait as wait:
        log.info("배치 %s 검수 정답 대기: %s", wait.batch, wait.reason)
        s = cfg.S
        notify("pipeline", checks.review_wait_message(wait.batch, wait.reason, s.review_wait, s.review_timeout),
               tag=tag or f"정답 대기 {wait.batch}")
        return None


def review_skipped(day=None, tag: str | None = None) -> dict:
    """REVIEW_TIMEOUT_SEC 를 기다려도 정답이 덜 와서 이번 재학습을 건너뛴다 → #pipeline "[재학습 건너뜀]".
    train_dag 의 wait_review 센서가 시간을 넘겨 건너뛸 때(on_skipped_callback)와 jobs.py loop 가 함께 쓴다."""
    batch = resolve_until_day(day)
    return notify("pipeline", checks.review_timeout_message(day if batch is None else batch, cfg.S.review_timeout),
                  tag=tag)


def train(model_type: str = "auto", plan: dict | None = None) -> str:
    """① run(model_type, retrain_dir=폴더) → 새 버전. 폴더가 없으면 run(model_type) (until_day 는 쓰지 않는다)."""
    folder = (plan or {}).get("folder")
    run = project("training.train").run
    ver = run(model_type=model_type) if not folder else run(model_type=model_type, retrain_dir=folder)
    if ver in (None, ""):
        raise RuntimeError("training.train.run() 이 새 버전 번호를 돌려주지 않았습니다")
    return str(ver)


def record(ver: str, plan: dict | None = None) -> str:
    """④ 새 버전에 재학습 데이터 기록과 드리프트 기준을 붙인다 (심사 전에. 승격되면 다음 드리프트 검사가 이 기준을 쓴다).
    재학습 폴더가 없으면(최초 학습과 같은 데이터) 아무것도 안 한다."""
    folder = (plan or {}).get("folder")
    if folder:
        project("monitoring.record").log_retrain_data(ver, folder)
        base = project("monitoring.baseline")
        base.save_to_mlflow(base.build_retrain(ver, folder))
        log.info("v%s 에 재학습 기록·드리프트 기준 저장 (%s)", ver, folder)
    return str(ver)


def gate(ver: str) -> str:
    return checks.gate_choice(project("training.registry").gate(ver))


def promote(ver: str) -> dict:
    old = api.served_version()
    project("training.registry").promote(ver)
    return {"old": old, "new": str(ver)}


def reload_api(info: dict, tag: str | None = None) -> dict:
    """/reload 로 새 champion 을 쓰게 하고, 바뀐 버전을 확인한 뒤 "[승격]" 알림 (#pipeline)."""
    new = str(info["new"])
    got = api.version_of(api.reload()) or api.served_version()
    if got and got != new:
        raise api.ApiError(f"/reload 뒤 버전 {got} 이 승격한 버전 {new} 과 다릅니다")
    facts = model_facts(new)
    return notify("model", checks.promote_message(info.get("old"), new, facts.get("f1"), api_version=got), tag=tag)


def check_api(run_id: str, ver: str | None, plan: dict | None = None, conf: dict | None = None,
              started_at: str | None = None) -> dict:
    """재학습 흐름의 마지막: ① champion 과 ② API 가 쓰는 버전이 같은지 확인하고 retrain_runs 에 run_id 로 한 줄 남긴다.
    승격했으면 새 버전, 거부했으면 원래 champion 이어야 한다. 다르면 ApiError (→ 재시도 → [실패] 알림)."""
    conf, plan = conf or {}, plan or {}
    champion = project("training.registry").status().get("champion")
    got = api.served_version()
    row = {"run_id": run_id, "drift_run_id": conf.get("drift_run") or None, "reason": conf.get("reason") or "manual",
           "batch": plan.get("batch"), "folder": plan.get("folder"), "candidate": None if ver is None else str(ver),
           "decision": None if ver is None else ("promote" if str(champion) == str(ver) else "reject"),
           "champion": None if champion is None else str(champion), "api_version": got,
           "api_ok": int(got is not None and str(got) == str(champion)), "started_at": started_at,
           "checked_at": iso(utcnow())}
    with opened(cfg.S.ops_db) as con:
        log_retrain_run(con, row)
    log.info("재학습 흐름 %s: 후보 %s → %s, champion %s · API %s", run_id, row["candidate"], row["decision"],
             row["champion"], got)
    if not row["api_ok"]:
        raise api.ApiError(f"API 버전 {got} 이 champion {champion} 과 다릅니다 (실행 {run_id})")
    return row


def reject(ver: str, tag: str | None = None) -> dict:
    project("training.registry").reject(ver)
    facts = model_facts(ver)
    return notify("model", checks.reject_message(ver, facts.get("gate_reason")), tag=tag)


def model_facts(ver: str) -> dict:
    """MLflow 에서 F1·거부 사유를 읽는다. MLflow 가 없거나 못 읽으면 빈 값 (알림은 그대로 보낸다).

    MLFLOW_TRACKING_URI 가 없으면 읽지 않는다. MLflow 3 은 주소가 없으면 지금 폴더에 mlflow.db 를 새로 만들어
    엉뚱한(빈) 레지스트리를 보기 때문이다.
    """
    if not os.getenv("MLFLOW_TRACKING_URI"):
        return {}
    try:
        from mlflow import MlflowClient

        client = MlflowClient()
        mv = client.get_model_version(cfg.S.model_name, str(ver))
        f1 = client.get_run(mv.run_id).data.metrics.get("f1") if mv.run_id else None
        return {"f1": f1, "gate_reason": (mv.tags or {}).get("gate_reason")}
    except Exception as error:
        log.info("MLflow 에서 v%s 정보를 읽지 못함: %s", ver, error)
        return {}


def bad_model() -> dict:
    """시연 6단계: ① make_bad_model() 로 나쁜 모델을 champion 으로 강제 지정하고 API 가 쓰게 한다."""
    ver = project("training.registry").make_bad_model()
    got = api.version_of(api.reload())
    ver = str(ver) if ver not in (None, "") else got
    return notify("model", f"[강제 투입] {checks.vtag(ver)} champion · 시연용 나쁜 모델 (게이트 건너뜀)")


def train_flow(model_type: str = "auto", tag: str | None = None, day=None,
               now: datetime | None = None) -> dict:
    """train_dag 와 같은 순서 (Airflow 없이 돌릴 때): 재학습 데이터 → 학습 → 기록 → 심사 → 승격/거부.
    정답이 덜 왔으면 {"waiting": 배치} 를 돌려주고 끝낸다 (loop 가 다음 드리프트 주기에 다시 부른다)."""
    plan = wait_review(day, now, tag=f"정답 대기 {tag}" if tag else None)
    if plan is None:
        return {"waiting": resolve_until_day(day, now), "day": day, "tag": tag}
    ver = record(train(model_type, plan), plan)
    out = reload_api(promote(ver), tag) if gate(ver) == "promote" else reject(ver, tag)
    out["check"] = check_api(tag or f"train_flow/{iso(now or utcnow())}", ver, plan,
                             {"reason": "drift" if tag and tag.startswith("재학습") else "manual"})
    return out


# ── drift_dag ──────────────────────────────────────────────────

def pick_day(conf: dict | None = None, now: datetime | None = None) -> dict | None:
    """검사할 일차를 고른다. conf {"day": "drift"} 로 손으로 정할 수 있고, 없으면 송신이 끝난 일차 중 아직 안 잰 것.
    day 없이 들어온 판정 묶음(② 송신기 --file 변형 배치)은 settings.noday_as("drift") 일차로 친다."""
    s = cfg.S
    conf = conf or {}
    if conf.get("day") not in (None, ""):
        day = str(conf["day"]).strip()
        path = Path(conf["path"]) if conf.get("path") else checks.batch_file(s.data_dir, day)
        if not path.is_absolute():
            path = s.project_dir / path
        if not path.exists():
            raise FileNotFoundError(f"검사할 파일이 없습니다: {path}")
        return {"day": day, "path": str(path)}
    with opened(s.ops_db) as con:
        def fresh(day: str, at) -> bool:   # 24시간 재생: 잰 뒤에 그 일차가 다시 충분히 들어왔는가
            return rows_after(con, day, at, s.recheck_min, s.noday_as)

        found = checks.next_drift_day(day_activity(con, s.noday_as, s.noday_min), drift_checked_at(con),
                                      s.data_dir, now or utcnow(), s.drift_quiet, fresh)
    return None if found is None else {"day": found[0], "path": str(found[1])}


def run_drift(target: dict) -> dict:
    """④ run_drift(day, current_path) 를 부르고 drift 표의 비율과 drift_items 의 항목별 결과(있으면)를 읽어 온다."""
    day = target["day"]
    detected = bool(project("monitoring.drift").run_drift(int(day) if day.isdigit() else day, target["path"]))
    with opened(cfg.S.ops_db) as con:
        row = drift_row(con, day) or {}
        judged = drift_judged(con, day, row.get("ts"))
    if not row:
        log.warning("run_drift 뒤 drift 표에 %s 기록이 없습니다 (④ 확인 필요)", day)
    return {**target, "detected": detected, "drift_share": row.get("drift_share"),
            "report_path": row.get("report_path"), "judged": [[name, over] for name, over in judged]}


def notify_drift(result: dict, tag: str | None = None) -> dict:
    judged = [(str(name), bool(over)) for name, over in result.get("judged") or []]   # XCom 을 지나면 목록의 목록
    return notify("drift", checks.drift_message(result["day"], result.get("drift_share"), judged),
                  tag=tag or f"검사 {result['day']}")


def drift_once(conf: dict | None = None, now: datetime | None = None) -> dict | None:
    target = pick_day(conf, now)
    if target is None:
        return None
    result = run_drift(target)
    if result["detected"]:
        # 24시간 재생에서는 같은 일차가 바퀴마다 다시 감지된다: 검사 시각을 꼬리표에 넣어 바퀴마다 따로 알린다
        stamp = iso(now or utcnow())
        notify_drift(result, tag=f"검사 {result['day']} {stamp}")
        result["train"] = train_flow(tag=f"재학습 {result['day']} {stamp}", day=result["day"], now=now)
    return result


# ── cleanup_dag · export_dag (24시간 운영) ──────────────────────

def prune_ops_db(now: datetime | None = None) -> dict:
    """predictions·labels 를 KEEP_DAYS 일만 남긴다. alerts·alert_timing·drift 는 작아서 그대로 둔다."""
    s = cfg.S
    if s.keep_days <= 0:
        return {"skipped": "KEEP_DAYS=0 (지우지 않음)"}
    cutoff = (now or utcnow()) - timedelta(days=s.keep_days)
    with opened(s.ops_db) as con:
        # ④ 재학습이 읽는 최근 배치는 날짜와 상관없이 남긴다. 가장 큰 배치는 아직 보내는 중일 수 있어 하나 더 남긴다.
        keep = recent_batches(con, s.keep_batches + 1) if s.keep_batches > 0 else ()
        out = {table: prune_before(con, table, cutoff, keep_days=keep) for table in ("predictions", "labels")}
    log.info("운영 DB 정리 (%s 이전, 남긴 배치 %s): %s", iso(cutoff), ",".join(keep) or "없음", out)
    return {"before": iso(cutoff), "kept_batches": list(keep), "deleted": out}


def prune_airflow_logs(now: datetime | None = None) -> dict:
    """Airflow 작업 로그 파일을 AIRFLOW_LOG_KEEP_DAYS 일만 남긴다 (1분마다 도는 감시가 하루 수천 개를 만든다)."""
    s = cfg.S
    root = s.airflow_log_dir
    if s.log_keep_days <= 0 or not root.is_dir():
        return {"skipped": "로그 폴더 없음" if s.log_keep_days > 0 else "AIRFLOW_LOG_KEEP_DAYS=0"}
    cutoff = ((now or utcnow()) - timedelta(days=s.log_keep_days)).timestamp()
    files = 0
    for path in sorted(root.rglob("*"), reverse=True):   # 깊은 것부터: 파일을 지운 뒤 빈 폴더도 지운다
        try:
            if path.is_file() and path.stat().st_mtime < cutoff:
                path.unlink()
                files += 1
            elif path.is_dir() and path != root and not any(path.iterdir()):
                path.rmdir()
        except OSError as error:   # 다른 작업이 쓰는 중인 파일 등은 다음 날 다시
            log.info("로그 정리 건너뜀 %s: %s", path, error)
    return {"deleted_files": files}


def airflow_db_clean(now: datetime | None = None) -> dict:
    """Airflow 메타DB 의 옛 실행 기록을 지운다 (airflow db clean). Airflow 밖에서는 건너뛴다."""
    s = cfg.S
    exe = shutil.which("airflow")
    if not s.airflow_db_clean or s.log_keep_days <= 0 or exe is None:
        return {"skipped": "airflow 명령 없음" if exe is None else "꺼짐"}
    cutoff = (now or utcnow()) - timedelta(days=s.log_keep_days)
    cmd = [exe, "db", "clean", "--clean-before-timestamp", iso(cutoff), "--skip-archive", "--yes"]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    if r.returncode != 0:
        raise RuntimeError(f"airflow db clean 실패 ({r.returncode}): {(r.stderr or r.stdout)[-300:]}")
    return {"before": iso(cutoff), "ok": True}


def cleanup(now: datetime | None = None) -> dict:
    """cleanup_dag 와 같은 일 (Airflow 없이 돌릴 때)."""
    return {"ops_db": prune_ops_db(now), "airflow_logs": prune_airflow_logs(now), "airflow_db": airflow_db_clean(now)}


def export_d1(now: datetime | None = None) -> dict:
    """운영 요약을 Cloudflare D1 에 올린다 (d1.py). 설정이 없으면 건너뛴다."""
    from common import d1

    return d1.export(now=now)


def push_hub(force: bool = False) -> dict:
    """운영 DB·재생 상태·드리프트 리포트를 뷰엉이 허브로 보낸다 (hubpush.py, 서버 사본 대시보드). 설정이 없으면 건너뛴다."""
    from common import hubpush

    return hubpush.push(force=force)


# ── 증빙: 알림 탐지 지연 (평가 2-4) ─────────────────────────────

LATENCY_COLUMNS = ("window_kst", *ALERT_TIMING, *(name for name, _ in checks.LATENCY))


def latency_report(limit: int = 500, csv_path: str | Path | None = None) -> list[dict]:
    """alert_timing 최근 limit 줄 + 지연(초). csv_path 를 주면 같은 내용을 CSV 로 쓴다 (docs/evidence 용)."""
    with opened(cfg.S.ops_db) as con:
        rows = alert_timings(con, limit)
    out = []
    for r in rows:
        start, end = parse_ts(r["window_start"]), parse_ts(r["window_end"])
        label = checks.kst_range(start, end) if start and end else ""
        out.append({"window_kst": label, **{c: r.get(c) for c in ALERT_TIMING}, **checks.latency(r)})
    if csv_path:
        path = Path(csv_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8-sig") as f:   # 엑셀에서 한글이 깨지지 않게 BOM
            w = csv.DictWriter(f, fieldnames=LATENCY_COLUMNS)
            w.writeheader()
            w.writerows(out)
    return out


# ── Airflow 없이 돌리기 ─────────────────────────────────────────

def _with_retries(name: str, fn, *args):
    """Airflow 재시도를 흉내 낸다: retries 번, retry_delay 부터 두 배씩(최대 retry_max_delay). 끝내 실패하면 알림 1건."""
    s = cfg.S
    delay = s.retry_delay
    for attempt in range(s.retries + 1):
        try:
            return fn(*args)
        except Exception as error:
            if attempt == s.retries:
                log.error("%s 실패: %s", name, error)
                notify("pipeline", f"[실패] {name} · {s.retries}회 재시도 후 실패 · {type(error).__name__}: {error}",
                       cooldown=s.alert_cooldown, cooldown_key=f"[실패] {name}")
                return None
            log.warning("%s 실패 (%d/%d), %d초 뒤 재시도: %s", name, attempt + 1, s.retries,
                        delay.total_seconds(), error)
            time.sleep(delay.total_seconds())
            delay = min(delay * 2, s.retry_max_delay)


def retry_waiting(waiting: dict, now: datetime) -> None:
    """정답을 기다리는 재학습을 다시 해 본다 (train_dag 의 wait_review 센서와 같은 일).
    REVIEW_TIMEOUT_SEC 가 지나도 정답이 덜 왔으면 이번 재학습은 건너뛰고 #pipeline 에 알린다."""
    for day, (tag, since) in list(waiting.items()):
        if now - since > cfg.S.review_timeout:
            waiting.pop(day)
            review_skipped(day, tag=f"정답 대기 끝 {tag}")
            continue
        out = _with_retries("train.retrain", train_flow, "auto", tag, day)
        if out is not None and "waiting" not in out:
            waiting.pop(day)


def loop(stop_after: int | None = None) -> None:
    s = cfg.S
    log.info("순수 Python 스케줄러 시작: %s", s.summary())
    next_drift = next_hub = utcnow()
    waiting: dict = {}   # 정답이 덜 와서 미룬 재학습 {일차: (꼬리표, 처음 미룬 시각)}. 드리프트 주기마다 다시 해 본다
    rounds = 0
    while stop_after is None or rounds < stop_after:
        rounds += 1
        started = utcnow()
        _with_retries("monitor.check_api_health", monitor_once)
        if s.drift_every and started >= next_drift:
            retry_waiting(waiting, started)
            found = _with_retries("drift.run_drift", drift_once)
            if found and "waiting" in (found.get("train") or {}):
                waiting.setdefault(found["day"], (found["train"]["tag"], started))
            next_drift = started + s.drift_every
        if s.hub_on and started >= next_hub:     # 허브 설정이 있을 때만 (hubpush_dag 와 같은 주기)
            _with_retries("hubpush.push", push_hub)
            next_hub = started + s.hub_every
        wait = s.monitor_every.total_seconds() - (utcnow() - started).total_seconds()
        if wait > 0 and (stop_after is None or rounds < stop_after):
            time.sleep(wait)


def main(argv: list[str] | None = None) -> int:
    import argparse
    import json

    os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")  # 명세서 12장: MLflow 3.18 안내 로그 끄기
    logging.basicConfig(level=logging.INFO, format=cfg.LOG_FORMAT)
    p = argparse.ArgumentParser(description="③ 자동화 작업을 Airflow 없이 실행")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("monitor", help="감시 한 주기")
    d = sub.add_parser("drift", help="드리프트 검사 한 번 (감지되면 재학습까지)")
    d.add_argument("--day", help="검사할 일차 (예: 5, drift). 없으면 송신이 끝난 일차 중 아직 안 잰 것")
    t = sub.add_parser("train", help="학습 → 게이트 → 승격/거부")
    t.add_argument("--model-type", default="auto", help="auto = Logistic Regression 과 Random Forest 를 비교해 더 좋은 쪽 (①)")
    t.add_argument("--day", help="재학습할 배치 (예: 1). 없으면 송신이 끝난 마지막 배치. 그런 배치가 없으면 최초 학습과 같은 데이터")
    sub.add_parser("bad-model", help="시연용 나쁜 모델 강제 투입 + /reload")
    sub.add_parser("cleanup", help="24시간 운영: 오래된 판정·정답·Airflow 로그 정리")
    sub.add_parser("export", help="24시간 운영: 운영 요약을 Cloudflare D1 에 올리기")
    hp = sub.add_parser("hub-push", help="운영 기록을 뷰엉이 허브로 보내기 (PC 가 꺼져도 허브에서 대시보드가 보이게)")
    hp.add_argument("--force", action="store_true", help="운영 DB 가 그대로여도 보냄")
    sub.add_parser("loop", help="순수 Python 스케줄러 (Airflow 대신)")
    lat = sub.add_parser("latency", help="알림 판정 창·발송 시각과 지연(초) (평가 2-4 증빙)")
    lat.add_argument("--limit", type=int, default=500, help="최근 몇 건 (기본 500)")
    lat.add_argument("--csv", help="같은 내용을 CSV 로 저장할 경로 (예: docs/evidence/2-4/alert_latency.csv)")
    a = p.parse_args(argv)
    if a.cmd == "monitor":
        out = monitor_once()
    elif a.cmd == "drift":
        out = drift_once({"day": a.day} if a.day else None)
    elif a.cmd == "train":
        out = train_flow(a.model_type, day=a.day)
    elif a.cmd == "bad-model":
        out = bad_model()
    elif a.cmd == "cleanup":
        out = cleanup()
    elif a.cmd == "export":
        out = export_d1()
    elif a.cmd == "hub-push":
        from common.hubpush import HubError

        try:
            out = push_hub(force=a.force)
        except HubError as error:   # 명령줄에서는 코드 줄 없이 한 줄로 (열쇠는 이미 가려 둠)
            print(f"허브로 보내지 못함: {error}", file=sys.stderr)
            return 1
    elif a.cmd == "latency":
        out = latency_report(a.limit, a.csv)
    else:
        loop()
        return 0
    print(json.dumps(out, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
