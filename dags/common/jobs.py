"""DAG 태스크가 부르는 일 (기획서 5-3 ~ 5-5). DAG 파일과 떼어 두어 Airflow 없이도 돌고 시험할 수 있다.

①·④ 코드는 계약대로 부른다 (저장소 루트를 import 경로에 넣는다).
    training.train.run(model_type)     → 새 버전 번호 (challenger)
    training.registry.gate(ver)        → "promote" | "reject"
    training.registry.promote(ver) / reject(ver) / rollback() → 되돌린 버전 / make_bad_model() → 버전
    monitoring.drift.run_drift(day, current_path) → 감지되면 True (리포트 저장·drift 표 기록은 ④)

Airflow 가 Day 1~2 에 안 뜨면 같은 일을 순수 Python 으로 돌린다 (기획서 8-3 대응):
    python dags/common/jobs.py loop          # monitor 주기마다 감시, drift 주기마다 드리프트 검사
    python dags/common/jobs.py monitor       # 감시 한 번
    python dags/common/jobs.py drift [--day drift]
    python dags/common/jobs.py train [--model-type random_forest]
    python dags/common/jobs.py bad-model     # 시연 6단계: 나쁜 모델 강제 투입 + /reload
"""
from __future__ import annotations

import importlib
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

if __package__ in (None, ""):  # 파일을 직접 실행할 때
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import api, checks  # noqa: E402
from common import settings as cfg  # noqa: E402
from common.notify import notify  # noqa: E402
from common.opsdb import (Bucket, buckets, day_activity, drift_checked_days, drift_row, iso,  # noqa: E402
                          latest_version, opened, parse_ts, utcnow)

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
    with opened(s.ops_db) as con:
        bs = buckets(con, edges)
        champion = version_hint or api.served_version() or latest_version(con)
    cur = bs[-1]
    return {
        "start": iso(start), "end": iso(end), "champion": champion,
        "total": cur.total, "anomalies": cur.anomalies, "rate": cur.rate,
        "days": sorted(cur.days), "examples": cur.examples(3),
        "buckets": [_dump(b) for b in bs],
    }


def _dump(b: Bucket) -> dict:
    return {"start": iso(b.start), "end": iso(b.end), "total": b.total, "anomalies": b.anomalies,
            "by_version": b.by_version, "days": sorted(b.days), "examples": b.examples(3)}


def _load(d: dict) -> Bucket:
    b = Bucket(parse_ts(d["start"]), parse_ts(d["end"]), d["total"], d["anomalies"],
               by_version={k: list(v) for k, v in d["by_version"].items()}, days=set(d["days"]))
    b.top = [(1.0 - i * 1e-6, x) for i, x in enumerate(d.get("examples", []))]  # 순서 유지
    return b


def decide_alert(summary: dict) -> bool:
    return checks.decide_alert(_load(summary["buckets"][-1]))


def send_alert(summary: dict) -> dict:
    """Slack #alerts + 메일. 같은 구간은 한 번만, 시연 모드는 쿨다운 동안 한 번만."""
    b = _load(summary["buckets"][-1])
    return notify("anomaly", checks.alert_message(b, summary.get("champion")),
                  tag=checks.kst_range(b.start, b.end),
                  cooldown=cfg.S.alert_cooldown, cooldown_key="[이상]")


def check_spike(summary: dict) -> bool:
    return checks.check_spike([_load(d) for d in summary["buckets"]], summary.get("champion"))


def rollback(summary: dict) -> dict:
    """① rollback() → ② POST /reload → "[롤백] … champion v4 → v3" 알림. API 가 이전 버전으로 판정을 이어 간다."""
    bad = summary.get("champion")
    back = project("training.registry").rollback()
    back = None if back is None else str(back)
    got = api.version_of(api.reload())
    if back and got and got != back:
        raise api.ApiError(f"/reload 뒤 버전 {got} 이 롤백한 버전 {back} 과 다릅니다")
    recent = [_load(d) for d in summary["buckets"]]
    b = recent[-1]
    return notify("rollback", checks.rollback_message(recent, bad, back or got), tag=checks.kst_range(b.start, b.end))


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

def train(model_type: str = "random_forest") -> str:
    ver = project("training.train").run(model_type=model_type)
    if ver in (None, ""):
        raise RuntimeError("training.train.run() 이 새 버전 번호를 돌려주지 않았습니다")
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
    return notify("model", checks.promote_message(info.get("old"), new, facts.get("f1")), tag=tag)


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


def train_flow(model_type: str = "random_forest", tag: str | None = None) -> dict:
    """train_dag 와 같은 순서 (Airflow 없이 돌릴 때)."""
    ver = train(model_type)
    if gate(ver) == "promote":
        return reload_api(promote(ver), tag)
    return reject(ver, tag)


# ── drift_dag ──────────────────────────────────────────────────

def pick_day(conf: dict | None = None, now: datetime | None = None) -> dict | None:
    """검사할 일차를 고른다. conf {"day": "drift"} 로 손으로 정할 수 있고, 없으면 송신이 끝난 일차 중 아직 안 잰 것.
    day 없이 들어온 판정 묶음(② 송신기 --file 변형 배치)은 settings.noday_as("drift") 일차로 친다."""
    s = cfg.S
    conf = conf or {}
    if conf.get("day") not in (None, ""):
        day = str(conf["day"]).strip()
        path = Path(conf["path"]) if conf.get("path") else checks.day_file(s.data_dir, day)
        if not path.is_absolute():
            path = s.project_dir / path
        if not path.exists():
            raise FileNotFoundError(f"검사할 파일이 없습니다: {path}")
        return {"day": day, "path": str(path)}
    with opened(s.ops_db) as con:
        found = checks.next_drift_day(day_activity(con, s.noday_as, s.noday_min), drift_checked_days(con),
                                      s.data_dir, now or utcnow(), s.drift_quiet)
    return None if found is None else {"day": found[0], "path": str(found[1])}


def run_drift(target: dict) -> dict:
    """④ run_drift(day, current_path) 를 부르고 drift 표에서 비율을 읽어 온다."""
    day = target["day"]
    detected = bool(project("monitoring.drift").run_drift(int(day) if day.isdigit() else day, target["path"]))
    with opened(cfg.S.ops_db) as con:
        row = drift_row(con, day) or {}
    if not row:
        log.warning("run_drift 뒤 drift 표에 %s 기록이 없습니다 (④ 확인 필요)", day)
    return {**target, "detected": detected, "drift_share": row.get("drift_share"),
            "report_path": row.get("report_path")}


def notify_drift(result: dict, tag: str | None = None) -> dict:
    return notify("drift", checks.drift_message(result["day"], result.get("drift_share"), cfg.S.drift_threshold),
                  tag=tag or f"검사 {result['day']}")


def drift_once(conf: dict | None = None, now: datetime | None = None) -> dict | None:
    target = pick_day(conf, now)
    if target is None:
        return None
    result = run_drift(target)
    if result["detected"]:
        notify_drift(result, tag=f"검사 {result['day']} {iso(utcnow())}")
        result["train"] = train_flow(tag=f"재학습 {result['day']}")
    return result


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


def loop(stop_after: int | None = None) -> None:
    s = cfg.S
    log.info("순수 Python 스케줄러 시작: %s", s.summary())
    next_drift = utcnow()
    rounds = 0
    while stop_after is None or rounds < stop_after:
        rounds += 1
        started = utcnow()
        _with_retries("monitor.check_api_health", monitor_once)
        if s.drift_every and started >= next_drift:
            _with_retries("drift.run_drift", drift_once)
            next_drift = started + s.drift_every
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
    t.add_argument("--model-type", default="random_forest")
    sub.add_parser("bad-model", help="시연용 나쁜 모델 강제 투입 + /reload")
    sub.add_parser("loop", help="순수 Python 스케줄러 (Airflow 대신)")
    a = p.parse_args(argv)
    if a.cmd == "monitor":
        out = monitor_once()
    elif a.cmd == "drift":
        out = drift_once({"day": a.day} if a.day else None)
    elif a.cmd == "train":
        out = train_flow(a.model_type)
    elif a.cmd == "bad-model":
        out = bad_model()
    else:
        loop()
        return 0
    print(json.dumps(out, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
