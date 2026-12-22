"""Airflow 전체 흐름을 한 번 돌리고 실행 기록을 한 폴더에 남긴다 (3팀 4차 피드백 1차 최우선).

같은 실행에서 이어지는 것:
  최초 모델(train_dag) → 배치 1 송신 → [이상] 알림(monitor_dag) → 드리프트 감지(drift_dag)
  → 확정 라벨 대기 → 후보 평가 → 승격/거부 → API 버전 확인(train_dag, 실행 ID drift__<drift_dag 실행 ID>)
  → 나쁜 모델 투입 → 경보 비율 급증 → 롤백(monitor_dag) → API 버전 복귀
알림은 운영 DB alerts·alert_delivery(채널별 결과·응답 시각)와, 있으면 수신 쪽 기록(MailHog API·로컬 수신기)으로 남긴다.

표준 라이브러리만 쓴다 (서버 호스트의 python3 로 돈다). ①④ 코드가 필요한 단계는 --py 로 그 환경의 파이썬을 준다.

    # 로컬 (이 저장소 dev 실행): 모든 것이 한 PC
    python dags/common/fullrun.py --airflow http://127.0.0.1:8080 --api http://127.0.0.1:8000 \\
        --ops-db run/db/ops.db --out docs/evidence/fullrun-local --py run/venv/bin/python

    # 서버 (compose Airflow + k3s API): ①④ 단계는 Airflow 컨테이너 안에서
    python3 dags/common/fullrun.py --airflow http://127.0.0.1:8080 --api http://127.0.0.1:30800 \\
        --ops-db db/ops.db --out docs/evidence/fullrun-server --mailhog http://127.0.0.1:8025 \\
        --py "docker compose -f compose.airflow.yml exec -T -w /opt/project airflow-scheduler python"

Airflow 계정은 환경변수 AIRFLOW_USER·AIRFLOW_PASSWORD 에서 읽는다 (비밀번호는 기록에 남기지 않는다).
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import re
import shlex
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
KST = timezone(timedelta(hours=9))
DAGS = ("monitor_dag", "drift_dag", "train_dag", "cleanup_dag", "export_dag", "hubpush_dag")


def now() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def parse(text: str | None) -> datetime | None:
    """ISO 시각 (MailHog 의 나노초 9자리·Z 도). 못 읽으면 None."""
    if not text:
        return None
    s = re.sub(r"(\.\d{6})\d+", r"\1", str(text).strip().replace("Z", "+00:00"))
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt


def kst(text: str | None) -> str:
    dt = parse(text)
    if dt is None:
        return str(text or "")
    return dt.astimezone(KST).strftime("%H:%M:%S")


class Log:
    """진행 기록: 화면에 찍고 steps.jsonl 에도 남긴다."""

    def __init__(self, out: Path):
        self.path = out / "steps.jsonl"
        self.rows: list[dict] = []

    def __call__(self, step: str, text: str, **extra):
        row = {"at": iso(now()), "step": step, "text": text, **extra}
        self.rows.append(row)
        print(f"[{kst(row['at'])} KST] {step}: {text}", flush=True)
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


class Http:
    def __init__(self, base: str, user: str = "", password: str = "", timeout: float = 15):
        self.base, self.timeout = base.rstrip("/"), timeout
        self.auth = ("Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()) if user else ""

    def call(self, method: str, path: str, body: dict | None = None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        if self.auth:
            req.add_header("Authorization", self.auth)
        with urllib.request.urlopen(req, timeout=self.timeout) as res:
            text = res.read().decode() or "{}"
            return res.status, json.loads(text)

    def get(self, path: str):
        return self.call("GET", path)[1]


class Airflow:
    def __init__(self, http: Http):
        self.h = http

    def paused(self, dag: str) -> bool:
        return bool(self.h.get(f"/api/v1/dags/{dag}")["is_paused"])

    def pause(self, dag: str, paused: bool):
        self.h.call("PATCH", f"/api/v1/dags/{dag}?update_mask=is_paused", {"is_paused": paused})

    def trigger(self, dag: str, run_id: str, conf: dict) -> str:
        return self.h.call("POST", f"/api/v1/dags/{dag}/dagRuns", {"dag_run_id": run_id, "conf": conf})[1]["dag_run_id"]

    def runs(self, dag: str, since: datetime) -> list[dict]:
        q = urllib.parse.urlencode({"start_date_gte": iso(since), "limit": 100, "order_by": "start_date"})
        return self.h.get(f"/api/v1/dags/{dag}/dagRuns?{q}")["dag_runs"]

    def run(self, dag: str, run_id: str) -> dict:
        return self.h.get(f"/api/v1/dags/{dag}/dagRuns/{urllib.parse.quote(run_id, safe='')}")

    def tasks(self, dag: str, run_id: str) -> list[dict]:
        return self.h.get(f"/api/v1/dags/{dag}/dagRuns/{urllib.parse.quote(run_id, safe='')}/taskInstances")[
            "task_instances"]

    def wait(self, dag: str, run_id: str, limit: float, log: Log) -> dict:
        end = time.time() + limit
        while time.time() < end:
            try:
                r = self.run(dag, run_id)
            except urllib.error.HTTPError as e:
                if e.code != 404:
                    raise
                r = {"state": "none"}
            if r.get("state") in ("success", "failed"):
                return r
            time.sleep(5)
        log("wait", f"{dag}/{run_id} 가 {int(limit)}초 안에 끝나지 않음")
        return self.run(dag, run_id)


class VersionWatch(threading.Thread):
    """② API 가 쓰는 모델 버전을 2초마다 읽어 바뀔 때만 api_versions.jsonl 에 남긴다."""

    def __init__(self, api: Http, out: Path):
        super().__init__(daemon=True)
        self.api, self.path, self.stop = api, out / "api_versions.jsonl", threading.Event()
        self.rows: list[dict] = []
        self.last = object()

    def version(self) -> str | None:
        try:
            body = self.api.get("/model")
            return str(body.get("version") or body.get("model_version"))
        except Exception:
            return None

    def run(self):
        while not self.stop.is_set():
            v = self.version()
            if v != self.last:
                row = {"at": iso(now()), "version": v}
                self.rows.append(row)
                with self.path.open("a", encoding="utf-8") as f:
                    f.write(json.dumps(row) + "\n")
                self.last = v
            self.stop.wait(2)


def py(args, code: list[str], env: dict | None = None, log: Log | None = None, step: str = "py") -> str:
    """①④·③ 코드를 그 환경의 파이썬으로 (로컬 venv 또는 Airflow 컨테이너)."""
    cmd = shlex.split(args.py) + code
    res = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, env={**os.environ, **(env or {})})
    tail = (res.stdout + res.stderr).strip().splitlines()[-5:]
    if log:
        log(step, f"{' '.join(code[:3])}… → 종료 코드 {res.returncode}", output=tail)
    if res.returncode != 0:
        raise RuntimeError(f"{code} 실패: {tail}")
    return res.stdout


SENDERS: dict[subprocess.Popen, bool] = {}   # 돌고 있는 송신기 → 우리가 멈췄는지


def stop_senders(log: Log, wait: float = 10) -> int:
    """아직 돌고 있는 송신기를 멈춘다. 기록이 끝난 뒤에도 운영 API 로 계속 보내지 않게."""
    left = [p for p in list(SENDERS) if p.poll() is None]
    for p in left:
        SENDERS[p] = True
        p.terminate()
    for p in left:
        try:
            p.wait(wait)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
    if left:
        log("send", f"아직 보내던 송신기 {len(left)}개를 멈춤")
    return len(left)


def send(args, batch: int, log: Log, limit: int | None = None, label_delay: float = 0) -> dict:
    """② 송신기 (streamer/send.py) 로 배치 하나를 보낸다. 정답은 label_delay 초 늦게 labels 표에."""
    cmd = shlex.split(args.send_python) + ["streamer/send.py", "--batch", str(batch), "--rate", str(args.rate), "--api", args.api, "--label-delay", str(label_delay)]
    if limit:
        cmd += ["--limit", str(limit)]
    started = now()
    log("send", f"배치 {batch} 송신 시작 ({limit or '전부'}건, 초당 {args.rate}, 정답 {label_delay}초 늦게)")
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                            env={**os.environ, "OPS_DB": str(args.ops_db)})
    SENDERS[proc] = False
    stdout, stderr = proc.communicate()
    stopped = SENDERS.pop(proc)
    tail = (stdout + stderr).strip().splitlines()[-4:]
    log("send", f"배치 {batch} 송신 " + ("중간에 멈춤" if stopped else f"끝 (종료 코드 {proc.returncode})"), output=tail,
        seconds=round((now() - started).total_seconds(), 1))
    if proc.returncode != 0 and not stopped:
        raise RuntimeError(f"송신 실패: {tail}")
    return {"batch": batch, "started": iso(started), "ended": iso(now()), "output": tail, "stopped": stopped}


def db_rows(path: Path, sql: str, args=()) -> list[dict]:
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in con.execute(sql, args)]
    except sqlite3.OperationalError:
        return []
    finally:
        con.close()


def wait_until(check, limit: float, every: float = 5):
    end = time.time() + limit
    while time.time() < end:
        got = check()
        if got:
            return got
        time.sleep(every)
    return None


# ── 단계 ──────────────────────────────────────────────────────

def step_initial(args, af: Airflow, watch: VersionWatch, log: Log, stamp: str) -> dict:
    """champion 이 없으면 train_dag 로 최초 모델(auto)을 만들고, ④ 최초 기록·드리프트 기준을 붙인다."""
    ver = watch.version()
    if ver not in (None, "None"):
        log("initial", f"API 가 이미 v{ver} 를 쓰고 있어 최초 학습은 건너뜀")
        return {"skipped": True, "version": ver}
    af.pause("train_dag", False)
    run_id = af.trigger("train_dag", f"fullrun__initial__{stamp}", {"reason": "initial"})
    log("initial", f"train_dag {run_id} 실행 (최초 모델, auto)")
    r = af.wait("train_dag", run_id, args.train_limit, log)
    log("initial", f"train_dag {run_id} → {r.get('state')}")
    if r.get("state") != "success":
        raise RuntimeError("최초 학습 실패")
    ver = watch.version()
    py(args, ["-c", "import sys; from monitoring import record; record.log_initial(sys.argv[1])", ver], log=log,
       step="initial")
    py(args, ["-m", "monitoring.baseline", "--model-version", ver, "--out", f"reports/baseline_v{ver}", "--mlflow"],
       log=log, step="initial")
    return {"run_id": run_id, "version": ver}


def step_batch1(args, af: Airflow, watch: VersionWatch, log: Log, since: datetime) -> dict:
    """배치 1 을 다 보내고, 드리프트 감지 → 재학습 → API 확인이 끝날 때까지 기다린다."""
    for dag in ("monitor_dag", "drift_dag", "train_dag"):
        af.pause(dag, False)
    log("batch1", "monitor_dag·drift_dag·train_dag 켬")
    before = watch.version()
    sent = send(args, 1, log, label_delay=args.label_delay)

    def drift_train():
        runs = [r for r in af.runs("train_dag", since) if r["dag_run_id"].startswith("drift__")]
        return runs[-1] if runs else None

    train = wait_until(drift_train, args.drift_limit)
    out = {"send": sent, "version_before": before}
    if train is None:
        log("batch1", f"{int(args.drift_limit)}초 안에 드리프트로 시작한 train_dag 가 없음 (감지 안 됨)")
        checks = db_rows(args.ops_db, "SELECT ts, batch, drift_share, detected FROM drift ORDER BY rowid")
        out["drift_detected"] = False
        out["drift_checks"] = checks
        if args.fallback_manual:
            run_id = af.trigger("train_dag", f"manual__batch1__{since:%H%M%S}", {"reason": "manual", "batch": "1"})
            log("batch1", f"감지되지 않아 train_dag 를 conf batch=1 로 손 실행: {run_id} (드리프트 연결은 없음)")
            train = {"dag_run_id": run_id}
    else:
        out["drift_detected"] = True
        log("batch1", f"드리프트로 시작한 train_dag {train['dag_run_id']}")
    if train:
        r = af.wait("train_dag", train["dag_run_id"], args.train_limit, log)
        log("batch1", f"train_dag {train['dag_run_id']} → {r.get('state')}")
        out["train_run"] = train["dag_run_id"]
        out["train_state"] = r.get("state")
    out["version_after"] = watch.version()
    return out


def step_rollback(args, af: Airflow, watch: VersionWatch, log: Log) -> dict:
    """나쁜 모델을 넣고 배치 2 일부를 보내 롤백 → API 버전 복귀까지."""
    af.pause("drift_dag", True)   # 배치 2 는 일부만 보내므로 드리프트 검사·재학습은 멈춘다
    log("rollback", "drift_dag 멈춤 (배치 2 는 일부만 보냄)")
    good = watch.version()
    started = now()
    py(args, ["dags/common/jobs.py", "bad-model"], log=log, step="rollback")
    bad = wait_until(lambda: (v := watch.version()) not in (good, None, "None") and v, 60, 2)
    log("rollback", f"나쁜 모델 투입: API v{good} → v{bad}")
    sender = threading.Thread(target=send, args=(args, 2, log), kwargs={"limit": args.bad_rows}, daemon=True)
    sender.start()

    def rolled():
        rows = db_rows(args.ops_db, "SELECT ts, message FROM alerts WHERE kind='rollback' AND ts >= ? ORDER BY rowid",
                       (started.isoformat(timespec="seconds"),))
        return rows[-1] if rows else None

    alert = wait_until(rolled, args.rollback_limit)
    back = wait_until(lambda: watch.version() == good and good, 60, 2)
    sender.join(timeout=args.rollback_limit)
    if sender.is_alive():   # 느린 환경에서는 다 못 보낸다. 롤백 확인은 끝났으니 멈춘다
        stop_senders(log)
        sender.join(timeout=10)
    log("rollback", f"롤백 알림 {'있음' if alert else '없음'} · API 버전 {watch.version()} (원래 v{good})",
        alert=alert)
    return {"good": good, "bad": bad, "alert": alert, "api_back": bool(back), "started": iso(started)}


ROLLBACK_FROM = "나쁜 모델이 API(/model)에 처음 보인 시각"
ROLLBACK_TO = "API(/model)가 직전 버전으로 돌아온 것이 처음 보인 시각"


def rollback_time(versions: list[dict], good: str | None, bad: str | None) -> dict | None:
    """롤백 소요 시간 (피드백 2차 2). 시작과 끝은 늘 ROLLBACK_FROM → ROLLBACK_TO 다.
    알림 시각이나 화면에 찍힌 초끼리 빼지 않고 api_versions.jsonl 의 밀리초 시각으로 잰다. 못 재면 None."""
    if good is None or bad is None:
        return None
    start = None
    for row in versions:
        if start is None and row["version"] == str(bad):
            start = row["at"]
        elif start is not None and row["version"] == str(good):
            sec = (datetime.fromisoformat(row["at"]) - datetime.fromisoformat(start)).total_seconds()
            return {"from": ROLLBACK_FROM, "to": ROLLBACK_TO, "bad": str(bad), "back": str(good),
                    "start": start, "end": row["at"], "seconds": round(sec, 1), "poll_sec": 2}
    return None


def receive_table(deliveries: list[dict]) -> list[str]:
    """채널마다 받는 곳·보낸 수·도착 수·응답까지 걸린 시간 (피드백 2차 1). 받는 곳은 notify 가 detail 끝에 적는다."""
    places = ("실제 Slack", "실제 메일 서버", "로컬 수신기", "시험 메일함", "Slack 이 아닌 주소")
    rows: dict = {}
    for d in deliveries:
        last = str(d.get("detail") or "").split(" · ")[-1]
        place = "설정 없음" if d.get("status") == "not_configured" else last if last in places else "모름"
        rows.setdefault((d.get("channel"), place), []).append(d)
    out = ["| 채널 | 받는 곳 | 보냄 | 도착 | 보낸 때 → 응답 (평균 · 최대) |", "|---|---|---|---|---|"]
    for (channel, place), ds in rows.items():
        took = [d["elapsed_ms"] for d in ds if d.get("status") == "delivered" and d.get("elapsed_ms") is not None]
        span = f"{sum(took) / len(took):.0f} ms · {max(took)} ms" if took else "-"
        out.append(f"| {channel} | {place} | {sum(d.get('status') != 'not_configured' for d in ds)} | "
                   f"{sum(d.get('status') == 'delivered' for d in ds)} | {span} |")
    return out


def collect(args, af: Airflow, watch: VersionWatch, log: Log, since: datetime, out: Path, summary: dict) -> None:
    runs = {}
    for dag in DAGS:
        try:
            rs = af.runs(dag, since)
        except Exception as e:
            log("collect", f"{dag} 실행 목록을 못 읽음: {e}")
            continue
        for r in rs:
            tis = af.tasks(dag, r["dag_run_id"])
            r["tasks"] = [{k: t.get(k) for k in ("task_id", "state", "start_date", "end_date", "try_number")}
                          for t in tis]
        runs[dag] = rs
    (out / "airflow_runs.json").write_text(json.dumps(runs, ensure_ascii=False, indent=1), encoding="utf-8")
    start = since.isoformat(timespec="seconds")
    tables = {
        "alerts": db_rows(args.ops_db, "SELECT * FROM alerts WHERE ts >= ? ORDER BY rowid", (start,)),
        "alert_delivery": db_rows(args.ops_db, "SELECT * FROM alert_delivery WHERE alert_ts >= ? ORDER BY rowid",
                                  (start,)),
        "alert_timing": db_rows(args.ops_db, "SELECT * FROM alert_timing WHERE decided_at >= ? ORDER BY rowid",
                                (start,)),
        "retrain_runs": db_rows(args.ops_db, "SELECT * FROM retrain_runs WHERE checked_at >= ? ORDER BY rowid",
                                (start,)),
        "drift": db_rows(args.ops_db, "SELECT ts, batch, drift_share, detected, report_path FROM drift ORDER BY rowid"),
    }
    for name, rows in tables.items():
        (out / f"{name}.json").write_text(json.dumps(rows, ensure_ascii=False, indent=1), encoding="utf-8")
    received = []
    if args.mailhog:   # MailHog·Mailpit: 메일 서버가 받은 시각
        mail = Http(args.mailhog)
        try:      # MailHog
            items = mail.get("/api/v2/messages?limit=200").get("items", [])
            got = [{"channel": "email", "received_at": m.get("Created"),
                    "subject": (m.get("Content", {}).get("Headers", {}).get("Subject") or [""])[0]} for m in items]
        except Exception:
            try:  # Mailpit (ARM 서버)
                items = mail.get("/api/v1/messages?limit=200").get("messages", [])
                got = [{"channel": "email", "received_at": m.get("Created"), "subject": m.get("Subject", "")}
                       for m in items]
            except Exception as e:
                got = []
                log("collect", f"메일함(MailHog·Mailpit)을 못 읽음: {type(e).__name__}")
        received += [m for m in got if (parse(m["received_at"]) or since) >= since]
    for path in args.receiver_log or []:   # 로컬 수신기 (Slack·SMTP 흉내) 가 받은 시각
        p = Path(path)
        if p.exists():
            received += [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()]
    (out / "received.json").write_text(json.dumps(received, ensure_ascii=False, indent=1), encoding="utf-8")
    write_report(out, summary, runs, tables, received, watch.rows, log.rows)


def write_report(out: Path, summary: dict, runs: dict, t: dict, received: list, versions: list, steps: list) -> None:
    L = [f"# Airflow 전체 흐름 실행 기록 — {summary['label']}", "",
         f"- 커밋 `{summary['commit']}` · 시작 {summary['started']} · 끝 {summary['ended']} (UTC)",
         f"- 커밋 안 한 변경: {', '.join(summary.get('local_changes') or []) or '없음'}",
         f"- 설정: {summary.get('settings', '')}", ""]
    L += ["## 단계", "", "| 시각(KST) | 단계 | 내용 |", "|---|---|---|"]
    L += [f"| {kst(s['at'])} | {s['step']} | {s['text']} |" for s in steps]
    L += ["", "## DAG 실행 (Run ID)", "", "| DAG | Run ID | 상태 | 시작(KST) | 끝(KST) | 태스크 |", "|---|---|---|---|---|---|"]
    for dag, rs in runs.items():
        for r in rs:
            if dag == "monitor_dag" and all(x["state"] in ("skipped", "success") for x in r.get("tasks", [])) and not any(
                    x["task_id"] in ("send_alert", "rollback") and x["state"] == "success" for x in r.get("tasks", [])):
                continue   # 아무 일 없던 감시 주기는 줄 수만
            tasks = ", ".join(f"{x['task_id']}={x['state']}" for x in r.get("tasks", []))
            L.append(f"| {dag} | `{r['dag_run_id']}` | {r['state']} | {kst(r.get('start_date'))} | "
                     f"{kst(r.get('end_date'))} | {tasks} |")
    quiet = sum(1 for r in runs.get("monitor_dag", []))
    L += ["", f"monitor_dag 는 모두 {quiet}번 돌았다 (알림·롤백이 없던 주기는 표에서 뺌).", ""]
    L += ["## 재학습 흐름 (retrain_runs: 드리프트 감지 → 라벨 대기 → 후보 평가 → 승격/거부 → API 확인)", "",
          "| train_dag Run ID | 부른 drift_dag | 배치 | 후보 | 결정 | champion | API 버전 | 일치 | 확인(KST) |",
          "|---|---|---|---|---|---|---|---|---|"]
    L += [f"| `{r['run_id']}` | `{r.get('drift_run_id') or '-'}` | {r.get('batch')} | v{r.get('candidate')} | "
          f"{r.get('decision')} | v{r.get('champion')} | v{r.get('api_version')} | {'✅' if r.get('api_ok') else '❌'} | "
          f"{kst(r.get('checked_at'))} |" for r in t["retrain_runs"]]
    L += ["", "## 알림과 도착 (alerts · alert_delivery)", "",
          "| 보낸 시각(KST) | 종류 | 문구 | 채널 | 결과 | 응답 시각(KST) | ms |", "|---|---|---|---|---|---|---|"]
    by_alert: dict = {}
    for d in t["alert_delivery"]:
        by_alert.setdefault((d["alert_ts"], d["kind"]), []).append(d)
    for a in t["alerts"]:
        ds = by_alert.get((a["ts"], a["kind"]), [{}])
        for i, d in enumerate(ds):
            msg = a["message"] if i == 0 else "″"
            L.append(f"| {kst(a['ts']) if i == 0 else ''} | {a['kind'] if i == 0 else ''} | {msg[:110]} | "
                     f"{d.get('channel', '')} | {d.get('status', '')} | {kst(d.get('at'))} | {d.get('elapsed_ms', '')} |")
    if received:
        L += ["", "## 받는 쪽에 도착한 기록", "", "| 받은 시각(KST) | 채널 | 내용 |", "|---|---|---|"]
        L += [f"| {kst(r.get('received_at'))} | {r.get('channel')} | {str(r.get('subject') or r.get('text', ''))[:110]} |"
              for r in sorted(received, key=lambda r: str(r.get("received_at")))]
    if t["alert_delivery"]:
        L += ["", "## 알림을 받은 환경", "", f"- {summary.get('settings', '')}", ""] + receive_table(t["alert_delivery"])
    took = summary.get("rollback_time")
    if took:
        L += ["", "## 롤백 소요 시간", "",
              f"**{took['seconds']}초** (v{took['bad']} → v{took['back']})", "",
              f"- 시작: {took['from']} — {took['start']}", f"- 끝: {took['to']} — {took['end']}",
              f"- /model 을 {took['poll_sec']}초마다 읽어 그만큼 오차가 있다"]
    L += ["", "## API 모델 버전 변화 (2초마다 /model)", "", "| 시각(KST) | 버전 |", "|---|---|"]
    L += [f"| {kst(v['at'])} | {v['version']} |" for v in versions]
    L += ["", "## 결과", ""] + [f"- {k}: {json.dumps(v, ensure_ascii=False)[:400]}" for k, v in summary["result"].items()]
    (out / "RUN.md").write_text("\n".join(L) + "\n", encoding="utf-8")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Airflow 전체 흐름 실행 기록 (피드백 1차 최우선)")
    p.add_argument("--airflow", required=True)
    p.add_argument("--api", required=True)
    p.add_argument("--ops-db", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--py", default=sys.executable, help="①④·③ 코드를 돌릴 파이썬 (서버: docker compose … exec -T … python)")
    p.add_argument("--send-python", default=sys.executable, help="② 송신기를 돌릴 파이썬")
    p.add_argument("--mailhog", "--mailbox", dest="mailhog", default="", help="MailHog/Mailpit 주소 (받은 시각을 읽는다)")
    p.add_argument("--receiver-log", action="append", help="로컬 수신기 기록 (jsonl, received_at·channel·text)")
    p.add_argument("--label", default="")
    p.add_argument("--rate", type=float, default=300)
    p.add_argument("--label-delay", type=float, default=60, help="정답을 이만큼 늦게 (확정 라벨 대기 시연)")
    p.add_argument("--bad-rows", type=int, default=20000, help="나쁜 모델로 보낼 배치 2 앞부분 건수")
    p.add_argument("--drift-limit", type=float, default=900)
    p.add_argument("--train-limit", type=float, default=3600)
    p.add_argument("--rollback-limit", type=float, default=600)
    p.add_argument("--fallback-manual", action="store_true", help="드리프트가 감지되지 않으면 train_dag 를 batch=1 로 손 실행")
    p.add_argument("--steps", default="initial,batch1,rollback",
                   help="돌릴 단계 (collect 만 주면 실행 없이 지금까지의 기록만 모음 — 연결 확인용)")
    args = p.parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)
    log = Log(args.out)
    af = Airflow(Http(args.airflow, os.getenv("AIRFLOW_USER", "airflow"), os.getenv("AIRFLOW_PASSWORD", "")))
    api = Http(args.api)
    watch = VersionWatch(api, args.out)
    since = now() - timedelta(seconds=5)
    stamp = since.strftime("%Y%m%dT%H%M%S")
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    dirty = subprocess.run(["git", "diff", "--name-only", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.split()
    summary = {"label": args.label or stamp, "commit": commit, "local_changes": dirty, "started": iso(since), "result": {}}
    try:
        summary["settings"] = py(args, ["-c", "import sys; sys.path.insert(0, 'dags'); from common import settings as s; "
                                       "print(s.S.summary())"]).strip().splitlines()[-1]
    except Exception as e:
        summary["settings"] = f"(읽지 못함: {e})"
    log("start", f"커밋 {commit}" + (f" + 커밋 안 한 변경 {', '.join(dirty)}" if dirty else "")
        + f" · Airflow {args.airflow} · API {args.api}")
    before = {}
    for dag in ("monitor_dag", "drift_dag", "train_dag"):   # 끝나면 이 상태로 되돌린다 (서버 24시간 감시를 끄지 않게)
        try:
            before[dag] = af.paused(dag)
        except Exception as e:
            log("start", f"{dag} 상태를 못 읽음: {e}")
    summary["paused_before"] = before
    watch.start()
    code = 0
    try:
        for step in [s.strip() for s in args.steps.split(",") if s.strip() and s.strip() != "collect"]:
            fn = {"initial": lambda: step_initial(args, af, watch, log, stamp),
                  "batch1": lambda: step_batch1(args, af, watch, log, since),
                  "rollback": lambda: step_rollback(args, af, watch, log)}[step]
            summary["result"][step] = fn()
    except Exception as e:
        log("error", f"{type(e).__name__}: {e}")
        summary["result"]["error"] = f"{type(e).__name__}: {e}"
        code = 1
    finally:
        stop_senders(log)   # 오류·Ctrl+C 로 끝나도 송신기를 남기지 않는다
        time.sleep(4)
        watch.stop.set()
        summary["ended"] = iso(now())
        done = summary["result"].get("rollback") or {}
        summary["rollback_time"] = rollback_time(watch.rows, done.get("good"), done.get("bad"))
        for dag, was in before.items():   # 실행 전 켜짐·꺼짐 그대로
            try:
                af.pause(dag, was)
            except Exception as e:
                log("end", f"{dag} 를 {'멈춤' if was else '켬'} 으로 되돌리지 못함: {e}")
        log("end", "DAG 켜짐·꺼짐을 실행 전으로 되돌림: " + ", ".join(f"{d} {'멈춤' if w else '켬'}" for d, w in before.items()))
        collect(args, af, watch, log, since, args.out, summary)
        (args.out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1), encoding="utf-8")
        print(f"기록: {args.out / 'RUN.md'}")
    return code


if __name__ == "__main__":
    sys.exit(main())
