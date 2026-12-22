"""실제 Slack 으로 [이상]·[롤백] 알림을 받아 보는 시연 (강사 피드백 2차 1).

    docker compose -f compose.slack.yml run --rm --build slack-live

.env 의 Slack 웹훅만 있으면 된다. 데이터 파일·Airflow·돌고 있는 서비스는 필요 없다.
운영과 섞이지 않게 임시 폴더에 운영 DB·MLflow·② API 를 따로 띄우고, 끝나면 지운다 (운영 DB·champion 은 그대로).

순서 (약 4분)
  ① 최초 모델 학습·등록 → ② API 실행 → 실제 장애 구간 블록 송신 → [이상] 이 Slack 에 도착
  → 나쁜 모델 투입 → [롤백] 이 Slack 에 도착 → API 가 직전 버전으로 돌아옴
모두 운영과 같은 코드다 (training.registry · api.main · jobs.monitor_once · notify). DAG 대신 이 파일이 30초마다 감시를 부른다.
블록은 HDFS_v1 실제 블록 표본이다 (slacklive_blocks.csv.gz: 학습 10,000개 + 배치 3 장애 구간 4,800개).

기록: reports/slack-live/<시각>/RUN.md · alerts.json · alert_delivery.json · api_versions.jsonl · summary.json
웹훅 주소는 화면에도 기록에도 남기지 않는다.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import logging
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "dags") not in sys.path:
    sys.path.insert(0, str(ROOT / "dags"))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common import fullrun  # noqa: E402

BLOCKS = Path(__file__).with_name("slacklive_blocks.csv.gz")
FEATURES = [f"E{i}" for i in range(1, 30)]
RATE = 20          # 초당 블록 수 (30초 창에 약 600건)
SLACK = "실제 Slack"


def load_blocks() -> tuple[list[dict], list[dict]]:
    """(학습 블록, 보낼 블록)"""
    with gzip.open(BLOCKS, "rt", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    return [r for r in rows if r["part"] == "train"], [r for r in rows if r["part"] == "live"]


def write_train(rows: list[dict], path: Path) -> None:
    """① 이 읽는 학습 파일 모양(BlockId, Label=Success/Fail, Type, E1~E29)으로 쓴다."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["BlockId", "Label", "Type", *FEATURES])
        for r in rows:
            w.writerow([r["block_id"], "Fail" if r["label"] == "1" else "Success", "", *(r[k] for k in FEATURES)])


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def isolate(work: Path, port: int) -> None:
    """이 프로세스와 API 가 임시 폴더만 쓰게 한다. 설정 모듈을 읽기 전에 부른다."""
    for key in ("DB_PATH", "HUB_URL", "HUB_DASH_KEY", "CF_API_TOKEN", "LOCAL_MODEL_PATH", "ALWAYS_ON", "MONITOR_EVERY_SEC",
                "ALERT_WINDOW_SEC", "ALERT_COOLDOWN_SEC", "ALERT_RATE", "ALERT_MIN_ANOMALIES", "ROLLBACK_RATE", "ROLLBACK_CYCLES"):
        os.environ.pop(key, None)
    os.environ.update(DEMO_MODE="1", PROJECT_DIR=str(ROOT), DATA_DIR=str(work / "data"), OPS_DB=str(work / "ops.db"),
                      MLFLOW_TRACKING_URI=f"sqlite:///{(work / 'mlflow.db').as_posix()}", MODEL_NAME="hdfs-anomaly",
                      MODEL_ALIAS="champion", API_URL=f"http://127.0.0.1:{port}", MLFLOW_DISABLE_AGENT_HINT="1")
    if not os.getenv("SMTP_USER"):
        os.environ["SMTP_HOST"] = "-"      # 실제 메일 계정이 없으면 보내지 않고 '설정 없음' 으로 기록


class Sender(threading.Thread):
    """실제 블록을 초당 RATE 건으로 ② API 에 보낸다. 끝에 닿으면 처음부터 다시."""

    def __init__(self, api: fullrun.Http, rows: list[dict]):
        super().__init__(daemon=True)
        self.api, self.rows, self.stop, self.sent, self.failed = api, rows, threading.Event(), 0, 0

    def run(self):
        at, size = 0, RATE // 2
        while not self.stop.is_set():
            began = time.monotonic()
            part = [self.rows[(at + i) % len(self.rows)] for i in range(size)]
            at += size
            items = [{"block_id": r["block_id"], "batch": None, "counts": {k: int(r[k]) for k in FEATURES}} for r in part]
            try:
                self.api.call("POST", "/predict/batch", {"save": True, "items": items})
                self.sent += size
            except Exception:
                self.failed += size
            self.stop.wait(max(0.0, size / RATE - (time.monotonic() - began)))


def monitor_loop(jobs, stop: threading.Event, log: fullrun.Log) -> None:
    """monitor_dag 대신 30초 경계마다 감시 한 번. 방금 끝난 창을 센다."""
    while not stop.wait(30 - time.time() % 30 + 1):
        try:
            jobs.monitor_once()
        except Exception as e:
            log("monitor", f"감시 실패: {type(e).__name__}: {e}")


def report(out: Path, summary: dict, alerts: list[dict], deliveries: list[dict]) -> str:
    took = summary.get("rollback_time")
    real = [d for d in deliveries if d["status"] == "delivered" and str(d["detail"]).endswith(SLACK)]
    kinds = {k: sum(d["kind"] == k for d in real) for k in ("anomaly", "rollback")}
    L = ["# 실제 Slack 알림 시연", "",
         f"- 결과: **{'성공' if summary['ok'] else '실패'}** · 실제 Slack 에 [이상] {kinds['anomaly']}건, [롤백] {kinds['rollback']}건 도착",
         f"- 실행: {summary['started']} ~ {summary['ended']} (UTC)" + (f" · 커밋 `{summary['commit']}`" if summary["commit"] else ""),
         "- 모드: 시연 모드 · 감시 30초마다 · 판정 창 30초 · Airflow 없이 같은 감시 코드 실행 · 운영 DB·모델과 따로",
         "- 데이터: HDFS_v1 실제 블록 (배치 3 장애 구간 표본)", "",
         "## 어디서 받았나", "", *fullrun.receive_table(deliveries), "",
         "도착은 Slack 서버가 받았다고 응답한 것(HTTP 200)이다. 화면에 보인 것은 캡처로 남긴다.", "",
         "## 알림마다", "", "| 도착 시각(KST) | 채널 | 상태 | 걸린 시간 | 알림 |", "|---|---|---|---|---|"]
    text = {(a["ts"], a["kind"]): a["message"] for a in alerts}
    for d in deliveries:
        msg = str(text.get((d["alert_ts"], d["kind"]), d["title"])).replace("|", "/").replace("\n", " ")
        L.append(f"| {fullrun.kst(d['at']) if d['at'] else '-'} | {d['channel']} | {d['status']} | "
                 f"{str(d['elapsed_ms']) + ' ms' if d['status'] == 'delivered' else '-'} | {msg} |")
    L += ["", "## 롤백 소요 시간", ""]
    if took:
        L += [f"**{took['seconds']}초** (v{took['bad']} → v{took['back']})", "",
              f"- 시작: {took['from']} — {took['start']}", f"- 끝: {took['to']} — {took['end']}",
              f"- /model 을 {took['poll_sec']}초마다 읽어 그만큼 오차가 있다"]
    else:
        L.append("재지 못함")
    if summary.get("error"):
        L += ["", "## 오류", "", summary["error"]]
    body = "\n".join(L) + "\n"
    (out / "RUN.md").write_text(body, encoding="utf-8")
    return body


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="실제 Slack 으로 [이상]·[롤백] 받기")
    p.add_argument("--out", type=Path, default=ROOT / "reports" / "slack-live")
    p.add_argument("--limit", type=float, default=180, help="알림 하나를 기다리는 최대 초")
    p.add_argument("--allow-local", action="store_true", help="실제 Slack 이 아니어도 돌린다 (개발용)")
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")

    work = Path(tempfile.mkdtemp(prefix="slack-live-"))
    port = free_port()
    isolate(work, port)
    from common import jobs, notify, opsdb
    from common import settings as cfg
    s = cfg.reload()
    places = {r: notify.receiver(r, s) for r in ("alerts", "pipeline")}
    if not a.allow_local and set(places.values()) != {SLACK}:
        shutil.rmtree(work, ignore_errors=True)
        print("Slack 웹훅이 준비되지 않아 시작하지 않았습니다.\n"
              + "\n".join(f"  {k}: {v}" for k, v in places.items())
              + "\n.env 에 SLACK_WEBHOOK_URL=https://hooks.slack.com/services/… 한 줄을 넣고 다시 실행하세요. (주소는 채팅에 붙이지 마세요)")
        return 2

    started = fullrun.now()
    out = a.out / started.astimezone(fullrun.KST).strftime("%Y%m%d-%H%M%S")
    out.mkdir(parents=True, exist_ok=True)
    log = fullrun.Log(out)
    summary = {"ok": False, "commit": os.getenv("GIT_COMMIT", ""), "started": fullrun.iso(started), "receivers": places}
    api = fullrun.Http(f"http://127.0.0.1:{port}")
    watch, stop, sender, server = fullrun.VersionWatch(api, out), threading.Event(), None, None
    good = bad = None
    here = os.getcwd()
    try:
        train, live = load_blocks()
        write_train(train, work / "data" / "occurrence_split" / "train.csv")
        os.chdir(work)                      # MLflow 산출물(mlruns)이 저장소에 생기지 않게
        log("1/5", f"최초 모델 학습·등록 (실제 블록 {len(train):,}개)")
        from training import registry
        from training.train import train_and_register
        done = registry.evaluate_and_promote(train_and_register("random_forest", reason="실제 Slack 알림 시연")["version"])
        if done["action"] != "promote":
            raise RuntimeError(f"최초 모델이 심사를 통과하지 못함: {done['reason']}")
        api_log = (out / "api.log").open("w", encoding="utf-8")
        server = subprocess.Popen([sys.executable, "-m", "uvicorn", "api.main:app", "--app-dir", str(ROOT), "--host", "127.0.0.1",
                                   "--port", str(port), "--log-level", "warning"], cwd=work, stdout=api_log, stderr=api_log)
        good = fullrun.wait_until(lambda: (v := watch.version()) not in (None, "None") and v, 60, 1)
        if not good:
            raise RuntimeError("API 가 60초 안에 뜨지 않음 (api.log 확인)")
        watch.start()
        log("2/5", f"API v{good} 준비 · 실제 장애 구간 블록을 초당 {RATE}건 송신")
        with opsdb.opened(s.ops_db) as con:
            opsdb.ensure_alerts(con)
        sender = Sender(api, live)
        sender.start()
        threading.Thread(target=monitor_loop, args=(jobs, stop, log), daemon=True).start()

        def arrived(kind):
            rows = fullrun.db_rows(s.ops_db, "SELECT * FROM alert_delivery WHERE kind=? AND channel LIKE 'slack%'", (kind,))
            want = len({r for r in notify.ROUTES[kind] if r != "email"})
            return rows if len(rows) >= want else None

        def expect(step, kind, name):
            rows = fullrun.wait_until(lambda: arrived(kind), a.limit, 1)
            if not rows:
                raise RuntimeError(f"{name} 알림이 {int(a.limit)}초 안에 나가지 않음")
            lost = [r for r in rows if r["status"] != "delivered"]
            if lost:
                raise RuntimeError(f"{name} 알림이 Slack 에 도착하지 못함: {lost[0]['status']} {lost[0]['detail']}")
            log(step, f"{name} 도착: {rows[-1]['detail']} · {rows[-1]['elapsed_ms']} ms · {fullrun.kst(rows[-1]['at'])} KST")

        expect("3/5", "anomaly", "[이상]")
        jobs.bad_model()
        bad = fullrun.wait_until(lambda: (v := watch.version()) not in (good, None, "None") and v, 60, 1)
        log("4/5", f"나쁜 모델 투입: API v{good} → v{bad}")
        expect("5/5", "rollback", "[롤백]")
        if not fullrun.wait_until(lambda: fullrun.rollback_time(watch.rows, good, bad), 60, 1):
            raise RuntimeError("API 가 직전 버전으로 돌아오지 않음")
        log("5/5", f"API v{bad} → v{watch.version()} 복귀 확인")
        summary["ok"] = True
    except KeyboardInterrupt:
        summary["error"] = "사용자가 멈춤"
    except Exception as e:
        summary["error"] = f"{type(e).__name__}: {e}"
        log("error", summary["error"])
    finally:
        stop.set()
        watch.stop.set()
        if sender:
            sender.stop.set()
            sender.join(10)
            summary["sent"], summary["send_failed"] = sender.sent, sender.failed
        if server:
            server.terminate()
            try:
                server.wait(10)
            except subprocess.TimeoutExpired:
                server.kill()
        os.chdir(here)
        summary["ended"] = fullrun.iso(fullrun.now())
        summary["rollback_time"] = fullrun.rollback_time(watch.rows, good, bad)
        alerts, deliveries = [], []
        if s.ops_db.exists():
            alerts = fullrun.db_rows(s.ops_db, "SELECT * FROM alerts ORDER BY rowid")
            deliveries = fullrun.db_rows(s.ops_db, "SELECT * FROM alert_delivery ORDER BY rowid")
        for name, rows in (("alerts", alerts), ("alert_delivery", deliveries), ("summary", summary)):
            (out / f"{name}.json").write_text(json.dumps(rows, ensure_ascii=False, indent=1), encoding="utf-8")
        body = report(out, summary, alerts, deliveries)
        shutil.rmtree(work, ignore_errors=True)
    print("\n" + body + f"\n기록: {out}")
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
