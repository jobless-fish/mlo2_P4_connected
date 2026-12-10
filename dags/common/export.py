"""⑤ 대시보드에 올릴 CSV 내보내기: alerts.csv(알림 이력) · dag_runs.csv(DAG 실행 상태).

열은 part5-dashboard 의 데이터 종류와 같다.
    alerts    ts, kind, message, sent_to
    dag_runs  dag_id, state, run_id, ts, try_number, reason

DAG 상태는 Airflow REST API(2.x /api/v1/dags/{id}/dagRuns)에서 읽는다. 연결이 안 되면
기획서 7-4 대로 alerts 표의 pipeline(실패) 알림으로 대신 만든다.

    python dags/common/export.py --out reports/automation
    (환경 변수 AIRFLOW_API_URL=http://localhost:8080, AIRFLOW_API_USER, AIRFLOW_API_PASSWORD)
"""
from __future__ import annotations

import base64
import csv
import json
import os
import re
import sqlite3
import sys
import urllib.parse
import urllib.request
from pathlib import Path

if __package__ in (None, ""):  # 파일을 직접 실행할 때
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import settings as cfg  # noqa: E402
from common.opsdb import ensure_alerts, opened  # noqa: E402

DAG_IDS = ("monitor_dag", "train_dag", "drift_dag")
ALERT_COLS = ["ts", "kind", "message", "sent_to"]
RUN_COLS = ["dag_id", "state", "run_id", "ts", "try_number", "reason"]


def alerts_rows(con: sqlite3.Connection, limit: int = 1000) -> list[dict]:
    ensure_alerts(con)
    rows = con.execute("SELECT ts, kind, message, sent_to FROM alerts ORDER BY rowid DESC LIMIT ?", (limit,))
    return [dict(r) for r in rows][::-1]


def fetch_dag_runs(base_url: str, user: str, password: str, dag_ids=DAG_IDS, limit: int = 50,
                   timeout: float = 5) -> list[dict]:
    """Airflow 2.x REST API 에서 DAG 별 최근 실행."""
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    out = []
    for dag_id in dag_ids:
        query = urllib.parse.urlencode({"order_by": "-execution_date", "limit": limit})
        req = urllib.request.Request(f"{base_url.rstrip('/')}/api/v1/dags/{dag_id}/dagRuns?{query}",
                                     headers={"Authorization": f"Basic {token}", "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as res:
            body = json.loads(res.read().decode("utf-8"))
        for r in body.get("dag_runs", []):
            conf = r.get("conf") or {}
            out.append({"dag_id": dag_id, "state": r.get("state") or "",
                        "run_id": r.get("dag_run_id") or "",
                        "ts": r.get("end_date") or r.get("start_date") or r.get("execution_date") or "",
                        "try_number": "",
                        "reason": conf.get("reason") or r.get("run_type") or ""})
    return out


FAIL_RE = re.compile(r"^\[실패\] (?P<dag>[\w.-]+?)\.(?P<task>[\w.-]+) · (?P<rest>.*)$")
RUN_RE = re.compile(r"실행 [\w.-]+/(?P<run>\S+)")


def runs_from_alerts(rows: list[dict]) -> list[dict]:
    """Airflow API 를 못 쓸 때: 실패 알림을 DAG 실행 상태로 바꾼다 (성공 실행은 알 수 없다)."""
    out = []
    for r in rows:
        m = FAIL_RE.match(r["message"]) if r["kind"] == "pipeline" else None
        if not m:
            continue
        run = RUN_RE.search(r["message"])
        out.append({"dag_id": m["dag"], "state": "failed", "run_id": run["run"] if run else "",
                    "ts": r["ts"], "try_number": "", "reason": f"{m['task']}: {m['rest'].split(' · ')[0]}"})
    return out


def write_csv(path: Path, cols: list[str], rows: list[dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    return len(rows)


def export(out_dir: Path, airflow_url: str = "", user: str = "", password: str = "") -> dict:
    with opened(cfg.S.ops_db) as con:
        alerts = alerts_rows(con)
    source = "alerts 표 (Airflow API 미사용)"
    runs = None
    if airflow_url:
        try:
            runs = fetch_dag_runs(airflow_url, user, password)
            source = "Airflow REST API"
        except Exception as error:
            source = f"alerts 표 (Airflow API 연결 실패: {type(error).__name__})"
    if runs is None:
        runs = runs_from_alerts(alerts)
    return {"alerts": write_csv(out_dir / "alerts.csv", ALERT_COLS, alerts),
            "dag_runs": write_csv(out_dir / "dag_runs.csv", RUN_COLS, runs),
            "dag_runs_source": source, "out": str(out_dir)}


def main(argv: list[str] | None = None) -> int:
    import argparse

    p = argparse.ArgumentParser(description="대시보드 등록용 alerts.csv·dag_runs.csv 만들기")
    p.add_argument("--out", default=str(cfg.S.project_dir / "reports" / "automation"))
    p.add_argument("--airflow-url", default=os.getenv("AIRFLOW_API_URL", ""))
    a = p.parse_args(argv)
    r = export(Path(a.out), a.airflow_url, os.getenv("AIRFLOW_API_USER", "airflow"),
               os.getenv("AIRFLOW_API_PASSWORD", "airflow"))
    print(f"알림 {r['alerts']}건 → {r['out']}/alerts.csv")
    print(f"DAG 실행 {r['dag_runs']}건 → {r['out']}/dag_runs.csv  (출처: {r['dag_runs_source']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
