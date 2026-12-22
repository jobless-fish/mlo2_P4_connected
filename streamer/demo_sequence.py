"""시연 대조: 정상 → 실제 이상 → 미지 템플릿 → 깨진 입력을 순서대로 /predict 에 보내고,
API 응답과 운영 DB(predictions·quarantine) 기록을 한 표로 대조한다 (12/21 강사 피드백 2, 평가서 2-5).

    python streamer/demo_sequence.py                 # 배치 1에서 단계마다 3블록
    python streamer/demo_sequence.py --per-step 5 --api http://localhost:8000

- 정상·실제 이상 블록은 batch_NN.csv 의 실제 블록이다 (정답 Success / Fail).
- 미지 템플릿은 정상 블록에 학습에 없는 E30 을 더한 것, 깨진 입력은 정상 블록의 E5 를 -1 로 바꾼 것이다.
  실제 HDFS 데이터에는 E1~E29 밖의 템플릿이 없어서 이렇게 만든다.
- 시연 블록은 block_id 앞에 `demo-` 를 붙이고 batch 를 비워 보낸다.
  ④ 재학습 데이터(배치 블록 id 로 찾음)·배치 지표에 섞이지 않는다.
- 결과: reports/part2/demo_sequence.md·.csv (모델 버전·감시 주기·보낸 시각·응답 시각 포함)
"""
from __future__ import annotations

import argparse
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from api.features import FEATURES  # noqa: E402
from streamer.send import load_batch  # noqa: E402

KST = timezone(timedelta(hours=9))
STEPS = [  # (단계, 설명, 기대 HTTP, 기대 응답 상태, 기대 DB 기록)
    ("1 정상", "실제 정상 블록 (정답 Success)", 200, "ok", "predictions"),
    ("2 실제 이상", "실제 장애 블록 (정답 Fail)", 200, "ok", "predictions"),
    ("3 미지 템플릿", "정상 블록 + 학습에 없는 E30", 202, "held", "quarantine unknown_template"),
    ("4 깨진 입력", "정상 블록의 E5 = -1", 422, "rejected", "quarantine invalid_input"),
]


def kst(dt: datetime) -> str:
    return dt.astimezone(KST).strftime("%H:%M:%S.%f")[:-3]


def monitor_cycle() -> str:
    """③ 감시 주기 (monitor_dag 과 같은 설정을 읽는다). 못 읽으면 환경 변수로."""
    try:
        sys.path.insert(0, str(ROOT / "dags"))
        from common import settings as cfg
        s = cfg.load()
        mode = "시연" if os.getenv("DEMO_MODE", "").lower() in ("1", "true", "yes") else (
            "24시간" if s.always_on else "평소")
        return f"{int(s.monitor_every.total_seconds())}초 ({mode} 모드, 판정 창 {int(s.alert_window.total_seconds())}초)"
    except Exception as e:  # noqa: BLE001
        return f"확인 불가 ({type(e).__name__})"


def pick_blocks(batch: int, per_step: int, folder: Path | None) -> dict[str, pd.DataFrame]:
    df = load_batch(batch, folder)
    normal = df[df["label"] == 0].head(per_step * 3)   # 정상·미지·깨진 입력은 서로 다른 정상 블록에서
    anomaly = df[df["label"] == 1].head(per_step)
    if len(anomaly) < per_step or len(normal) < per_step * 3:
        raise SystemExit(f"배치 {batch} 에 블록이 모자랍니다")
    return {"1 정상": normal.iloc[:per_step], "2 실제 이상": anomaly,
            "3 미지 템플릿": normal.iloc[per_step:per_step * 2], "4 깨진 입력": normal.iloc[per_step * 2:]}


def payload(step: str, row) -> dict:
    counts = {f: int(getattr(row, f)) for f in FEATURES}
    if step.startswith("3"):
        counts["E30"] = 2
    if step.startswith("4"):
        counts["E5"] = -1
    return {"block_id": f"demo-{row.block_id}", "counts": counts}


def db_record(con: sqlite3.Connection, block_id: str) -> str:
    p = con.execute("SELECT is_anomaly, model_version FROM predictions WHERE block_id=? ORDER BY rowid DESC LIMIT 1",
                    (block_id,)).fetchone()
    q = con.execute("SELECT reason FROM quarantine WHERE block_id=? ORDER BY rowid DESC LIMIT 1", (block_id,)).fetchone()
    parts = []
    if p:
        parts.append(f"predictions (이상={p[0]}, v{p[1]})")
    if q:
        parts.append(f"quarantine {q[0]}")
    return " + ".join(parts) or "기록 없음"


def run(api: str, batch: int, per_step: int, db_path: str, folder: Path | None, pause: float) -> pd.DataFrame:
    api = api.rstrip("/")
    model = requests.get(api + "/model", timeout=5).json()
    cycle = monitor_cycle()
    print(f"모델: {model.get('name', '?')} v{model.get('version')} · 기준값 {model.get('threshold')}"
          f" · 감시 주기 {cycle}")
    blocks = pick_blocks(batch, per_step, folder)
    rows = []
    s = requests.Session()
    for step, what, exp_http, exp_status, exp_db in STEPS:
        print(f"\n[{step}] {what}")
        for r in blocks[step].itertuples(index=False):
            body = payload(step, r)
            sent = datetime.now(timezone.utc)
            resp = s.post(api + "/predict", json=body, timeout=10)
            got = datetime.now(timezone.utc)
            j = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
            status = j.get("status") or ("rejected" if resp.status_code == 422 else "?")
            rows.append({"단계": step, "block_id": body["block_id"], "정답": "Fail" if r.label else "Success",
                         "기대": f"{exp_http} {exp_status} → {exp_db}", "HTTP": resp.status_code, "응답": status,
                         "이상 판정": j.get("is_anomaly"), "확률": j.get("anomaly_prob", j.get("anomaly_prob_known")),
                         "미지 템플릿": ",".join(j.get("unknown_templates", [])),
                         "모델": j.get("model_version", model.get("version")),
                         "보낸 시각(KST)": kst(sent), "응답 시각(KST)": kst(got),
                         "응답 ms": round((got - sent).total_seconds() * 1000, 1),
                         "_exp": (exp_http, exp_status, exp_db)})
            print(f"  {body['block_id'][:34]:<34} → HTTP {resp.status_code} {status}"
                  f" 이상={j.get('is_anomaly')}")
            time.sleep(pause)
    time.sleep(0.5)   # API 가 DB 에 쓰기를 마칠 시간
    with sqlite3.connect(db_path) as con:
        for row in rows:
            row["DB 기록"] = db_record(con, row["block_id"])
            exp_http, exp_status, exp_db = row.pop("_exp")
            row["일치"] = "✅" if (row["HTTP"] == exp_http and row["응답"] == exp_status
                                  and exp_db.split()[0] in row["DB 기록"]
                                  and (len(exp_db.split()) == 1 or exp_db.split()[1] in row["DB 기록"])) else "❌"
    out = pd.DataFrame(rows)
    out.attrs.update(model=model, cycle=cycle)
    return out


def write_report(df: pd.DataFrame, out_dir: Path, batch: int) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    df.to_csv(out_dir / "demo_sequence.csv", index=False, encoding="utf-8-sig")
    m = df.attrs.get("model", {})
    ok = (df["일치"] == "✅").sum()
    lines = [
        "# ② 시연 대조: 정상 → 실제 이상 → 미지 템플릿 → 깨진 입력 (피드백 2)", "",
        f"- 실행: {datetime.now(KST):%Y-%m-%d %H:%M} KST · `python streamer/demo_sequence.py`",
        f"- 최종 모델: {m.get('name', '?')} v{m.get('version')} ({m.get('alias', '')}, {m.get('source', '')}) · 기준값 {m.get('threshold')}",
        f"- 감시 주기 (③ monitor_dag): {df.attrs.get('cycle')}",
        f"- 데이터: 배치 {batch} 의 실제 블록. 미지 템플릿 = 정상 블록 + E30, 깨진 입력 = 정상 블록의 E5 = -1",
        "  (실제 HDFS 데이터에는 E1~E29 밖 템플릿이 없어 만들어 넣음). 시연 블록은 `demo-` id 로 재학습·배치 지표와 분리",
        f"- 결과: {ok}/{len(df)} 건이 기대와 같음", "",
        "| 단계 | 기대 (HTTP · 응답 → DB) | 결과 | 일치 |", "| --- | --- | --- | --- |",
    ]
    for step, g in df.groupby("단계", sort=False):
        res = ", ".join(sorted({f"{h} {s}" for h, s in zip(g["HTTP"], g["응답"])}))
        recs = ", ".join(sorted(set(g["DB 기록"])))
        lines.append(f"| {step} | {g['기대'].iloc[0]} | {res} → {recs} | {''.join(g['일치'])} |")
    lines += ["", "## 블록별", "", "| " + " | ".join(c for c in df.columns if c != "기대") + " |",
              "| " + " | ".join("---" for c in df.columns if c != "기대") + " |"]
    for r in df.drop(columns=["기대"]).itertuples(index=False):
        lines.append("| " + " | ".join("" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v)
                                       for v in r) + " |")
    p = out_dir / "demo_sequence.md"
    p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return p


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--api", default=os.getenv("API_URL", "http://localhost:8000"))
    ap.add_argument("--batch", type=int, default=1)
    ap.add_argument("--per-step", type=int, default=3)
    ap.add_argument("--batches-dir", type=Path, default=None)
    ap.add_argument("--db", default=os.getenv("DB_PATH", str(ROOT / "db" / "ops.db")))
    ap.add_argument("--pause", type=float, default=0.3, help="블록 사이 쉬는 초 (화면에서 보이게)")
    ap.add_argument("--out", type=Path, default=ROOT / "reports" / "part2")
    a = ap.parse_args()
    df = run(a.api, a.batch, a.per_step, a.db, a.batches_dir, a.pause)
    p = write_report(df, a.out, a.batch)
    print(f"\n대조 {(df['일치'] == '✅').sum()}/{len(df)} 일치 → {p}")
    sys.exit(0 if (df["일치"] == "✅").all() else 1)


if __name__ == "__main__":
    main()
