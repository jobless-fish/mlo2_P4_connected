"""시연 화면 서버: 버튼 → 실제 송신·Airflow·재학습·롤백, 상태 → ops.db·Airflow·MLflow·API 를 모아 /state 로 준다.
이 PC 의 시연 폴더에서만 쓴다 (127.0.0.1:8600). 화면에 보이는 값은 모두 실제 기록이고, 없으면 비워 둔다."""
import base64, json, os, shutil, sqlite3, subprocess, sys, threading, time, traceback, urllib.error, urllib.request
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]; HERE = Path(__file__).parent
API, AF, DB = os.environ["API_URL"], os.environ["AIRFLOW_REST"] + "/api/v1", os.environ["OPS_DB"]
AUTH = "Basic " + base64.b64encode(f"{os.environ['AIRFLOW_USER']}:{os.environ['AIRFLOW_PASSWORD']}".encode()).decode()
MODEL = os.getenv("MODEL_NAME", "hdfs-anomaly"); DAGS = ("monitor_dag", "drift_dag", "train_dag")
SIZES = json.loads((ROOT / "data/batches/batches.json").read_text(encoding="utf-8")); RATE = 2000
PACK = json.loads((HERE / "logs.json").read_text(encoding="utf-8")); LOGS, PICK = PACK["logs"], PACK["pick"]
MARK = HERE / "run_state.json"
lock = threading.RLock()


def utc(): return datetime.now(timezone.utc)
def iso(): return utc().isoformat(timespec="seconds")
def ts(text):
    if not text: return 0.0
    d = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp()


def http(url, method="GET", body=None, auth=None, timeout=8):
    req = urllib.request.Request(url, method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json", **({"Authorization": auth} if auth else {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read(); return r.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        try: return e.code, json.loads(raw)
        except ValueError: return e.code, {"detail": raw.decode("utf-8", "replace")[:300]}


class Store:
    """화면 상태. predictions·labels 는 새로 들어온 줄만 이어서 읽는다."""
    def __init__(self):
        saved = json.loads(MARK.read_text()) if MARK.exists() else {}
        self.since = saved.get("since", iso()); self.first = saved.get("first"); self.bad = saved.get("bad"); self.sent = saved.get("sent", {})
        self.clear(); self.busy = None; self.msg = ""; self.err = ""; self.samples = saved.get("samples", []); self.auto = False
        self.version = None; self.af = {}; self.models = []; self.errors = {}
    def clear(self):
        self.p_row = self.l_row = 0; self.pred = {}; self.lab = {}; self.cm = {}; self.bins = {}; self.total = 0
        self.feed = deque(maxlen=60); self.hot = deque(maxlen=12); self.n = 0
    def save(self):
        MARK.write_text(json.dumps({"since": self.since, "first": self.first, "bad": self.bad, "sent": self.sent, "samples": self.samples}))

S = Store()


def db():
    con = sqlite3.connect(DB, timeout=5); con.row_factory = sqlite3.Row; con.execute("PRAGMA busy_timeout=5000"); return con


def rows(con, q, *a):
    try: return [dict(r) for r in con.execute(q, a)]
    except sqlite3.OperationalError as e:
        if "no such table" in str(e): return []
        raise


def count(batch, block):
    p, l = S.pred.get((batch, block)), S.lab.get((batch, block))
    return None if p is None or l is None else ("tp" if l else "fp") if p else ("fn" if l else "tn")


def put(batch, block, table, value):
    c = S.cm.setdefault(batch, {"tp": 0, "fp": 0, "fn": 0, "tn": 0, "judged": 0, "flag": 0})
    old = count(batch, block)
    if old: c[old] -= 1
    if table is S.pred:
        was = table.get((batch, block))
        if was is None: c["judged"] += 1
        c["flag"] += value - (was or 0)
    table[(batch, block)] = value
    new = count(batch, block)
    if new: c[new] += 1


def ingest():
    con = db()
    try:
        with lock:
            while True:
                got = con.execute("SELECT rowid,* FROM predictions WHERE rowid>? ORDER BY rowid LIMIT 20000", (S.p_row,)).fetchall()
                for r in got:
                    S.p_row = r["rowid"]; S.total += 1; d, b, a = r["batch"], r["block_id"], int(r["is_anomaly"])
                    k = int(ts(r["ts"])) // 5 * 5
                    x = S.bins.setdefault(k, {"n": 0, "k": 0, "v": r["model_version"], "d": d}); x["n"] += 1; x["k"] += a; x["v"] = r["model_version"]; x["d"] = d
                    if d is not None: put(d, b, S.pred, a)
                    if b in LOGS and d is not None:
                        S.n += 1
                        item = {"id": S.n, "block": b, "batch": d, "flag": a, "prob": round(r["anomaly_prob"], 3), "v": r["model_version"],
                                "lines": LOGS[b][1], "count": LOGS[b][0], "ts": r["ts"]}
                        S.feed.append(item)
                        if a: S.hot.append(item)
                if len(got) < 20000: break
            while True:
                got = con.execute("SELECT rowid,block_id,batch,label FROM labels WHERE rowid>? ORDER BY rowid LIMIT 20000", (S.l_row,)).fetchall()
                for r in got:
                    S.l_row = r["rowid"]
                    if r["batch"] is not None: put(r["batch"], r["block_id"], S.lab, int(r["label"]))
                if len(got) < 20000: break
    finally: con.close()


def poll_airflow():
    out = {}
    for d in ("drift_dag", "train_dag"):
        code, res = http(f"{AF}/dags/{d}/dagRuns?limit=6&order_by=-start_date", auth=AUTH)
        if code != 200: raise RuntimeError(f"Airflow {code}")
        out[d] = [{"id": r["dag_run_id"], "state": r["state"], "start": r["start_date"], "conf": r.get("conf") or {}}
                  for r in res["dag_runs"] if ts(r["start_date"]) >= ts(S.since)]
        for r in out[d][:3]:
            code, t = http(f"{AF}/dags/{d}/dagRuns/{urllib.request.quote(r['id'], safe='')}/taskInstances", auth=AUTH)
            r["tasks"] = {x["task_id"]: x["state"] for x in t.get("task_instances", [])} if code == 200 else {}
    S.af = out


def client():
    from mlflow import MlflowClient
    return MlflowClient()


def poll_models():
    c = client(); al = c.get_registered_model(MODEL).aliases; out = []
    for v in c.search_model_versions(f"name='{MODEL}'"):
        new = v.creation_timestamp / 1000 >= ts(S.since)
        if str(v.version) != str(S.first) and not new: continue
        t = v.tags; m = c.get_run(v.run_id).data.metrics if v.run_id else {}
        out.append({"v": str(v.version), "type": t.get("model_type"), "status": t.get("status"), "bad": t.get("bad_model") == "true",
                    "f1": m.get("f1"), "reason": t.get("version_reason"), "gate": t.get("gate_reason"), "gate_result": t.get("gate_result"),
                    "alias": [a for a, x in al.items() if str(x) == str(v.version)]})
    S.models = sorted(out, key=lambda x: int(x["v"]))


def poll_api():
    code, m = http(API + "/model", timeout=4)
    S.version = m.get("version") if code == 200 else None


def loop(name, fn, every):
    while True:
        try: fn(); S.errors.pop(name, None)
        except Exception as e: S.errors[name] = f"{type(e).__name__}: {e}"[:200]
        time.sleep(every)


MAP = {"success": "done", "failed": "fail", "upstream_failed": "fail", "running": "run", "queued": "run", "scheduled": "run",
       "up_for_reschedule": "run", "up_for_retry": "run", "deferred": "run", "skipped": "skip"}


def cycle(batch, con):
    """배치 하나의 단계 상태."""
    size = SIZE[batch]; c = S.cm.get(batch, {}); judged = c.get("judged", 0); sending = bool(S.busy and S.busy.get("batch") == batch)
    st = lambda s, t="": {"s": s, "t": t}
    full = judged >= size
    send = st("run" if sending or 0 < judged < size else "done" if full else "todo", f"{judged:,} / {size:,}블록" if judged else "")
    alerts = rows(con, "SELECT ts,message FROM alerts WHERE kind='anomaly' AND ts>=? ORDER BY ts DESC", S.sent.get(str(batch), "9"))
    # 나쁜 모델 실험 중이거나 다음 배치에서 나온 알림은 이 배치의 것으로 세지 않는다
    nxt = min((ts(v) for v in [*S.sent.values(), (S.bad or {}).get("in")] if v and ts(v) > ts(S.sent.get(str(batch)))), default=9e12)
    alerts = [a for a in alerts if ts(a["ts"]) < nxt]
    drow = rows(con, "SELECT * FROM drift WHERE batch=? ORDER BY ts DESC LIMIT 1", str(batch))
    items = rows(con, "SELECT name,ref_value,cur_value,distance,threshold,exceeded FROM drift_items WHERE batch=? AND ts=(SELECT MAX(ts) FROM drift_items WHERE batch=?) AND threshold IS NOT NULL", str(batch), str(batch))
    tr = next((r for r in S.af.get("train_dag", []) if str(r["conf"].get("batch")) == str(batch)), None)
    T = {k: MAP.get(v, "todo") for k, v in (tr or {}).get("tasks", {}).items()}
    rr = rows(con, "SELECT * FROM retrain_runs WHERE batch=? ORDER BY rowid DESC LIMIT 1", batch)
    rr = rr[0] if rr else None
    if drow:
        over = [i["name"] for i in items if i["exceeded"]]; det = drow[0]["detected"]
        drift = st("warn" if det else "done", (f"감지 {len(over)}/{len(items)}: " + ", ".join(over)) if det else f"변화 없음 ({len(over)}/{len(items)})")
    else:
        busy = any(r.get("tasks", {}).get("run_drift") == "running" for r in S.af.get("drift_dag", []))
        drift = st("run" if full and busy else "wait" if full else "todo", "검사 중" if full and busy else "곧 검사" if full else "")
    det = bool(drow and drow[0]["detected"]); none = bool(drow and not det)
    def step(task, texts):
        if none: return st("skip", "필요 없음")
        s = T.get(task, "todo")
        if det and not tr: s = "wait" if task == "wait_review" else "todo"
        return st(s, texts.get(s, ""))
    dec = rr["decision"] if rr else None
    sw = st("skip", "필요 없음") if none else st("todo")
    if T.get("promote") in ("run", "done"): sw = st("done" if T.get("reload_api") == "done" else "run", f"v{rr['candidate']}로 교체" if dec == "promote" else "교체 완료" if T.get("reload_api") == "done" else "교체 중")
    elif T.get("reject") in ("run", "done"): sw = st("warn" if T["reject"] == "done" else "run", "교체 안 함 (새 모델 거부)")
    api = step("check_api", {"run": "확인 중"})
    if rr: api = st("done" if rr["api_ok"] else "fail", f"API v{rr['api_version']} · 기준 모델 v{rr['champion']}")
    ended = none or bool(rr) or bool(tr and tr["state"] == "failed")
    return {"batch": batch, "size": size, "ended": bool(full and not sending and ended), "failed": bool(tr and tr["state"] == "failed"),
            "run_id": tr["id"] if tr else None, "drift_items": items, "retrain": rr, "stages": [
        {"n": "로그 수신", **send}, {"n": "모델 판정", **st(send["s"], f"이상 {c.get('flag', 0):,}건" if judged else "")},
        {"n": "이상 알림", **(st("warn", f"{len(alerts)}건 발송") if alerts else st("done" if full else "todo", "조건 미달" if full else ""))},
        {"n": "드리프트 검사", **drift},
        {"n": "정답 확인", **step("wait_review", {"run": "정답 기다리는 중", "wait": "곧 시작", "done": "정답 도착"})},
        {"n": "재학습·비교", **step("train", {"run": "두 모델 학습 중", "done": "학습 완료"})},
        {"n": "심사", **step("gate", {"run": "기존 모델과 비교", "done": "통과" if dec == "promote" else "탈락" if dec == "reject" else "비교 완료"})},
        {"n": "모델 교체", **sw}, {"n": "API 확인", **api}]}


def idle_reason():
    """지금 새 실행을 시작할 수 없는 이유."""
    if S.busy: return f"{S.busy['name']} 진행 중입니다"
    con = db()
    try:
        for d in S.sent:
            if not cycle(int(d), con)["ended"]: return f"배치 {d}의 드리프트 검사·재학습이 끝나야 합니다"
    finally: con.close()
    return ""


def next_batch(): return next((d for d in SIZE if str(d) not in S.sent), None)


def tool(args, on=None):
    p = subprocess.Popen([sys.executable, *args], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8")
    tail = deque(maxlen=12)
    for line in p.stdout: tail.append(line.rstrip()); print(line.rstrip(), flush=True)
    if p.wait(): raise RuntimeError(f"{args[0]} 실패: " + " / ".join(list(tail)[-3:]))


def do_batch(batch):
    S.sent[str(batch)] = iso(); S.save()
    try: tool(["streamer/send.py", "--batch", str(batch), "--api", API, "--rate", str(RATE), "--chunk", "500", "--timeout", "10"])
    except Exception: S.err = f"배치 {batch} 송신이 끝까지 되지 않았습니다"; raise


def do_samples():
    out = []
    for kind, name in (("normal", "정상 로그"), ("anomaly", "실제 이상 로그"), ("unknown", "처음 보는 로그")):
        p = PICK["normal" if kind == "unknown" else kind]; counts = {f"E{i}": 0 for i in range(1, 30)}
        for e in p["events"]: counts[e] += 1
        block, lines = p["block"], list(LOGS[p["block"]][1])
        if kind == "unknown":
            counts["E30"] = 2; block = "blk_demo_unknown"
            lines = ["(시연용으로 만든 줄) 학습 때 없던 형식의 로그 E30 × 2"] + [x.replace(p["block"], block) for x in lines[:4]]
        code, res = http(API + "/predict", "POST", {"block_id": block, "counts": counts})
        con = db(); q = rows(con, "SELECT ts,reason,detail,model_version FROM quarantine WHERE block_id=? ORDER BY rowid DESC LIMIT 1", block)
        w = rows(con, "SELECT ts,is_anomaly,model_version FROM predictions WHERE block_id=? AND batch IS NULL ORDER BY rowid DESC LIMIT 1", block); con.close()
        out.append({"name": name, "kind": kind, "block": block, "lines": lines[:8], "code": code, "res": res,
                    "quarantine": q[0] if q else None, "saved": w[0] if w else None, "ts": iso()})
        S.samples = list(out); time.sleep(1.5)
    S.save()


def do_bad():
    """나쁜 모델을 넣고, 배치에 없는 학습 구간 블록을 계속 보내 monitor_dag 가 되돌리는 것을 기다린다."""
    import pandas as pd
    good = S.version; S.bad = {"from": good, "start": iso(), "bad": None, "back": None, "end": None}; S.save()
    tool(["dags/common/jobs.py", "bad-model"]); poll_api(); S.bad["bad"] = S.version; S.bad["in"] = iso(); S.save()
    if S.version == good: raise RuntimeError("나쁜 모델로 바뀌지 않았습니다")
    df = pd.read_csv(ROOT / "data/occurrence_split/train.csv", nrows=60000); F = [f"E{i}" for i in range(1, 30)]
    recs = df[["BlockId", *F]].to_dict("records"); end = time.time() + 300
    for i in range(0, len(recs), 100):
        t = time.time(); http(API + "/predict/batch", "POST", {"save": True, "items": [
            {"block_id": r["BlockId"], "batch": None, "counts": {f: int(r[f]) for f in F}} for r in recs[i:i + 100]]}, timeout=20)
        poll_api()
        if S.version != S.bad["bad"]: break
        if t > end: raise RuntimeError("5분 안에 롤백되지 않았습니다")
        time.sleep(max(0, .33 - (time.time() - t)))
    S.bad["back"], S.bad["end"] = S.version, iso(); S.save()


def do_reset():
    for d in DAGS: http(f"{AF}/dags/{d}", "PATCH", {"is_paused": True}, AUTH)
    end = time.time() + 120
    while time.time() < end:
        n = sum(http(f"{AF}/dags/{d}/dagRuns?state=running&limit=1", auth=AUTH)[1].get("total_entries", 0) for d in DAGS)
        if not n: break
        time.sleep(2)
    else: raise RuntimeError("진행 중인 DAG 가 끝나지 않아 초기화하지 않았습니다")
    c = client()
    if S.version != str(S.first):
        for a in ("previous", "challenger"):
            if a in c.get_registered_model(MODEL).aliases: c.delete_registered_model_alias(MODEL, a)
        c.set_registered_model_alias(MODEL, "champion", str(S.first)); http(API + "/reload", "POST", timeout=60); poll_api()
    c.set_model_version_tag(MODEL, str(S.first), "status", "champion")
    with lock:
        con = db()
        with con:
            for t in ("predictions", "labels", "quarantine", "alerts", "alert_timing", "alert_delivery", "retrain_runs", "drift", "drift_items"):
                try: con.execute(f"DELETE FROM {t}")
                except sqlite3.OperationalError: pass
        con.close(); shutil.rmtree(ROOT / "data/retrain", ignore_errors=True)
        S.clear(); S.since = iso(); S.bad = None; S.sent = {}; S.samples = []; S.af = {}; S.save()
    poll_models()
    for d in DAGS: http(f"{AF}/dags/{d}", "PATCH", {"is_paused": False}, AUTH)


def do_auto():
    def wait(batch):
        end = time.time() + 1500
        while time.time() < end:
            con = db(); c = cycle(batch, con); con.close()
            if c["ended"]:
                if c["failed"]: raise RuntimeError(f"배치 {batch} 재학습이 실패했습니다")
                return
            time.sleep(2)
        raise RuntimeError(f"배치 {batch} 단계가 25분 안에 끝나지 않았습니다")
    if not S.samples: S.busy = {"name": "로그 3종 비교"}; do_samples()
    while (d := next_batch()):
        S.busy = {"name": f"배치 {d}", "batch": d}; do_batch(d); S.busy = {"name": f"배치 {d} 드리프트·재학습"}; wait(d)
        if d == 1 and not S.bad: S.busy = {"name": "나쁜 모델·롤백"}; do_bad()


def start(name):
    with lock:
        why = f"{S.busy['name']} 진행 중입니다" if S.busy else ("" if name in ("samples", "reset") else idle_reason())
        if why: return why
        if name == "batch":
            d = next_batch()
            if not d: return "배치 4개를 모두 보냈습니다"
            job, S.busy = (lambda: do_batch(d)), {"name": f"배치 {d} 보내기", "batch": d}
        elif name == "bad":
            if not S.version: return "API 에 모델이 없습니다"
            job, S.busy = do_bad, {"name": "나쁜 모델·롤백"}
        elif name in ("samples", "auto", "reset"):
            job, S.busy = {"samples": do_samples, "auto": do_auto, "reset": do_reset}[name], {"name": {"samples": "로그 3종 비교", "auto": "전체 자동 실행", "reset": "처음으로 되돌리기"}[name]}
        else: return "모르는 실행입니다"
        S.err = ""; S.auto = name == "auto"
    def run():
        try: job()
        except Exception as e: traceback.print_exc(); S.err = f"{S.busy['name'] if S.busy else name}: {e}"[:400]
        finally: S.busy = None; S.auto = False
    threading.Thread(target=run, daemon=True).start(); return ""


def state(after):
    con = db()
    try:
        with lock:
            batches_sent = [int(d) for d in S.sent]; cyc = [cycle(d, con) for d in sorted(batches_sent)]
            al = rows(con, "SELECT rowid,ts,kind,message,sent_to FROM alerts ORDER BY rowid DESC LIMIT 30")
            de = rows(con, "SELECT alert_ts,channel,status,at,elapsed_ms FROM alert_delivery ORDER BY rowid DESC LIMIT 90")
            for a in al: a["delivery"] = [d for d in de if d["alert_ts"] == a["ts"]]
            return {"now": iso(), "version": S.version, "first": S.first, "busy": S.busy and S.busy["name"], "auto": S.auto, "err": S.err, "why": idle_reason(),
                    "next": next_batch(), "sizes": SIZE, "total": S.total, "cycles": cyc, "cm": {str(d): S.cm.get(d) for d in batches_sent}, "bad": S.bad,
                    "bins": [{"t": k, **v} for k, v in sorted(S.bins.items())][-400:], "feed": [f for f in S.feed if f["id"] > after][-40:],
                    "hot": list(S.hot), "samples": S.samples, "alerts": al, "models": S.models, "errors": S.errors}
    finally: con.close()


class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def out(self, code, body, kind="application/json; charset=utf-8"):
        b = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode()
        self.send_response(code); self.send_header("Content-Type", kind); self.send_header("Cache-Control", "no-store"); self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        try:
            if self.path == "/": self.out(200, (HERE / "index.html").read_bytes(), "text/html; charset=utf-8")
            elif self.path.startswith("/state"): self.out(200, state(int(self.path.partition("after=")[2] or 0)))
            else: self.out(404, {})
        except (BrokenPipeError, ConnectionResetError): pass
        except Exception as e: traceback.print_exc(); self.out(500, {"error": str(e)})
    def do_POST(self):
        if self.headers.get("X-Demo") != "1": return self.out(403, {})
        why = start(self.path.strip("/").removeprefix("run/")); self.out(409 if why else 200, {"why": why})


def sizes(j):
    b = j["batches"] if isinstance(j, dict) else j
    if isinstance(b, dict): return {int(k): int(v.get("blocks", v.get("rows")) if isinstance(v, dict) else v) for k, v in b.items()}
    return {int(x["batch"]): int(x.get("blocks", x.get("rows"))) for x in b}

SIZE = sizes(SIZES)
if __name__ == "__main__":
    if not S.first:
        S.first = str(client().get_model_version_by_alias(MODEL, "champion").version); S.save()
    for d in DAGS: print(d, http(f"{AF}/dags/{d}", "PATCH", {"is_paused": False}, AUTH)[0], flush=True)
    for a in (("기록", ingest, .7), ("API", poll_api, 1), ("Airflow", poll_airflow, 2), ("MLflow", poll_models, 5)): threading.Thread(target=loop, args=a, daemon=True).start()
    print("시연 화면 http://localhost:8600", flush=True); ThreadingHTTPServer(("0.0.0.0", 8600), H).serve_forever()
