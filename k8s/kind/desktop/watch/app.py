"""② 쿠버네티스 시연 화면 (Streamlit).

PowerShell 없이 브라우저 하나로 '분산 · 자가 치유 · 무중단 교체'를 보여 준다.
쿠버네티스 안에 파드로 떠서(k8s/kind/desktop/watch.yaml) 같은 클러스터의 hdfs-api-demo 를 본다.

- 뒤에서 0.5초마다 API /health 를 새 연결로 부르고, 응답한 파드(X-Served-By)와 성공·실패를 쌓는다.
- 쿠버네티스 API 로 파드 목록을 읽고, 버튼으로 파드 하나 지우기 · 새 버전으로 교체(rollout restart)를 한다.
  권한은 watch.yaml 의 Role 이 이 두 가지(파드 조회·삭제, Deployment 조회·수정)만 준다.

환경 변수
  API_URL       기본 http://hdfs-api-demo:8000
  APP_LABEL     기본 app=hdfs-api-demo
  DEPLOYMENT    기본 hdfs-api-demo
  PROBE_SEC     기본 0.5
"""

from __future__ import annotations

import os
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone

import altair as alt
import pandas as pd
import requests
import streamlit as st

API_URL = os.getenv("API_URL", "http://hdfs-api-demo:8000").rstrip("/")
APP_LABEL = os.getenv("APP_LABEL", "app=hdfs-api-demo")
DEPLOYMENT = os.getenv("DEPLOYMENT", "hdfs-api-demo")
PROBE_SEC = float(os.getenv("PROBE_SEC", "0.5"))
WINDOW_SEC = 60
KST = timezone(timedelta(hours=9))


def now() -> datetime:
    return datetime.now(KST)


# ---------------------------------------------------------------- 요청 보내기 (뒤에서 계속)
class Prober:
    """0.5초마다 /health 를 새 연결로 불러 결과를 쌓는다. 페이지를 새로 그려도 계속 돈다."""

    def __init__(self, url: str, interval: float):
        self.url, self.interval = url, interval
        self.records: deque[dict] = deque(maxlen=2000)
        self.total = self.ok = 0
        self.lock = threading.Lock()
        threading.Thread(target=self._run, daemon=True).start()

    def probe_once(self) -> dict:
        ts = now()
        try:
            # 새 연결: Connection: close + 세션 없이 호출해야 쿠버네티스가 파드를 번갈아 고른다
            r = requests.get(self.url + "/health", timeout=2, headers={"Connection": "close"})
            rec = {"ts": ts, "ok": r.status_code == 200, "code": r.status_code,
                   "pod": r.headers.get("X-Served-By", "?")}
        except requests.RequestException:
            rec = {"ts": ts, "ok": False, "code": 0, "pod": "실패"}
        with self.lock:
            self.records.append(rec)
            self.total += 1
            self.ok += rec["ok"]
        return rec

    def _run(self) -> None:
        while True:
            self.probe_once()
            time.sleep(self.interval)

    def reset(self) -> None:
        with self.lock:
            self.records.clear()
            self.total = self.ok = 0

    def frame(self) -> pd.DataFrame:
        with self.lock:
            return pd.DataFrame(list(self.records), columns=["ts", "ok", "code", "pod"])


# ---------------------------------------------------------------- 쿠버네티스
class Kube:
    """파드 목록 · 파드 삭제 · rollout restart. 클러스터 밖이면 kubeconfig, 둘 다 없으면 꺼짐."""

    def __init__(self):
        self.error = None
        try:
            from kubernetes import client, config
            try:
                config.load_incluster_config()
                ns_file = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
                self.ns = open(ns_file, encoding="utf-8").read().strip()
            except Exception:
                config.load_kube_config()
                self.ns = os.getenv("NAMESPACE", "default")
            self.core, self.apps = client.CoreV1Api(), client.AppsV1Api()
        except Exception as e:  # 쿠버네티스에 못 붙어도 요청 그래프는 보여 준다
            self.core = self.apps = None
            self.error = f"쿠버네티스에 연결하지 못했습니다: {e}"

    def pods(self) -> list[dict]:
        if not self.core:
            return []
        out = []
        for p in self.core.list_namespaced_pod(self.ns, label_selector=APP_LABEL).items:
            ready = any(c.type == "Ready" and c.status == "True" for c in (p.status.conditions or []))
            deleting = p.metadata.deletion_timestamp is not None
            out.append({
                "pod": p.metadata.name,
                "버전": (p.metadata.labels or {}).get("pod-template-hash", "?"),
                "상태": "종료 중" if deleting else ("준비됨" if ready else
                       ("준비 중" if p.status.phase in ("Pending", "Running") else (p.status.phase or "?"))),
                "생성": p.metadata.creation_timestamp.astimezone(KST).strftime("%H:%M:%S"),
                "_ready": ready and not deleting,
                "_created": p.metadata.creation_timestamp,
            })
        return sorted(out, key=lambda r: r["_created"])

    def delete_pod(self, name: str) -> None:
        self.core.delete_namespaced_pod(name, self.ns)

    def rollout_restart(self) -> None:
        stamp = datetime.now(timezone.utc).isoformat()
        body = {"spec": {"template": {"metadata": {"annotations": {"kubectl.kubernetes.io/restartedAt": stamp}}}}}
        self.apps.patch_namespaced_deployment(DEPLOYMENT, self.ns, body)

    def desired(self) -> int | None:
        if not self.apps:
            return None
        return self.apps.read_namespaced_deployment(DEPLOYMENT, self.ns).spec.replicas


@st.cache_resource
def get_prober() -> Prober:
    return Prober(API_URL, PROBE_SEC)


@st.cache_resource
def get_kube() -> Kube:
    return Kube()


@st.cache_resource
def get_events() -> dict:
    return {"log": deque(maxlen=30), "seen": None, "colors": {}, "last_pods": [], "last_ok": None}


# 파드마다 처음 본 순서대로 색을 고정한다 (빨강은 실패 전용이라 뺐다)
PALETTE = ["#1f77b4", "#2ca02c", "#ff7f0e", "#9467bd", "#17becf", "#8c564b", "#e377c2", "#bcbd22", "#7f7f7f"]
FAIL_COLOR = "#d62728"


def color_of(events: dict, pod: str) -> str:
    if pod == "실패":
        return FAIL_COLOR
    colors = events["colors"]
    if pod not in colors:
        colors[pod] = PALETTE[len(colors) % len(PALETTE)]
    return colors[pod]


def short(name: str) -> str:
    return name.rsplit("-", 1)[-1] if name not in ("?", "실패") else name


def track_events(events: dict, pods: list[dict]) -> None:
    """파드가 새로 생기거나 사라지면 기록한다 (발표에서 '무슨 일이 있었나' 설명용)."""
    current = {p["pod"] for p in pods}
    if events["seen"] is None:
        events["seen"] = current
        return
    t = now().strftime("%H:%M:%S")
    for name in sorted(current - events["seen"]):
        events["log"].appendleft(f"{t}  🟢 새 파드 합류: {short(name)}")
    for name in sorted(events["seen"] - current):
        events["log"].appendleft(f"{t}  🔴 파드 사라짐: {short(name)}")
    events["seen"] = current


# ---------------------------------------------------------------- 화면
st.set_page_config(page_title="② API 쿠버네티스 시연", page_icon="☸️", layout="wide")
st.title("☸️ ② API 쿠버네티스 시연")
st.caption(f"0.5초마다 {API_URL}/health 를 부르고 어느 파드가 답했는지 기록합니다 · 시각은 한국 시간")

prober, kube, events = get_prober(), get_kube(), get_events()
if kube.error:
    st.warning(kube.error + " — 요청 그래프만 표시합니다.")

ctl = st.columns([1, 1, 1, 3])
if ctl[0].button("🗑️ 파드 하나 지우기", width="stretch", disabled=kube.core is None):
    ready = [p for p in kube.pods() if p["_ready"]]
    if ready:
        target = ready[0]["pod"]  # 가장 오래된 파드
        kube.delete_pod(target)
        events["log"].appendleft(f"{now():%H:%M:%S}  ✋ 지우기 요청: {short(target)}")
    else:
        st.toast("지울 수 있는 준비된 파드가 없습니다")
if ctl[1].button("🔄 새 버전으로 교체", width="stretch", disabled=kube.apps is None):
    kube.rollout_restart()
    events["log"].appendleft(f"{now():%H:%M:%S}  ✋ 롤링 업데이트 시작")
if ctl[2].button("↺ 기록 초기화", width="stretch"):
    prober.reset()
    events["log"].clear()


@st.fragment(run_every=1)
def live() -> None:
    pods_ok = kube.core is not None
    try:
        pods = kube.pods()
        desired = kube.desired()
    except Exception as e:  # 조회 실패를 '파드가 다 사라짐'으로 바꾸지 않는다 (PR #23 리뷰 P2)
        pods_ok, pods, desired = False, None, None
        st.error(f"파드 목록을 읽지 못했습니다 ({type(e).__name__}). 마지막으로 읽은 목록을 보여 주며, 사건 기록은 멈춥니다.")
    if pods is not None and pods_ok:
        track_events(events, pods)  # 성공한 조회로만 사라짐·합류를 판단
        events["last_pods"], events["last_ok"] = pods, now()
    shown = pods if pods is not None else events["last_pods"]

    df = prober.frame()
    recent = df[df["ts"] >= now() - timedelta(seconds=WINDOW_SEC)] if len(df) else df
    fails_total = prober.total - prober.ok
    ready_n = sum(p["_ready"] for p in pods) if pods is not None else None

    m = st.columns(4)
    if ready_n is None:
        m[0].metric("준비된 파드", "확인 불가")
    else:
        m[0].metric("준비된 파드", f"{ready_n} / {desired}" if desired is not None else f"{ready_n}")
    m[1].metric("최근 1분 성공률", f"{recent['ok'].mean():.1%}" if len(recent) else "–")
    m[2].metric("실패 (누적)", f"{fails_total}건", delta=None)
    m[3].metric("보낸 요청 (누적)", f"{prober.total:,}건")

    left, right = st.columns([3, 2])
    with left:
        st.subheader("어느 파드가 답했나 (최근 1분)")
        if len(recent):
            chart_df = recent.assign(파드=recent["pod"].map(short), 시각=recent["ts"].dt.tz_localize(None))
            # 줄 순서: 처음 나타난 순서, 실패는 맨 아래. 색: 파드마다 고정, 실패는 빨강
            order = [p for p in dict.fromkeys(chart_df["파드"]) if p != "실패"]
            if (chart_df["파드"] == "실패").any():
                order.append("실패")
            full = {short(k): k for k in recent["pod"].unique()}
            colors = [color_of(events, full.get(p, p)) for p in order]
            chart = (
                alt.Chart(chart_df)
                .mark_circle(size=90, opacity=0.9)
                .encode(
                    x=alt.X("시각:T", axis=alt.Axis(format="%H:%M:%S", title=None)),
                    y=alt.Y("파드:N", title=None, sort=order),
                    color=alt.Color("파드:N", legend=None, scale=alt.Scale(domain=order, range=colors)),
                    tooltip=["시각:T", "파드:N", "code:Q"],
                )
                .properties(height=230)
            )
            st.altair_chart(chart, width="stretch")
        else:
            st.info("요청 기록을 모으는 중입니다…")
    with right:
        st.subheader("파드 목록")
        if pods is None and events["last_ok"]:
            st.caption(f"조회 실패 · {events['last_ok']:%H:%M:%S} 에 마지막으로 읽은 목록")
        if shown:
            table = pd.DataFrame(shown)[["pod", "버전", "상태", "생성"]]
            table["pod"] = table["pod"].map(short)
            st.dataframe(table, hide_index=True, width="stretch")
        else:
            st.caption("파드 정보 없음")
        st.subheader("사건 기록")
        st.text("\n".join(events["log"]) or "아직 없음 — 버튼을 눌러 보세요")


live()
