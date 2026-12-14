"""서비스 상태 화면 (② 작성, ⑤ 대시보드에 탭으로 연결) — Kubernetes 필수 · 평가 3-3 · 3-5.

운영 서비스(api · mlflow · dashboard)가 쿠버네티스 위에서 어떻게 돌고 있는지 읽기 전용으로 보여 준다.

- API 가용성 · 응답 시간: 대시보드 프로세스가 뒤에서 SERVICE_PROBE_SEC(기본 5초)마다 API /health 를
  새 연결로 부르고 최근 1시간을 기억한다 (대시보드가 다시 시작되면 0부터)
- 파드 · 서비스 · 이벤트: 쿠버네티스 API (파드 안에서는 서비스 계정 토큰, 읽기 전용 Role 필요 — k8s/dashboard-rbac.yaml)
- 파드별 모델 버전: 파드 IP 로 /model 을 직접 불러 파드마다 같은 모델인지 확인 (/reload 가 파드 하나만 바꾸는 문제 감시)
- 사건 타임라인: 쿠버네티스 이벤트 + API 응답 끊김·복구(가용성 기록) + ③ alerts(pipeline · rollback)
  → "API 중단 → 실패 통보 → 재생성 → 정상 재개"를 한 줄로 (평가 3-3)
- 쿠버네티스 밖(compose)에서는 쿠버네티스 칸만 "미사용"으로 두고 나머지는 그대로 보여 준다
- 장애 주입 훈련(파드 삭제 · 롤아웃 재시작)은 SERVICE_ADMIN=1 이고 쓰기 권한이 있을 때만 보인다

외부 패키지를 더 쓰지 않는다 (urllib 만). ⑤ 연결 방법:
    from dashboard.service_status import render_service_status
    render_service_status()

환경 변수
  API_URL               기본 http://api:8000 (compose·k3s 서비스 이름)
  OPS_DB / DB_PATH      ③ alerts 를 읽을 운영 DB
  K8S_NAMESPACE         기본: 파드 안이면 자기 네임스페이스, 아니면 hdfs
  K8S_API_URL           파드 밖에서 확인할 때 쿠버네티스 API 주소 (예: kubectl proxy --port 8011 → http://127.0.0.1:8011)
  SERVICE_APPS          기본 api,mlflow,dashboard (Deployment 이름 = app 라벨)
  SERVICE_PROBE_SEC     기본 5
  SERVICE_ADMIN         1 이면 장애 주입 훈련 메뉴를 보인다 (쓰기 권한 별도 필요)
"""

from __future__ import annotations

import json
import os
import sqlite3
import ssl
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9), name='KST')
SA_DIR = Path('/var/run/secrets/kubernetes.io/serviceaccount')
HISTORY_SEC = 3600
WATCH_REASONS = {'Killing', 'Started', 'Created', 'Scheduled', 'Unhealthy', 'BackOff', 'Failed',
                 'ScalingReplicaSet', 'SuccessfulCreate', 'SuccessfulDelete', 'Evicted', 'OOMKilling'}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def kst(stamp: datetime | None) -> str:
    return stamp.astimezone(KST).strftime('%m-%d %H:%M:%S') if stamp else '-'


def parse_time(value) -> datetime | None:
    if not value:
        return None
    try:
        stamp = datetime.fromisoformat(str(value).strip().replace('Z', '+00:00'))
    except ValueError:
        return None
    return stamp if stamp.tzinfo else stamp.replace(tzinfo=timezone.utc)


# ---------------------------------------------------------------- API 가용성 (뒤에서 계속 확인)
class ApiProbe:
    """API /health 를 주기적으로 새 연결로 부른다. 최근 1시간 (시각, 성공, ms, 응답한 서버) 를 기억한다."""

    def __init__(self, url: str, interval: float, start: bool = True):
        self.url, self.interval = url.rstrip('/'), interval
        self.records: deque[tuple[datetime, bool, float | None, str]] = deque()
        self.lock = threading.Lock()
        if start:
            threading.Thread(target=self._run, daemon=True).start()

    def probe_once(self) -> tuple[datetime, bool, float | None, str]:
        stamp, began = utc_now(), time.perf_counter()
        try:
            req = urllib.request.Request(self.url + '/health', headers={'Connection': 'close'})
            with urllib.request.urlopen(req, timeout=3) as res:
                ok, server = res.status == 200, res.headers.get('X-Served-By', '')
        except (urllib.error.URLError, OSError, ValueError):
            ok, server = False, ''
        ms = (time.perf_counter() - began) * 1000 if ok else None
        self.add((stamp, ok, ms, server))
        return stamp, ok, ms, server

    def add(self, record) -> None:
        with self.lock:
            self.records.append(record)
            cutoff = record[0] - timedelta(seconds=HISTORY_SEC)
            while self.records and self.records[0][0] < cutoff:
                self.records.popleft()

    def _run(self) -> None:
        while True:
            self.probe_once()
            time.sleep(self.interval)

    def snapshot(self) -> list[tuple[datetime, bool, float | None, str]]:
        with self.lock:
            return list(self.records)


def availability(records) -> dict:
    """가용성 · p95 · 끊김 구간. 끊김은 연속 실패를 한 구간으로 묶는다."""
    if not records:
        return {'checks': 0, 'availability': None, 'p95_ms': None, 'outages': []}
    oks = [r for r in records if r[1]]
    times = sorted(r[2] for r in oks if r[2] is not None)
    p95 = times[min(len(times) - 1, int(round(0.95 * (len(times) - 1))))] if times else None
    outages, start = [], None
    for stamp, ok, *_ in records:
        if not ok and start is None:
            start = stamp
        elif ok and start is not None:
            outages.append((start, stamp))
            start = None
    if start is not None:
        outages.append((start, None))  # 아직 끊긴 상태
    return {'checks': len(records), 'availability': len(oks) / len(records), 'p95_ms': p95, 'outages': outages}


# ---------------------------------------------------------------- 쿠버네티스 (읽기 전용 REST)
class Kube:
    """파드 안이면 서비스 계정으로 쿠버네티스 API 를 부른다. 밖이면 enabled=False."""

    def __init__(self, base: str | None = None, token: str | None = None, namespace: str | None = None,
                 context: ssl.SSLContext | None = None):
        self.error = None
        if base is None and os.getenv('K8S_API_URL'):  # 파드 밖에서 확인할 때: kubectl proxy 주소
            base = os.getenv('K8S_API_URL').rstrip('/')
        if base is None and (SA_DIR / 'token').exists():
            host, port = os.getenv('KUBERNETES_SERVICE_HOST'), os.getenv('KUBERNETES_SERVICE_PORT', '443')
            base = f'https://{host}:{port}' if host else None
            token = (SA_DIR / 'token').read_text(encoding='utf-8').strip()
            namespace = namespace or (SA_DIR / 'namespace').read_text(encoding='utf-8').strip()
            context = ssl.create_default_context(cafile=str(SA_DIR / 'ca.crt'))
        self.base, self.token, self.context = base, token, context
        self.ns = namespace or os.getenv('K8S_NAMESPACE', 'hdfs')
        self.enabled = bool(self.base)

    def _call(self, method: str, path: str, body: dict | None = None, content_type: str = 'application/json'):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method)
        if self.token:
            req.add_header('Authorization', f'Bearer {self.token}')
        if data is not None:
            req.add_header('Content-Type', content_type)
        with urllib.request.urlopen(req, timeout=5, context=self.context) as res:
            return json.loads(res.read() or b'{}')

    def get(self, path: str):
        return self._call('GET', path)

    def deployments(self) -> list[dict]:
        return self.get(f'/apis/apps/v1/namespaces/{self.ns}/deployments').get('items', [])

    def pods(self) -> list[dict]:
        return self.get(f'/api/v1/namespaces/{self.ns}/pods').get('items', [])

    def events(self) -> list[dict]:
        return self.get(f'/api/v1/namespaces/{self.ns}/events').get('items', [])

    def delete_pod(self, name: str) -> None:
        self._call('DELETE', f'/api/v1/namespaces/{self.ns}/pods/{name}')

    def rollout_restart(self, deployment: str) -> None:
        body = {'spec': {'template': {'metadata': {'annotations': {
            'kubectl.kubernetes.io/restartedAt': utc_now().isoformat()}}}}}
        self._call('PATCH', f'/apis/apps/v1/namespaces/{self.ns}/deployments/{deployment}', body,
                   'application/strategic-merge-patch+json')


def summarize_deployments(items: list[dict], apps: list[str]) -> list[dict]:
    by_name = {d['metadata']['name']: d for d in items}
    out = []
    for app in apps:
        d = by_name.get(app)
        if d is None:
            out.append({'서비스': app, '상태': '없음', '준비': '-', '전략': '-'})
            continue
        want = d.get('spec', {}).get('replicas', 0) or 0
        ready = d.get('status', {}).get('readyReplicas', 0) or 0
        state = '정상' if want and ready >= want else ('중지' if want == 0 else '복구 중')
        out.append({'서비스': app, '상태': state, '준비': f'{ready}/{want}',
                    '전략': d.get('spec', {}).get('strategy', {}).get('type', '-')})
    return out


def summarize_pods(items: list[dict], apps: list[str]) -> list[dict]:
    out = []
    for p in items:
        app = (p.get('metadata', {}).get('labels') or {}).get('app')
        if app not in apps:
            continue
        status = p.get('status', {})
        conds = {c.get('type'): c.get('status') for c in status.get('conditions') or []}
        cs = (status.get('containerStatuses') or [{}])[0]
        deleting = p['metadata'].get('deletionTimestamp') is not None
        out.append({
            '서비스': app,
            '파드': p['metadata']['name'],
            '상태': '종료 중' if deleting else ('준비됨' if conds.get('Ready') == 'True' else status.get('phase', '?')),
            '재시작': cs.get('restartCount', 0),
            '생성(KST)': kst(parse_time(p['metadata'].get('creationTimestamp'))),
            '이미지': cs.get('image') or (p.get('spec', {}).get('containers') or [{}])[0].get('image', ''),
            '_ip': status.get('podIP'),
            '_ready': conds.get('Ready') == 'True' and not deleting,
        })
    return sorted(out, key=lambda r: (r['서비스'], r['생성(KST)']))


def pod_model_versions(pods: list[dict], port: int = 8000, opener=urllib.request.urlopen) -> dict[str, str]:
    """api 파드마다 /model 을 직접 불러 버전을 얻는다. 실패하면 '조회 실패'."""
    out = {}
    for p in pods:
        if p['서비스'] != 'api' or not p.get('_ip') or not p.get('_ready'):
            continue
        try:
            with opener(f"http://{p['_ip']}:{port}/model", timeout=3) as res:
                out[p['파드']] = str(json.loads(res.read()).get('version', '?'))
        except (urllib.error.URLError, OSError, ValueError):
            out[p['파드']] = '조회 실패'
    return out


def k8s_events(items: list[dict], apps: list[str], since: datetime) -> list[dict]:
    out = []
    for e in items:
        name = e.get('involvedObject', {}).get('name', '')
        if e.get('reason') not in WATCH_REASONS or not any(name == a or name.startswith(a + '-') for a in apps):
            continue
        stamp = parse_time(e.get('lastTimestamp') or e.get('eventTime') or e.get('firstTimestamp'))
        if stamp and stamp >= since:
            icon = '🔴' if e.get('type') == 'Warning' or e.get('reason') in ('Killing', 'BackOff', 'Failed') else '🟢'
            out.append({'ts': stamp, '출처': '쿠버네티스', '내용': f"{icon} {name} · {e.get('reason')} · {e.get('message', '')[:90]}"})
    return out


def probe_events(outages: list[tuple]) -> list[dict]:
    out = []
    for start, end in outages:
        out.append({'ts': start, '출처': 'API 가용성', '내용': '🔴 API 응답 끊김'})
        if end:
            secs = (end - start).total_seconds()
            out.append({'ts': end, '출처': 'API 가용성', '내용': f'✅ API 응답 재개 (끊김 약 {secs:.0f}초)'})
    return out


def alert_events(db_path: str, since: datetime) -> list[dict]:
    """③ alerts 의 pipeline · rollback 알림. 표가 없으면 빈 목록."""
    path = Path(db_path)
    if not path.exists():
        return []
    con = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=5)
    try:
        rows = con.execute("SELECT ts, kind, message, sent_to FROM alerts WHERE kind IN ('pipeline', 'rollback') "
                           "ORDER BY rowid DESC LIMIT 200").fetchall()
    except sqlite3.Error:
        return []
    finally:
        con.close()
    out = []
    for ts, kind, message, sent_to in rows:
        stamp = parse_time(ts)
        if stamp and stamp >= since:
            out.append({'ts': stamp, '출처': f'③ 알림 ({sent_to or "기록만"})', '내용': f'📣 [{kind}] {message[:90]}'})
    return out


def timeline(*groups: list[dict]) -> list[dict]:
    rows = sorted((r for g in groups for r in g), key=lambda r: r['ts'], reverse=True)
    return [{'시각(KST)': kst(r['ts']), '출처': r['출처'], '내용': r['내용']} for r in rows]


# ---------------------------------------------------------------- 화면
@dataclass
class Settings:
    api_url: str = os.getenv('API_URL', 'http://api:8000')
    db_path: str = os.getenv('OPS_DB') or os.getenv('DB_PATH') or 'db/ops.db'
    apps: tuple = tuple(a.strip() for a in os.getenv('SERVICE_APPS', 'api,mlflow,dashboard').split(',') if a.strip())
    probe_sec: float = float(os.getenv('SERVICE_PROBE_SEC', '5'))
    admin: bool = os.getenv('SERVICE_ADMIN') == '1'


def render_service_status(settings: Settings | None = None) -> None:
    import pandas as pd
    import streamlit as st

    s = settings or Settings()

    @st.cache_resource
    def _probe(url: str, interval: float) -> ApiProbe:
        return ApiProbe(url, interval)

    @st.cache_resource
    def _kube() -> Kube:
        return Kube()

    probe, kube = _probe(s.api_url, s.probe_sec), _kube()
    st.caption(f'API {s.api_url} 를 {s.probe_sec:g}초마다 확인 · 쿠버네티스 읽기 전용 조회 · 시각은 KST · 최근 1시간')

    @st.fragment(run_every=5)
    def live():
        since = utc_now() - timedelta(seconds=HISTORY_SEC)
        stats = availability(probe.snapshot())
        deps = pods = events = []
        versions: dict[str, str] = {}
        k8s_failed = False
        if kube.enabled:
            try:
                deps = summarize_deployments(kube.deployments(), list(s.apps))
                pods = summarize_pods(kube.pods(), list(s.apps))
                versions = pod_model_versions(pods)
                events = k8s_events(kube.events(), list(s.apps), since)
            except Exception as error:  # 권한·연결 문제를 정상(0개)으로 바꾸지 않는다
                k8s_failed = True
                st.error(f'쿠버네티스 조회 실패 ({type(error).__name__}). 대시보드 서비스 계정 권한(k8s/dashboard-rbac.yaml)을 확인해 주세요.')

        api_pods = [p for p in pods if p['서비스'] == 'api']
        distinct = {v for v in versions.values() if v != '조회 실패'}
        c = st.columns(5)
        c[0].metric('API 가용성 (1시간)', f"{stats['availability']:.1%}" if stats['availability'] is not None else '측정 중')
        c[1].metric('응답시간 p95', f"{stats['p95_ms']:.0f} ms" if stats['p95_ms'] is not None else '-')
        if not kube.enabled:
            ready_text, restart_text = '쿠버네티스 미사용', '-'
        elif k8s_failed:
            ready_text, restart_text = '확인 불가', '확인 불가'
        else:
            ready_text = f"{sum(p['_ready'] for p in api_pods)}/{len(api_pods)}"
            restart_text = f"{sum(p['재시작'] for p in pods)}회"
        c[2].metric('API 파드 준비', ready_text)
        c[3].metric('재시작 (현재 파드 합)', restart_text)
        c[4].metric('파드별 모델 버전', ('일치 · v' + next(iter(distinct))) if len(distinct) == 1
                    else ('불일치 ' + ', '.join(sorted(distinct)) if distinct else '-'))
        if len(distinct) > 1:
            st.warning('API 파드끼리 모델 버전이 다릅니다. /reload 는 파드 하나만 바꾸므로 rollout restart 로 맞춰 주세요.')

        left, right = st.columns([2, 3])
        with left:
            st.subheader('서비스별 상태')
            if kube.enabled and deps:
                st.dataframe(pd.DataFrame(deps), hide_index=True, width='stretch')
            elif not kube.enabled:
                st.info('쿠버네티스 미사용 (compose 실행) · API 가용성과 알림만 표시합니다.')
            st.subheader('파드')
            if pods:
                table = pd.DataFrame([{**{k: v for k, v in p.items() if not k.startswith('_')},
                                       '모델 버전': versions.get(p['파드'], '-')} for p in pods])
                st.dataframe(table, hide_index=True, width='stretch')
        with right:
            st.subheader('사건 타임라인')
            rows = timeline(events, probe_events(stats['outages']), alert_events(s.db_path, since))
            if rows:
                st.dataframe(pd.DataFrame(rows[:50]), hide_index=True, width='stretch', height=360)
            else:
                st.caption('최근 1시간 동안 사건이 없습니다.')

    live()

    if s.admin and kube.enabled:
        with st.expander('관리자 · 장애 주입 훈련 (복원력 확인용)'):
            st.caption('운영 중에는 쓰지 않습니다. 쓰기 권한(pods delete, deployments patch)이 있어야 동작합니다.')
            a, b = st.columns(2)
            if a.button('API 파드 하나 종료'):
                ready = [p for p in summarize_pods(kube.pods(), ['api']) if p['_ready']]
                if ready:
                    kube.delete_pod(ready[0]['파드'])
                    st.toast(f"{ready[0]['파드']} 종료 요청")
            if b.button('API 롤아웃 재시작 (새 모델 반영)'):
                kube.rollout_restart('api')
                st.toast('롤아웃 재시작 요청')
