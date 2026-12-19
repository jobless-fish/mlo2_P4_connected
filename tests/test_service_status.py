"""② 서비스 상태 화면(dashboard/service_status.py) 시험. 쿠버네티스 없이 가짜 응답으로 돌린다.

    python -m pytest tests/test_service_status.py -q
"""

import io
import json
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from dashboard import service_status as ss

T0 = datetime(2026, 12, 14, 5, 0, tzinfo=timezone.utc)


def at(sec):
    return T0 + timedelta(seconds=sec)


def test_availability_and_outages():
    recs = [(at(0), True, 10.0, 'a'), (at(5), False, None, ''), (at(10), False, None, ''),
            (at(15), True, 30.0, 'a'), (at(20), True, 20.0, 'b')]
    s = ss.availability(recs)
    assert s['checks'] == 5 and s['availability'] == pytest.approx(0.6)
    assert s['outages'] == [(at(5), at(15))] and s['p95_ms'] == 30.0
    ev = ss.probe_events(s['outages'])
    assert '끊김' in ev[0]['내용'] and '약 10초' in ev[1]['내용']
    still = ss.availability(recs[:3])
    assert still['outages'] == [(at(5), None)]  # 아직 끊긴 상태
    assert ss.availability([])['availability'] is None


def test_probe_keeps_one_hour():
    p = ss.ApiProbe('http://x', 5, start=False)
    p.add((at(0), True, 1.0, ''))
    p.add((at(4000), True, 1.0, ''))
    assert len(p.snapshot()) == 1


def _deploy(name, want, ready, strategy='Recreate'):
    return {'metadata': {'name': name}, 'spec': {'replicas': want, 'strategy': {'type': strategy}},
            'status': {'readyReplicas': ready}}


def _pod(name, app, ready=True, ip='10.0.0.1', restarts=0, deleting=False):
    meta = {'name': name, 'labels': {'app': app}, 'creationTimestamp': '2026-12-14T05:00:00Z'}
    if deleting:
        meta['deletionTimestamp'] = '2026-12-14T05:01:00Z'
    return {'metadata': meta, 'spec': {'containers': [{'image': 'hdfs-api:team'}]},
            'status': {'phase': 'Running', 'podIP': ip,
                       'conditions': [{'type': 'Ready', 'status': 'True' if ready else 'False'}],
                       'containerStatuses': [{'restartCount': restarts, 'image': 'hdfs-api:team'}]}}


def test_summaries():
    deps = ss.summarize_deployments([_deploy('api', 1, 1), _deploy('mlflow', 1, 0)], ['api', 'mlflow', 'dashboard'])
    assert [d['상태'] for d in deps] == ['정상', '복구 중', '없음']
    pods = ss.summarize_pods([_pod('api-1', 'api', restarts=2), _pod('api-2', 'api', ready=False),
                              _pod('mlflow-1', 'mlflow', deleting=True), _pod('other', 'replay')], ['api', 'mlflow'])
    assert [(p['파드'], p['상태'], p['재시작']) for p in pods] == [
        ('api-1', '준비됨', 2), ('api-2', 'Running', 0), ('mlflow-1', '종료 중', 0)]


def test_pod_model_versions():
    pods = ss.summarize_pods([_pod('api-1', 'api', ip='1.1.1.1'), _pod('api-2', 'api', ip='2.2.2.2'),
                              _pod('api-3', 'api', ready=False)], ['api'])

    def opener(url, timeout):
        if '2.2.2.2' in url:
            raise OSError('down')
        return io.BytesIO(json.dumps({'version': '7'}).encode())

    assert ss.pod_model_versions(pods, opener=opener) == {'api-1': '7', 'api-2': '조회 실패'}


def test_k8s_events_filter():
    items = [
        {'reason': 'Killing', 'type': 'Normal', 'message': 'Stopping container api',
         'involvedObject': {'name': 'api-6d9f-abcde'}, 'lastTimestamp': '2026-12-14T05:00:10Z'},
        {'reason': 'Started', 'type': 'Normal', 'message': 'Started', 'involvedObject': {'name': 'api-6d9f-zzz'},
         'lastTimestamp': '2026-12-14T05:00:20Z'},
        {'reason': 'Pulled', 'involvedObject': {'name': 'api-1'}, 'lastTimestamp': '2026-12-14T05:00:20Z'},
        {'reason': 'Killing', 'involvedObject': {'name': 'replay-123'}, 'lastTimestamp': '2026-12-14T05:00:20Z'},
        {'reason': 'Killing', 'involvedObject': {'name': 'api-old'}, 'lastTimestamp': '2026-12-14T03:00:00Z'},
    ]
    ev = ss.k8s_events(items, ['api'], since=at(-60))
    assert len(ev) == 2 and ev[0]['내용'].startswith('🔴') and ev[1]['내용'].startswith('🟢')


def test_alert_events_and_timeline(tmp_path):
    db = tmp_path / 'ops.db'
    con = sqlite3.connect(db)
    con.execute('CREATE TABLE alerts (ts TEXT, kind TEXT, message TEXT, sent_to TEXT)')
    con.executemany('INSERT INTO alerts VALUES (?,?,?,?)', [
        ('2026-12-14T05:00:15+00:00', 'pipeline', '[실패] monitor_dag.check_api_health', 'slack#pipeline,email'),
        ('2026-12-14T05:00:16+00:00', 'anomaly', '[이상] ...', 'email'),
        ('2026-12-14T01:00:00+00:00', 'pipeline', '오래된 알림', 'email')])
    con.commit()
    con.close()
    al = ss.alert_events(str(db), since=at(-60))
    assert len(al) == 1 and '[pipeline]' in al[0]['내용']
    assert ss.alert_events(str(tmp_path / 'none.db'), since=at(0)) == []
    rows = ss.timeline(al, ss.probe_events([(at(5), at(30))]))
    assert [r['시각(KST)'] for r in rows] == ['12-14 14:00:30', '12-14 14:00:15', '12-14 14:00:05']


class _FakeK8s(BaseHTTPRequestHandler):
    calls = []

    def _send(self, body):
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.calls.append(('GET', self.path, self.headers.get('Authorization')))
        if self.path.endswith('/deployments'):
            return self._send({'items': [_deploy('api', 1, 1)]})
        if self.path.endswith('/pods'):
            return self._send({'items': [_pod('api-1', 'api')]})
        return self._send({'items': []})

    def do_DELETE(self):
        self.calls.append(('DELETE', self.path, None))
        self._send({})

    def do_PATCH(self):
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        self.calls.append(('PATCH', self.path, self.headers.get('Content-Type'), body))
        self._send({})

    def log_message(self, *a):
        pass


def test_kube_rest_calls():
    srv = HTTPServer(('127.0.0.1', 0), _FakeK8s)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        k = ss.Kube(base=f'http://127.0.0.1:{srv.server_port}', token='tok', namespace='hdfs')
        assert k.enabled and k.deployments()[0]['metadata']['name'] == 'api'
        assert k.pods()[0]['metadata']['name'] == 'api-1'
        k.delete_pod('api-1')
        k.rollout_restart('api')
        calls = _FakeK8s.calls
        assert calls[0] == ('GET', '/apis/apps/v1/namespaces/hdfs/deployments', 'Bearer tok')
        assert ('DELETE', '/api/v1/namespaces/hdfs/pods/api-1', None) in calls
        patch = [c for c in calls if c[0] == 'PATCH'][0]
        assert patch[1].endswith('/deployments/api') and patch[2] == 'application/strategic-merge-patch+json'
        assert 'kubectl.kubernetes.io/restartedAt' in patch[3]['spec']['template']['metadata']['annotations']
    finally:
        srv.shutdown()


def test_kube_disabled_outside_cluster(monkeypatch):
    monkeypatch.setattr(ss, 'SA_DIR', ss.Path('/nonexistent'))
    assert ss.Kube().enabled is False
