"""API·송신 탭 (② 박준범 시안 → ⑤ 대시보드에 붙일 코드).

② 판정 API 와 송신기가 제대로 일하는지 보여 준다. 드리프트 탭과 같은 틀(카드 5개 → 큰 칸 2개 → 아래 칸 2개)과 같은 표 모양(DRIFT_CSS)을 쓴다.
읽는 것 (모두 읽기 전용, 없으면 안내 문구):
- ops.db: api_requests(② 요청마다 결과 코드·응답시간), predictions, labels, quarantine, retrain_runs(③), alerts(③)
- API: GET /health, GET /model   (주소 API_URL, 기본 http://api:8000)
- data/batches/batches.json: 배치별 전체 블록 수
- 쿠버네티스: dashboard/service_status.py 의 Kube (없으면 "확인 불가")
"""
from __future__ import annotations

import html
import json
import os
import sqlite3
import urllib.request
from pathlib import Path

import pandas as pd
import streamlit as st

from dashboard import screens as S

OK, HELD, BAD, FAIL = S.NORMAL, '#1c7ed6', S.ANOMALY, '#e03131'
KINDS = [  # (이름, 조건, DB 기록, 처리, 색)
    ('판정 (200)', 'E1~E29 정수 · 학습에 있는 템플릿만', 'predictions', '판정', OK),
    ('보류 (202)', 'E1~E29 밖 키 (처음 보는 템플릿)', 'quarantine · unknown_template', '판정 보류 · 격리', HELD),
    ('거절 (422)', '음수·문자·counts 없음 등 깨진 입력', 'quarantine · invalid_input', '거절 · 격리', BAD),
    ('실패 (5xx)', '모델 없음(503) · 서버 오류(500)', 'api_requests', '송신기 재시도 → ③ [실패] 알림', FAIL),
]
EXTRA_CSS = """<style>
.ap-head { display:flex; gap:8px; align-items:center; }
.ap-dot { display:inline-block; width:8px; height:8px; border-radius:50%; margin-right:5px; vertical-align:middle; }
.dz-trend td.dim { color:#adb5bd; } .dz-trend th small { display:block; font-weight:400; color:#868e96; font-size:.66rem; }
</style>"""


# ---------- 데이터 ----------

def _ro(path):
    con = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=5)
    con.row_factory = sqlite3.Row
    return con


def _has(con, name):
    return con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def _batch_col(con, table):
    """배치 칸 이름. 12/22 이전 옛 일차 DB 는 같은 자리에 다른 이름을 써서, 읽기만 그 이름으로 한다 (다른 탭과 같은 처리)."""
    cols = [r[1] for r in con.execute(f'PRAGMA table_info({table})')]
    if 'batch' in cols:
        return 'batch'
    return 'day' if 'day' in cols else 'NULL'  # day-ok: 옛 일차 DB 를 읽기만 함


def read_ops(path):
    """화면에 쓸 값을 한 번에 모은다. 표가 없으면 그 값만 None."""
    out = {'requests': None, 'kinds': None, 'p95': None, 'batches': [], 'quarantine': None, 'retrains': [], 'rollbacks': []}
    with _ro(path) as con:
        if _has(con, 'api_requests'):
            req = pd.read_sql("SELECT ts, path, status, ms, items, held, model_version, served_by FROM api_requests "
                              "ORDER BY rowid DESC LIMIT 5000", con)
            out['requests'] = req
            ok = req[(req.path == '/predict') & req.status.isin([200, 202])]
            out['p95'] = (float(ok.ms.quantile(.95)), len(ok)) if len(ok) else None
            agg = con.execute("SELECT SUM(CASE WHEN status IN (200,202) THEN items - COALESCE(held,0) END), "
                              "SUM(CASE WHEN status IN (200,202) THEN held END), SUM(status = 422), SUM(status >= 500), "
                              "COUNT(*), MIN(ts), MAX(ts) FROM api_requests").fetchone()
            out['kinds'] = [int(agg[0] or 0), int(agg[1] or 0), int(agg[2] or 0), int(agg[3] or 0)]
            out['req_count'], out['req_span'] = agg[4], (agg[5], agg[6])
        col = _batch_col(con, 'predictions')
        for row in con.execute(f"SELECT {col} AS batch, COUNT(DISTINCT block_id) n, SUM(is_anomaly) a, MIN(ts) t0, MAX(ts) t1 "
                               f"FROM predictions WHERE {col} IS NOT NULL GROUP BY {col}"):
            if str(row['batch']).isdigit():      # 옛 DB 의 숫자가 아닌 값(예: 'drift')은 배치가 아니라 뺀다
                out['batches'].append({**dict(row), 'batch': int(row['batch'])})
        if _has(con, 'labels'):
            col = _batch_col(con, 'labels')
            labels = dict(con.execute(f"SELECT {col}, COUNT(DISTINCT block_id) FROM labels WHERE {col} IS NOT NULL GROUP BY {col}").fetchall())
            for b in out['batches']:
                b['labels'] = labels.get(b['batch'], 0)
        if out['requests'] is not None:
            for b in out['batches']:
                with_ts = con.execute("SELECT ms FROM api_requests WHERE ts BETWEEN ? AND ? AND status IN (200,202)",
                                      (b['t0'], b['t1'])).fetchall()
                b['p95'] = float(pd.Series([r[0] for r in with_ts]).quantile(.95)) if with_ts else None
                b['path'] = con.execute("SELECT path FROM api_requests WHERE ts BETWEEN ? AND ? GROUP BY path "
                                        "ORDER BY COUNT(*) DESC LIMIT 1", (b['t0'], b['t1'])).fetchone()
        if _has(con, 'quarantine'):
            col = _batch_col(con, 'quarantine')
            out['quarantine'] = pd.read_sql(f"SELECT ts, block_id, {col} AS batch, reason, detail, model_version FROM quarantine "
                                            "ORDER BY rowid DESC LIMIT 200", con)
        if _has(con, 'retrain_runs'):
            out['retrains'] = [dict(r) for r in con.execute("SELECT * FROM retrain_runs ORDER BY checked_at DESC LIMIT 20")]
        if _has(con, 'alerts'):
            out['rollbacks'] = [dict(r) for r in con.execute(
                "SELECT ts, kind, message FROM alerts WHERE kind IN ('rollback','model') ORDER BY ts DESC LIMIT 20")]
    return out


def api_get(path):
    base = (os.getenv('API_URL') or 'http://api:8000').rstrip('/')
    try:
        with urllib.request.urlopen(base + path, timeout=3) as response:
            return response.status, json.loads(response.read().decode('utf-8'))
    except Exception as error:  # noqa: BLE001  연결 실패·503 모두 "응답 없음/모델 없음"으로
        return getattr(error, 'code', None), None


def batch_totals():
    path = Path(os.getenv('BATCHES_DIR', 'data/batches')) / 'batches.json'
    try:
        items = json.loads(path.read_text(encoding='utf-8')).get('batches', [])
        return {int(b['batch']): int(b['blocks']) for b in items}
    except (OSError, ValueError, KeyError, TypeError):
        return {}


# ---------- 그리기 ----------

def kinds_table(kinds):
    total = sum(kinds) or 1
    rows = []
    for (name, cond, db, act, color), n in zip(KINDS, kinds):
        share = n / total
        rows.append(f"<tr><td><b>{name}</b><small>{cond}</small></td><td class='n'>{n:,}</td><td class='n'>{share:.3%}</td>"
                    f"<td class='bar'><div class='track'><i style='width:{max(share * 100, .6 if n else 0):.1f}%;background:{color}'></i></div></td>"
                    f"<td>{db}</td><td><span class='ap-dot' style='background:{color}'></span>{act}</td></tr>")
    head = "<tr><th>응답</th><th class='n'>블록</th><th class='n'>비율</th><th>비율 막대</th><th>DB 기록</th><th>처리</th></tr>"
    note = ("판정(200)만 predictions 에 들어갑니다. 보류·거절은 quarantine 에 따로 남겨 <b>③ 경보율·롤백 계산에 섞이지 않습니다.</b> "
            "API 가 응답하지 않으면 송신기가 1·2·4초 간격으로 다시 보내고, 그래도 안 되면 ③ 이 [실패] 알림을 보냅니다.")
    return f"<table class='dz-table'>{head}{''.join(rows)}</table><div class='dz-sum'>{note}</div>"


def batch_table(batches, totals):
    by = {int(b['batch']): b for b in batches}
    numbers = sorted(set(totals) | set(by)) or [1, 2, 3, 4]
    cells = {k: [] for k in ('bar', 'state', 'labels', 'missing', 'took', 'anom', 'p95', 'total')}
    # 전체 블록 수(batches.json)를 모르는 배치는 보이는 배치 중 가장 많은 판정 수를 기준으로 막대 높이를 잡는다
    top = max([b['n'] for b in by.values() if b.get('n')] or [0])
    for n in numbers:
        b, total = by.get(n), totals.get(n)
        done = b and total and b['n'] >= total and b.get('labels', 0) >= total
        base = total or top
        h = 0 if not b or not base else min(100, b['n'] / base * 100)
        cells['bar'].append(f"<td class='col'><div class='colbox'><i style='height:{h:.0f}%;background:{OK}'></i></div>"
                            f"<b>{S.num(b['n']) if b else 0}</b></td>")
        state = ('<span class="dz ok">● 완료</span>' if done else '<span class="dz">● 보내는 중</span>' if b
                 else '<span class="dz unk">● 아직</span>')
        cells['state'].append(f'<td>{state}</td>')
        cells['labels'].append(f"<td>{S.num(b.get('labels')) if b else '–'}</td>")
        cells['missing'].append(f"<td>{S.num(max(0, total - b['n'])) if b and total else '–'}</td>")
        took = (pd.to_datetime(b['t1']) - pd.to_datetime(b['t0'])).total_seconds() if b else None
        cells['took'].append(f"<td>{'–' if took is None else (f'{took:.0f}초' if took < 120 else f'{took / 60:.0f}분')}</td>")
        cells['anom'].append(f"<td>{S.num(b['a']) if b else '–'}</td>")
        p95 = b.get('p95') if b else None
        cells['p95'].append(f"<td>{'–' if p95 is None else f'{p95:.0f} ms'}</td>")
        cells['total'].append(f"<td>{S.num(total) if total else '—'}</td>")
    head = ''.join(f"<th>{n}<small>{S.num(totals[n]) + '블록' if totals.get(n) else ''}</small></th>" for n in numbers)
    names = [('bar', '판정 블록'), ('state', '상태'), ('labels', '정답 블록'), ('missing', '빠진 블록<small>전체 − 판정</small>'),
             ('took', '걸린 시간'), ('anom', '이상 판정'), ('p95', '요청 p95')]
    rows = [f"<tr><th class='rh'>배치</th>{head}</tr>"] + [f"<tr><td class='rh'>{label}</td>{''.join(cells[k])}</tr>" for k, label in names]
    return f"<table class='dz-trend'>{''.join(rows)}</table>"


def swap_links(retrains, alerts):
    """모델이 바뀔 때마다 API 가 그 버전을 실제로 쓰는지: ③ retrain_runs 와 롤백 알림을 칩으로."""
    out = []
    for run in retrains[:3]:
        api = {1: f"API {S.version(run.get('api_version'))} 확인 ✓", 0: f"API {S.version(run.get('api_version'))} 불일치"}.get(run.get('api_ok'), 'API 확인 전')
        chips = [f"{'재학습' if run.get('reason') == 'drift' else '첫 학습'} 후보 {S.version(run.get('candidate'))}",
                 S.DECISIONS.get(str(run.get('decision')), str(run.get('decision'))), '/reload', api]
        out.append(f"<div class='dz-link'><small>{S.kst(run.get('checked_at'))} · {html.escape(str(run.get('run_id', '')))}</small><div>"
                   + ' → '.join(f"<span class='chip'>{html.escape(c)}</span>" for c in chips) + '</div></div>')
    for a in [a for a in alerts if a['kind'] == 'rollback'][:2]:
        out.append(f"<div class='dz-link'><small>{S.kst(a['ts'])} · 롤백</small><div>"
                   + ' → '.join(f"<span class='chip'>{c}</span>" for c in ('나쁜 모델 감지', '롤백', '/reload', 'API 이전 버전 확인 ✓'))
                   + f"</div><small>{html.escape(a['message'][:90])}</small></div>")
    return ''.join(out) or "<div class='dz-link'><small>모델 교체 기록(retrain_runs)이 없습니다.</small></div>"


def detail_text(raw):
    """quarantine.detail(JSON)을 한 줄로: 거절은 '칸: 이유', 보류는 '처음 보는 템플릿: E30'."""
    try:
        d = json.loads(raw or '{}')
    except ValueError:
        return str(raw or '')[:80]
    if d.get('unknown_templates'):
        return '처음 보는 템플릿: ' + ', '.join(map(str, d['unknown_templates']))
    errs = d.get('errors') or []
    return ' · '.join(f"{'.'.join(map(str, e.get('loc', [])))}: {e.get('msg', '')}" for e in errs[:2]) or '—'


def api_tab():
    """API·송신 탭: 카드 5개 → 응답 종류별 근거 · 배치별 송신 → 격리 기록 · 모델 교체 연결."""
    L = S.layout()
    try:
        ops = read_ops(S.db_path())
    except Exception as error:  # noqa: BLE001
        S.db_error(error)
        return
    st.markdown(S.DRIFT_CSS + EXTRA_CSS, unsafe_allow_html=True)
    code, health = api_get('/health')
    _, model = api_get('/model')
    totals = batch_totals()
    kinds = ops['kinds']
    with st.container(key='kpi-api'):
        cols = S.kpi_columns(L, 5)
        state = '● 정상' if code == 200 else ('● 모델 없음' if code == 503 else '● 응답 없음')
        cols[0].metric('API 상태', state, border=True, height=L.kpi, delta=f"/health {code or '—'} · 판정 {S.version((health or {}).get('model_version'))}",
                       delta_color='off', delta_arrow='off')
        p95 = ops['p95']
        cols[1].metric('응답시간 p95', '—' if not p95 else f'{p95[0]:.0f} ms', border=True, height=L.kpi,
                       delta='요청 기록 없음' if not p95 else f'/predict 한 건 · 최근 {p95[1]:,}건', delta_color='off', delta_arrow='off')
        cols[2].metric('격리된 블록', '—' if kinds is None else S.num(kinds[1] + kinds[2]), border=True, height=L.kpi,
                       delta='—' if kinds is None else f'보류 {kinds[1]:,} · 거절 {kinds[2]:,} · 실패 요청 {kinds[3]:,}', delta_color='off', delta_arrow='off')
        cols[3].metric('판정 모델', S.version((model or {}).get('version')), border=True, height=L.kpi,
                       delta=f"{(model or {}).get('alias') or '—'} · {(model or {}).get('source') or '—'}", delta_color='off', delta_arrow='off')
        done = sum(1 for b in ops['batches'] if totals.get(int(b['batch'])) and b['n'] >= totals[int(b['batch'])]
                   and b.get('labels', 0) >= totals[int(b['batch'])])
        cols[4].metric('배치 송신', f'{done} / {len(totals) or 4}', border=True, height=L.kpi,
                       delta='판정·정답 모두 들어간 배치', delta_color='off', delta_arrow='off')
    with st.container(key='main-api'):
        left, right = st.columns([1.75, 1])
        with left:
            span = ops.get('req_span') or (None, None)
            with S.panel('api-kinds', '응답 종류별 근거',
                         f"송신기가 보낸 블록을 API 가 어떻게 처리했는지 · 자료: api_requests 표 {S.num(ops.get('req_count'))}건 "
                         f"({S.kst(span[0])} ~ {S.kst(span[1])})", height=L.main):
                if kinds is None:
                    S.empty('요청 기록(api_requests)이 아직 없습니다. ② API 를 최신 main 으로 다시 띄우면 생깁니다.')
                else:
                    st.markdown(kinds_table(kinds), unsafe_allow_html=True)
        with right:
            with S.panel('api-batches', '배치별 송신', 'send.py --batch N · 자료: predictions, labels, api_requests 표, batches.json', height=L.main):
                with st.container(height=S._inner[0], border=False):
                    st.markdown(batch_table(ops['batches'], totals), unsafe_allow_html=True)
    with st.container(key='sub-api'):
        a, b = st.columns([1.75, 1])
        with a:
            with S.panel('api-quarantine', '격리 기록', '최신순 · 보류(202)·거절(422) 된 요청 · 자료: quarantine 표 · 최대 200건', height=L.sub):
                q = ops['quarantine']
                if q is None or q.empty:
                    S.empty('격리된 요청이 없습니다.')
                else:
                    view = pd.DataFrame({'시각': q.ts.map(S.kst), '블록': q.block_id.fillna('—'), '배치': q.batch.map(lambda v: '—' if pd.isna(v) else (int(v) if str(v).isdigit() else str(v))),
                                         '사유': q.reason.map({'unknown_template': '보류 · 처음 보는 템플릿', 'invalid_input': '거절 · 깨진 입력'}).fillna(q.reason),
                                         '내용': q.detail.map(detail_text), '모델': q.model_version.map(S.version)})
                    S.table(view, 'api_quarantine')
        with b:
            with S.panel('api-swap', '모델 교체 연결', '모델이 바뀌면 API 가 실제로 그 버전을 쓰는지 · 자료: retrain_runs, alerts 표', height=L.sub):
                with st.container(height=max(80, S._inner[0] - 40), border=False):
                    st.markdown(swap_links(ops['retrains'], ops['rollbacks']), unsafe_allow_html=True)
                reference_popover(ops)


def reference_popover(ops):
    with st.popover('참고 자료 · 최근 요청 · 쿠버네티스 파드', width='stretch'):
        req = ops['requests']
        if req is not None and not req.empty:
            st.dataframe(pd.DataFrame({'시각': req.ts.map(S.kst), '경로': req.path, '결과': req.status, '블록': req['items'],
                                       '보류': req.held, 'ms': req.ms, '모델': req.model_version.map(S.version), '서버': req.served_by}).head(200),
                         hide_index=True, width='stretch')
        try:
            from dashboard import service_status as ss
            pods = ss.summarize_pods(ss.Kube().pods(), ['api'])
            st.dataframe(pd.DataFrame(pods), hide_index=True, width='stretch')
        except Exception:  # noqa: BLE001
            st.caption('쿠버네티스 확인 불가 (compose 로 띄우면 정상입니다).')
        st.caption('Swagger: API 주소 /docs · 계약: predict_api v3')
