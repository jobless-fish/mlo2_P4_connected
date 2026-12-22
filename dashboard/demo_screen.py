"""시연 탭: ① 성원 시연 서버(demo/server.py)의 /state 를 읽어 한 화면에 그린다.

실행(송신·재학습·롤백)은 시연 서버와 Airflow 가 한다. 이 탭은 상태를 읽고, 버튼을 누르면 /run/<이름> 만 부른다.
- DEMO_URL         시연 서버 주소 (예: http://host.docker.internal:8600). 비어 있으면 "연결 안 됨"
- DEMO_STATE_FILE  시연 서버 없이 화면을 확인할 때 쓰는 /state 응답 JSON (읽기 전용, 버튼은 꺼짐)
시연 서버 응답의 batch(예전 이름 day) 는 배치 번호다. 비어 있는 판정은 배치가 아니다.
"""
from __future__ import annotations

import html
import json
import os
import re
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

from dashboard import screens as S

STAGE_COLORS = {'done': ('#ebfbee', '#2b8a3e'), 'warn': ('#fff4e6', '#d9480f'), 'run': ('#e7f5ff', '#1971c2'),
                'wait': ('#f8f9fa', '#495057'), 'todo': ('#f8f9fa', '#adb5bd'), 'fail': ('#fff5f5', '#e03131'),
                'skip': ('#f8f9fa', '#ced4da')}
STAGE_NAMES = {'done': '완료', 'warn': '눈여겨볼 것', 'run': '진행 중', 'wait': '곧 시작', 'todo': '대기', 'fail': '실패', 'skip': '필요 없음'}
DELIVERY = {'delivered': '도착', 'failed': '실패', 'not_configured': '받을 곳 없음'}
BUTTONS = (('auto', '전체 자동 실행', 'primary'), ('batch', '다음 배치 보내기', 'secondary'),
           ('bad', '나쁜 모델 넣기', 'secondary'), ('reset', '처음으로', 'tertiary'))
# '로그 3종 비교'(samples)는 넣지 않는다: 팀 결정(12/22)으로 시연용 가짜 템플릿 E30 을 뺐다.

CSS = """
<style>
.stage-grid { width: 100%; border-collapse: separate; border-spacing: 4px; table-layout: fixed; }
.stage-grid th { font-size: .74rem; color: #495057; font-weight: 600; text-align: left; padding: 0 4px; white-space: nowrap; overflow: hidden; }
.stage-grid td { border-radius: 6px; padding: 3px 5px; vertical-align: top; overflow: hidden; }
.stage-grid td b { display: block; font-size: .72rem; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.stage-grid.names-only td span { display: none; }
.stage-grid td span { display: -webkit-box; -webkit-line-clamp: var(--lines, 2); -webkit-box-orient: vertical; font-size: .66rem; line-height: 1.2; overflow: hidden; }
.stage-grid td.row-head { background: none; font-size: .8rem; font-weight: 700; color: #212529; width: 58px; white-space: nowrap; }
.demo-list { font-size: .78rem; line-height: 1.35; }
.demo-list.big { font-size: .9rem; }
.demo-list.big small { font-size: .78rem; }
.demo-chip { border: 1px solid #dee2e6; border-radius: 10px; padding: 4px 14px; height: 64px; margin: 2px 0 18px; display: flex; flex-direction: column; justify-content: center; }
.demo-chip span { font-size: .78rem; color: #495057; }
.demo-chip b { font-size: 1.2rem; font-weight: 600; line-height: 1.15; }
.demo-chip small { font-size: .7rem; color: #868e96; }
.demo-chip b + small { margin-top: -2px; }
.demo-list div { border-bottom: 1px solid #f1f3f5; padding: 4px 0; }
.demo-list small { color: #868e96; }
.demo-tag { display: inline-block; font-size: .68rem; border-radius: 4px; padding: 0 5px; margin-right: 4px; }
</style>
"""


# ---------- 데이터 ----------

def demo_url():
    return (os.getenv('DEMO_URL') or '').rstrip('/')


def load_state():
    """(state, 출처, 오류). 출처는 'server' | 'file' | None."""
    url = demo_url()
    if url:
        try:
            with urllib.request.urlopen(url + '/state', timeout=4) as response:
                value = json.loads(response.read().decode('utf-8'))
            if not isinstance(value, dict) or value.get('error'):
                return None, 'server', f"시연 서버 오류: {value.get('error') if isinstance(value, dict) else '형식'}"
            return value, 'server', None
        except (urllib.error.URLError, OSError, ValueError) as error:
            return None, 'server', f'시연 서버에 연결하지 못했습니다 ({type(error).__name__})'
    path = os.getenv('DEMO_STATE_FILE')
    if path:
        try:
            return json.loads(Path(path).read_text(encoding='utf-8')), 'file', None
        except (OSError, ValueError) as error:
            return None, 'file', f'예시 상태 파일을 읽지 못했습니다 ({type(error).__name__})'
    return None, None, None


def run(name):
    """시연 서버에 버튼 실행을 요청한다. (성공 여부, 안내 문구)."""
    request = urllib.request.Request(f'{demo_url()}/run/{name}', method='POST', headers={'X-Demo': '1'}, data=b'')
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            body = json.loads(response.read().decode('utf-8') or '{}')
        return True, body.get('why') or '시작했습니다.'
    except urllib.error.HTTPError as error:
        try:
            why = json.loads(error.read().decode('utf-8')).get('why')
        except (ValueError, AttributeError):
            why = None
        return False, why or f'시작하지 못했습니다 (HTTP {error.code})'
    except (urllib.error.URLError, OSError, ValueError) as error:
        return False, f'시연 서버에 연결하지 못했습니다 ({type(error).__name__})'


def batch_text(text):
    """③ 알림 문구의 'N일차' 는 배치 번호다. 끝의 ' · 실행 <Run ID>' 는 화면에서 뺀다 (Airflow 에서 확인)."""
    text = re.sub(r'(\d+)\s*일차', r'배치 \1', str(text or ''))
    return re.sub(r'\s*·\s*실행 \S+$', '', text)


def batch_of(row):
    """시연 서버 응답의 배치 번호 (12/22 batch 로 이름이 바뀌기 전에는 day)."""
    value = row.get('batch', row.get('day'))  # day-ok: 성원 시연 서버(12/22 전달본)는 아직 day 로 보냄
    return None if value in (None, '') else value


def version(value):
    return '—' if value in (None, '') else f'v{value}'


def batch_results(cm):
    """배치별 결과. 새 배치가 막 시작해 결과가 아직 없으면(None) 그 줄은 '집계 중'으로 둔다."""
    rows = []
    for day, c in sorted((cm or {}).items(), key=lambda item: int(item[0]) if str(item[0]).isdigit() else 999):
        if not isinstance(c, dict):
            rows.append({'배치': f'배치 {day} · 집계 중', '판정': None, '잡은 이상': None, '오경보': None, '놓침': None,
                         '정밀도': None, '재현율': None, 'F1': None})
            continue
        tp, fp, fn = (c.get(k) for k in ('tp', 'fp', 'fn'))
        known = None not in (tp, fp, fn)
        precision = tp / (tp + fp) if known and tp + fp else None
        recall = tp / (tp + fn) if known and tp + fn else None
        f1 = 2 * precision * recall / (precision + recall) if precision and recall else None
        rows.append({'배치': f'배치 {day}', '판정': c.get('judged'),
                     '잡은 이상': tp, '오경보': fp, '놓침': fn, '정밀도': precision, '재현율': recall, 'F1': f1})
    if len(rows) > 1:
        rows.append(_total_row(rows, cm))
    frame = pd.DataFrame(rows)
    for key in ('정밀도', '재현율'):
        if key in frame:
            frame[key] = pd.to_numeric(frame[key]) * 100
    return frame


def _total_row(rows, cm):
    """지금까지 끝난 배치의 합계. 한 칸이라도 모르는 값이 있으면 그 칸 합계도 모름으로 둔다."""
    def total(key):
        values = [r[key] for r in rows]          # 집계 중인 배치가 있으면 합계도 모름
        return None if any(v is None for v in values) else sum(values)
    tp, fp, fn = total('잡은 이상'), total('오경보'), total('놓침')
    known = None not in (tp, fp, fn)
    precision = tp / (tp + fp) if known and tp + fp else None
    recall = tp / (tp + fn) if known and tp + fn else None
    f1 = 2 * precision * recall / (precision + recall) if precision and recall else None
    return {'배치': '누계', '판정': total('판정'), '잡은 이상': tp, '오경보': fp, '놓침': fn,
            '정밀도': precision, '재현율': recall, 'F1': f1}


def drift_matrix(cycles):
    """배치 × 핵심 패턴. 값 = 거리 ÷ 임계값 (1배를 넘으면 그 패턴이 넘음), 마지막 칸 = 판정."""
    values, over = [], []
    for cycle in cycles or []:
        items = [i for i in cycle.get('drift_items') or [] if i.get('threshold')]
        if not items:
            continue
        count = sum(1 for i in items if i.get('exceeded'))
        detected = count >= S.DRIFT_MIN_EXCEEDED
        row, hit = {'배치': f"배치 {batch_of(cycle)} · {'감지' if detected else '없음'}"}, {'배치': detected}
        for item in items:
            row[item['name']] = f"{item['distance'] / item['threshold']:.1f}배"
            hit[item['name']] = bool(item.get('exceeded'))
        values.append(row)
        over.append(hit)
    return pd.DataFrame(values), pd.DataFrame(over)


def bins_frame(bins):
    frame = pd.DataFrame(bins or [])
    if frame.empty:
        return frame
    frame = frame[frame['n'] >= 100].copy()      # 5초에 100건 미만은 비율이 흔들려 뺀다 (시연 서버 화면과 같음)
    frame['시각'] = pd.to_datetime(frame['t'], unit='s', utc=True).dt.tz_convert('Asia/Seoul').dt.tz_localize(None)
    frame['이상 비율'] = frame['k'] / frame['n']
    frame['모델'] = frame['v'].map(version)
    batch = frame['d'] if 'd' in frame else (frame['b'] if 'b' in frame else pd.Series([None] * len(frame), index=frame.index))
    frame['구간'] = batch.map(lambda d: '배치 밖' if d is None or pd.isna(d) else f'배치 {int(d)}')
    return frame


# ---------- 화면 ----------

def demo_tab():
    L = S.layout()
    # 위 카드 줄(KPI)을 없애고 버튼 줄 오른쪽에 작은 카드 2개(지금 모델·드리프트 감지)만 둔다 (12/22 요청).
    # 남는 높이는 아래 패널들에 나눠 준다.
    top_h = 70
    spare = L.main + L.sub + L.kpi_total - top_h
    L.main = int(spare * .52)
    L.sub = spare - L.main
    st.markdown(CSS, unsafe_allow_html=True)
    state, source, error = load_state()
    live = source == 'server' and state is not None
    busy = bool(state and (state.get('busy') or state.get('auto')))
    cycles = (state or {}).get('cycles') or []
    with st.container(key='topbar-demo'):
        left, mid, right = st.columns([3.6, 1, 1], vertical_alignment='center')
        with left:
            with st.container(horizontal=True, vertical_alignment='center', gap='small'):
                for name, label, kind in BUTTONS:
                    if name == 'reset':     # 시연 서버가 DB 기록과 재학습 자료를 지우므로 한 번 더 묻는다 (12/22 어진 제안)
                        with st.popover(label, disabled=not live or busy, key='demo-reset-ask'):
                            st.markdown('**시연 기록을 모두 지우고 처음으로 돌아갑니다.**  \n'
                                        '시연 서버의 판정·정답·알림 기록과 재학습 자료가 지워지고 되돌릴 수 없습니다.')
                            if st.button('지우고 처음으로', key='demo-reset', type='primary'):
                                ok, why = run(name)
                                (st.toast if ok else st.warning)(why)
                        continue
                    if st.button(label, key=f'demo-{name}', type=kind, disabled=not live or busy):
                        ok, why = run(name)
                        (st.toast if ok else st.warning)(why)
                st.caption(status_text(state, source, error))
        if state is not None:
            models = {str(m.get('v')): m for m in state.get('models') or []}
            kind = models.get(str(state.get('version')), {}).get('type')
            hits = sum(1 for c in cycles for s in c.get('stages') or [] if s.get('n') == '드리프트 검사' and s.get('s') == 'warn')
            mid.markdown(_chip('지금 판정하는 모델', version(state.get('version')), kind), unsafe_allow_html=True)
            right.markdown(_chip('드리프트 감지', f'{hits}회', f'끝난 배치 {sum(1 for c in cycles if c.get("ended"))}개 중'), unsafe_allow_html=True)
    if state is None:
        S.empty(error or '시연 서버 주소(DEMO_URL)가 설정되지 않았습니다. 시연 서버를 띄운 뒤 주소를 넣어 주세요.')
        return
    bad = state.get('bad') or {}
    # 위 줄: 진행 단계 + 들어오는 로그(크게)
    with st.container(key='main-demo'):
        left, right = st.columns([1.5, 1])
        with left:
            with S.panel('demo-stages', '지금 어디까지 왔나', '배치마다 9단계 · 초록 완료 · 주황 눈여겨볼 것 · 회색 필요 없음', height=L.main):
                rows = len(cycles) + (1 if bad.get('start') else 0)
                room = (L.main - 80) / rows if rows else 99
                lines = 2 if room >= 52 else (1 if room >= 38 else 0)     # 창이 낮으면 설명을 줄이고, 더 낮으면 단계 이름만 (마우스를 올리면 설명)
                st.markdown(stage_grid(cycles, bad, lines), unsafe_allow_html=True)
        with right:
            with S.panel('demo-feed', '들어오는 로그', '최근 들어온 블록부터 · 실제 HDFS 로그 일부', height=L.main):
                with st.container(height=S._inner[0], border=False):
                    st.markdown(feed_list(state.get('feed')).replace("class='demo-list'", "class='demo-list big'", 1),
                                unsafe_allow_html=True)
    # 아래 줄: 이상 판정 비율 · 누계 · 모델 변화 · 드리프트/알림을 탭 전환 없이 나란히
    with st.container(key='sub-demo'):
        a, b, c, d = st.columns([1.35, 1.2, 1, .95])
        with a:
            with S.panel('demo-rate', '이상으로 판정한 비율', '5초 단위 · 세로선 = 모델 교체 · 점선 = 롤백 기준', height=L.sub):
                rate_chart(state.get('bins'))
        with b:
            with S.panel('demo-cm', '누계 · 배치별 결과', '정답과 비교 · 맨 아래 = 합계 · 배치 밖 판정은 뺌', height=L.sub):
                frame = batch_results(state.get('cm'))
                if frame.empty:
                    S.empty('아직 끝난 배치가 없습니다.')
                else:
                    st.dataframe(frame[['배치', '판정', '잡은 이상', '오경보', '놓침', 'F1']], hide_index=True, width='stretch',
                                 height=S._inner[0], row_height=30, key='demo_cm', column_config={
                        '판정': st.column_config.NumberColumn(format='localized'),
                        '잡은 이상': st.column_config.NumberColumn(format='localized'),
                        '오경보': st.column_config.NumberColumn(format='localized'),
                        '놓침': st.column_config.NumberColumn(format='localized'),
                        'F1': st.column_config.NumberColumn(format='%.3f')})
        with c:
            with S.panel('demo-models', '모델 변화', '최근 것부터 · 교체·거부·롤백 기록', height=L.sub):
                with st.container(height=S._inner[0], border=False):
                    st.markdown(model_list(state.get('models')), unsafe_allow_html=True)
        with d:
            with S.panel('demo-side', '드리프트 · 알림', '거리 ÷ 임계값 · 1배 넘으면 빨강 · 2/4 이상 감지', height=L.sub):
                pick = st.segmented_control('보기', ['드리프트 검사', '알림'], default='드리프트 검사',
                                            key='demo_side', label_visibility='collapsed')
                inner = max(80, S._inner[0] - 44)
                if pick == '알림':
                    with st.container(height=inner, border=False):
                        st.markdown(alert_list(state.get('alerts')), unsafe_allow_html=True)
                else:
                    values, over = drift_matrix(cycles)
                    if values.empty:
                        S.empty('드리프트 검사 기록이 없습니다.')
                    else:
                        styled = values.style.apply(lambda col: ['color:#d9480f;font-weight:700' if bool(over.at[i, col.name]) else ''
                                                                 for i in col.index])
                        st.dataframe(styled, hide_index=True, width='stretch', height=inner, row_height=30, key='demo_drift')


def _chip(label, value, note=None):
    note = f"<small>{html.escape(str(note))}</small>" if note else ''
    return (f"<div class='demo-chip'><span>{html.escape(label)}</span><b>{html.escape(str(value))}</b>{note}</div>")


def status_text(state, source, error):
    if error:
        return error
    if state is None:
        return '시연 서버 연결 안 됨'
    head = '예시 상태 파일(버튼 꺼짐)' if source == 'file' else '시연 서버 연결됨'
    say = state.get('why') or state.get('err') or (f"진행 중: {state['busy']}" if state.get('busy') else None)
    if not say:
        sizes, done = state.get('sizes') or {}, sum(1 for c in state.get('cycles') or [] if c.get('ended'))
        say = f'배치 {len(sizes)}개를 모두 마쳤습니다' if sizes and done >= len(sizes) else (
            f"다음: 배치 {state['next']}" if state.get('next') else '대기 중')
    return f"{head} · {say} · 기준 {S.kst(state.get('now'))} KST"


def rollback_text(bad):
    """롤백 소요 시간 (12/22 2차 피드백 2): 나쁜 모델이 API 에 반영된 때(시연 서버 bad.in)
    → API 가 이전 버전으로 돌아온 것을 확인한 때(bad.end). 감시 주기 2번이 들어가므로 실행마다 다르다."""
    try:
        start = datetime.fromisoformat(bad['in'].replace('Z', '+00:00'))
        end = datetime.fromisoformat(bad['end'].replace('Z', '+00:00'))
        return f'{int((end - start).total_seconds())}초'
    except (KeyError, TypeError, ValueError, AttributeError):
        return '—'


def _cell(stage):
    background, color = STAGE_COLORS.get(stage.get('s'), STAGE_COLORS['todo'])
    return (f"<td style='background:{background};color:{color}' title='{html.escape(STAGE_NAMES.get(stage.get('s'), '상태 미확인'))} · {html.escape(str(stage.get('t') or ''))}'>"
            f"<b>{html.escape(str(stage.get('n') or ''))}</b><span>{html.escape(str(stage.get('t') or ''))}</span></td>")


def stage_grid(cycles, bad, lines=2):
    if not cycles:
        return "<div class='demo-list'>아직 보낸 배치가 없습니다.</div>"
    width = max(len(c.get('stages') or []) for c in cycles) or 1
    rows = []
    for cycle in cycles:
        stages = cycle.get('stages') or []
        rows.append(f"<tr><td class='row-head'>배치 {html.escape(str(batch_of(cycle)))}</td>"
                    + ''.join(_cell(s) for s in stages) + '<td></td>' * (width - len(stages)) + '</tr>')
    if bad.get('start'):
        steps = [{'n': '나쁜 모델 투입', 's': 'done', 't': f"{version(bad.get('from'))} → {version(bad.get('bad'))}"},
                 {'n': '이상 판정 급증', 's': 'warn' if bad.get('end') else 'run', 't': '롤백 기준을 두 번 연속 넘음' if bad.get('end') else '감시 중'},
                 {'n': '자동 롤백', 's': 'done' if bad.get('back') else 'todo', 't': f"{version(bad.get('bad'))} → {version(bad.get('back'))}" if bad.get('back') else '대기'},
                 {'n': 'API 복귀 확인', 's': 'done' if bad.get('end') else 'todo', 't': f"API {version(bad.get('back'))} · 반영→복귀 {rollback_text(bad)}" if bad.get('end') else '대기'}]
        span = max(1, width // 4)
        cells = ''.join(_cell(s).replace('<td ', f"<td colspan='{span}' ", 1) for s in steps)
        rows.append(f"<tr><td class='row-head'>롤백 실험</td>{cells}</tr>")
    return f"<table class='stage-grid{' names-only' if lines == 0 else ''}' style='--lines:{max(lines, 1)}'>{''.join(rows)}</table>"


def rate_chart(bins):
    frame = bins_frame(bins)
    if frame.empty:
        S.empty('아직 판정이 없습니다.')
        return
    frame = frame.reset_index(drop=True)
    frame['순서'] = frame.index
    line = alt.Chart(frame).mark_line(color=S.NORMAL, point=alt.OverlayMarkDef(size=12)).encode(
        x=alt.X('순서:Q', title=None, axis=alt.Axis(labels=False, ticks=False)),
        y=alt.Y('이상 비율:Q', title=None, axis=alt.Axis(format='%'), scale=alt.Scale(domain=[0, 1])),
        tooltip=[alt.Tooltip('시각:T', format='%H:%M:%S'), '구간', '모델', alt.Tooltip('이상 비율:Q', format='.1%'), alt.Tooltip('n:Q', title='판정 수')])
    changes = frame[frame['모델'] != frame['모델'].shift()]
    rules = alt.Chart(changes).mark_rule(color='#1c7ed6').encode(x='순서:Q')
    labels = alt.Chart(changes).mark_text(align='left', dx=3, baseline='top', color='#1c7ed6', fontWeight='bold', clip=True).encode(
        x='순서:Q', y=alt.datum(1), text='모델:N')
    starts = frame[frame['구간'] != frame['구간'].shift()]
    names = alt.Chart(starts).mark_text(align='left', dx=3, dy=14, baseline='top', color='#868e96', fontSize=10, clip=True).encode(
        x='순서:Q', y=alt.datum(1), text='구간:N')
    # 글자는 그림 안(위쪽)에만 두고 밖으로 나가면 자른다. 글자가 그림 밖으로 나가면 그래프 높이가
    # 줄어들어 선이 위에 일자로 붙어 보이던 문제(12/22)를 막는다
    layers = [line, rules, labels, names]
    _, rollback = S.thresholds()
    if rollback is not None:
        layers.append(alt.Chart(pd.DataFrame({'y': [rollback]})).mark_rule(strokeDash=[4, 3], color=S.ANOMALY).encode(y='y:Q'))
    S.chart(alt.layer(*layers))


def _when(value):
    return S.kst(value) if value else '—'


def alert_list(alerts):
    if not alerts:
        return "<div class='demo-list'>알림이 없습니다.</div>"
    items = []
    for alert in alerts:
        delivery = ' · '.join(f"{html.escape(str(d.get('channel')))} {DELIVERY.get(d.get('status'), html.escape(str(d.get('status') or '알 수 없음')))}"
                              for d in alert.get('delivery') or []) or '전달 기록 없음'
        items.append(f"<div>{html.escape(batch_text(alert.get('message')))}<br><small>{_when(alert.get('ts'))} · {delivery}</small></div>")
    return f"<div class='demo-list'>{''.join(items)}</div>"


def model_list(models):
    if not models:
        return "<div class='demo-list'>모델 기록이 없습니다.</div>"
    tags = {'champion': ('#ebfbee', '#2b8a3e', '지금 사용 중'), 'archived': ('#f1f3f5', '#495057', '보관'),
            'rejected': ('#fff4e6', '#d9480f', '거부'), 'rolled_back': ('#fff5f5', '#e03131', '롤백됨')}
    items = []
    for model in reversed(models):
        background, color, word = tags.get(model.get('status'), ('#f1f3f5', '#495057', html.escape(str(model.get('status') or '상태 미확인'))))
        bad = "<span class='demo-tag' style='background:#fff5f5;color:#e03131'>일부러 넣은 나쁜 모델</span>" if model.get('bad') else ''
        f1 = f" · 검증 F1 {model['f1']:.3f}" if isinstance(model.get('f1'), (int, float)) else ''
        items.append(f"<div><b>{version(model.get('v'))} {html.escape(str(model.get('type') or ''))}</b> "
                     f"<span class='demo-tag' style='background:{background};color:{color}'>{word}</span>{bad}{f1}<br>"
                     f"<small>{html.escape(str(model.get('reason') or ''))}<br>심사: {html.escape(str(model.get('gate') or '—'))}</small></div>")
    return f"<div class='demo-list'>{''.join(items)}</div>"


def feed_list(feed):
    if not feed:
        return "<div class='demo-list'>들어온 로그가 없습니다.</div>"
    items = []
    for row in list(feed)[::-1][:30]:
        flag = row.get('flag')
        tag = ("<span class='demo-tag' style='background:#fff5f5;color:#e03131'>이상</span>" if flag == 1 else
               "<span class='demo-tag' style='background:#ebfbee;color:#2b8a3e'>정상</span>" if flag == 0 else
               "<span class='demo-tag' style='background:#f1f3f5;color:#495057'>판정 없음</span>")
        where = f"배치 {batch_of(row)}" if batch_of(row) is not None else '배치 밖'
        prob = f" · 확률 {row['prob']:.3f}" if isinstance(row.get('prob'), (int, float)) else ''
        lines = '<br>'.join(html.escape(str(line))[:160] for line in (row.get('lines') or [])[:3])
        items.append(f"<div>{tag}<b>{html.escape(str(row.get('block') or ''))}</b> <small>{where} · {version(row.get('v'))}{prob}</small>"
                     f"<br><small style='font-family:monospace'>{lines}</small></div>")
    return f"<div class='demo-list'>{''.join(items)}<small>실제 HDFS 로그 · 일부 블록만 골라 표시</small></div>"
