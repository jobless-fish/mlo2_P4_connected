"""로그 단위(STREAM) 파이프라인용 탭 화면. 틀은 screens.py 와 같다 (KPI 줄 → 큰 그래프 줄 → 보조 줄).

운영 DB에 raw_logs·block_state 표가 있으면 app.py 가 이 화면을 쓴다. 표가 없으면 기존 블록 단위 화면을 쓴다.
"""
from __future__ import annotations

import os

import altair as alt
import pandas as pd
import streamlit as st

from dashboard import live, stream_monitor
from dashboard.screens import (ANOMALY, MUTED, NORMAL, _inner, ago, chart, db_error, db_path, empty, layout,
                               num, panel, pct, score, table)

GROUP_COLORS = {'규칙': '#e03131', '모델': '#f08c00', '무로그': '#7048e8'}
STAGE_COLORS = {'쓰기 중': '#7048e8', '쓰기 완료': '#4c6ef5', '삭제 완료': '#868e96'}
FEED_STALE_SEC = 300      # 기획안: 서버 시각 5분 수신 없음 → feed_stale


def full_kst(value):
    """연도까지 보이는 KST 표시 (로그 시각은 원본 연도가 현재와 다를 수 있다)."""
    shown = live.display_time(value)
    return shown[:16].replace('T', ' ') if shown and '미확인' not in shown else (shown or '—')


def short_kst(value):
    shown = live.display_time(value)
    return shown[5:19].replace('T', ' ') if shown and '미확인' not in shown else (shown or '—')


def to_kst_axis(series):
    return pd.to_datetime(series, utc=True, errors='coerce').dt.tz_convert('Asia/Seoul').dt.tz_localize(None)


def health():
    """API /health. 주소가 없으면 None, 실패하면 error 키만 담아 돌려준다."""
    url = os.getenv('API_HEALTH_URL', '')
    if not url:
        return None
    try:
        return live.read_health(url)
    except Exception as error:      # noqa: BLE001
        return {'error': f'/health 조회 실패 ({type(error).__name__})'}


# ---------- 실시간 ----------

def realtime_tab(minutes, bucket):
    L = layout()
    try:
        data = stream_monitor.realtime(db_path(), minutes=minutes, bucket_seconds=bucket)
    except Exception as error:      # noqa: BLE001
        db_error(error)
        return
    state = health()
    buckets = pd.DataFrame(data['buckets'])
    groups = list(GROUP_COLORS)
    alerts_total = int(buckets[groups].sum().sum()) if not buckets.empty else 0
    by_group = {g: int(buckets[g].sum()) for g in groups} if not buckets.empty else {}
    stages = {row['stage']: row for row in data['stages']}
    open_total = sum(row['n'] for row in data['stages'])
    near = sum(row['near'] or 0 for row in data['stages'])
    with st.container(key='kpi-srt'):
        cols = st.columns(6)
        cols[0].metric('수신 (최근 1분)', '—' if data['lines_per_sec'] is None else f"{data['lines_per_sec']:,.1f}줄/초",
                       border=True, height=L.kpi, help='서버 시각 기준. /ingest 가 기록한 수신 시각(ingested_ts)으로 셉니다.')
        lag = data['feed_lag']
        cols[1].metric('마지막 수신', ago(lag), border=True, height=L.kpi,
                       delta='피드 끊김' if lag is not None and lag >= FEED_STALE_SEC else ('수신 중' if lag is not None else None),
                       delta_color='inverse' if lag is not None and lag >= FEED_STALE_SEC else 'normal', delta_arrow='off',
                       help='서버 시각으로 5분 넘게 수신이 없으면 피드 끊김(feed_stale)으로 봅니다.')
        cols[2].metric('로그 시각 지금', full_kst(data['log_now'])[5:], border=True, height=L.kpi,
                       delta=f"{full_kst(data['log_now'])[:4]}년 로그" if data['log_now'] else None, delta_color='off', delta_arrow='off',
                       help='받은 로그 중 가장 늦은 로그 시각입니다. 블록 종료·무로그 판단은 이 시계로 잽니다.')
        cols[3].metric(f'경보 블록 (최근 {minutes}분)', num(alerts_total) if data['has_reason'] else '—', border=True, height=L.kpi,
                       delta=' · '.join(f'{g} {by_group.get(g, 0)}' for g in groups) if data['has_reason'] else 'reason 열 없음',
                       delta_color='off', delta_arrow='off', help='블록당 첫 경보 1건만 셉니다. 무로그는 종료와 동시에 경보합니다.')
        cols[4].metric('열린 블록', num(open_total), border=True, height=L.kpi,
                       delta=f'종료 기준 임박 {near:,}' if near else None, delta_color='off', delta_arrow='off',
                       help='쓰기 중 8분·삭제 완료 24분 넘게 로그가 없는 블록을 임박으로 셉니다(기준 10분·30분의 80%).')
        if state is None:
            cols[5].metric('API 상태', '—', delta='API_HEALTH_URL 미설정', delta_color='off', delta_arrow='off', border=True, height=L.kpi)
        elif state.get('error'):
            cols[5].metric('API 상태', '조회 실패', delta=state['error'], delta_color='inverse', delta_arrow='off', border=True, height=L.kpi)
        else:
            mode = state.get('mode') or '미확인'
            cols[5].metric('API 상태', f"{state.get('status') or '미확인'} · v{state.get('model_version') or '?'}",
                           delta=f'mode {mode}', delta_color='inverse' if mode == 'rules_only' else 'off', delta_arrow='off',
                           border=True, height=L.kpi,
                           help=f"규칙 {state.get('rules_version')} · 템플릿 사전 {state.get('template_dict_version')} · 임계값 {state.get('threshold')}")
    anchored = f"새 수신 없음 → 마지막 수신({short_kst(data['last_ingested'])}) 기준 · " if data['anchored_to_latest'] else ''
    with st.container(key='main-srt'):
        left, right = st.columns([2.1, 1])
        with left:
            with panel('srt-flow', f'{bucket}초 단위 수신 줄 수와 경보 블록',
                       anchored + f"서버 시각 {short_kst(data.get('start'))} ~ {short_kst(data.get('end'))} KST · 회색 면=수신 줄 · 막대=근거별 첫 경보",
                       height=L.main):
                if buckets.empty or not buckets['lines'].any():
                    empty('이 구간에 수신한 로그가 없습니다.')
                else:
                    buckets['시각'] = to_kst_axis(buckets['ts'])
                    base = alt.Chart(buckets).encode(x=alt.X('시각:T', title=None, axis=alt.Axis(format='%H:%M')))
                    area = base.mark_area(color=NORMAL, opacity=.18, line={'color': NORMAL, 'opacity': .5}).encode(
                        y=alt.Y('lines:Q', title='수신 줄 수'), tooltip=['시각:T', alt.Tooltip('lines:Q', title='줄', format=',')])
                    long = buckets.melt(id_vars='시각', value_vars=groups, var_name='근거', value_name='경보')
                    long = long[long['경보'] > 0]
                    bars = alt.Chart(long).mark_bar(opacity=.9).encode(
                        x='시각:T', y=alt.Y('sum(경보):Q', title='경보 블록', axis=alt.Axis(tickMinStep=1)),
                        color=alt.Color('근거:N', scale=alt.Scale(domain=groups, range=list(GROUP_COLORS.values())), title=None),
                        tooltip=['시각:T', '근거', '경보'])
                    chart(alt.layer(area, bars).resolve_scale(y='independent'), key='srt_flow')
        with right:
            with panel('srt-alerts', '최근 경보 블록', '근거 · 몇 번째 로그에서 잡았는지 · 새 경보가 위로', height=L.main):
                frame = pd.DataFrame(data['alerts_feed'])
                if not data['has_reason']:
                    st.warning('predictions 에 n_events·reason 열이 없어 경보 근거를 표시하지 못합니다.')
                elif frame.empty:
                    empty('이 구간에 경보가 없습니다.')
                else:
                    frame['시각'] = frame['ts'].map(short_kst)
                    frame['근거'] = frame['reason'].map(lambda r: f'{stream_monitor.reason_group(r)} · {r}')
                    table(frame[['시각', 'block_id', '근거', 'n_events', 'anomaly_prob']].rename(
                        columns={'block_id': '블록', 'n_events': 'n번째 로그', 'anomaly_prob': '확률'}), 'srt_alerts',
                        {'확률': st.column_config.ProgressColumn('확률', min_value=0, max_value=1, format='%.2f')})
    with st.container(key='sub-srt'):
        a, b, c = st.columns([1.4, 1, 1])
        with a:
            with panel('srt-logs', '최근 수신 로그', '최신 200줄 · 로그 시각과 수신 시각을 함께 표시', height=L.sub):
                frame = pd.DataFrame(data['recent_logs'])
                if frame.empty:
                    empty('수신한 로그가 없습니다.')
                else:
                    frame['수신'] = frame['ingested_ts'].map(short_kst)
                    frame['로그 시각'] = frame['ts'].map(full_kst)
                    table(frame[['수신', '로그 시각', 'block_id', 'event_id', 'line_no']].rename(
                        columns={'block_id': '블록', 'event_id': '이벤트', 'line_no': '원본 줄'}), 'srt_logs')
        with b:
            with panel('srt-stage', '열린 블록 진행 단계', '로그 시각 기준 · 진한 부분 = 종료 기준 임박', height=L.sub):
                frame = pd.DataFrame(data['stages'])
                if frame.empty:
                    empty('열린 블록이 없습니다.')
                else:
                    frame['near'] = frame['near'].fillna(0)
                    frame['여유'] = frame['n'] - frame['near']
                    long = frame.melt(id_vars='stage', value_vars=['near', '여유'], var_name='구분', value_name='블록')
                    long['구분'] = long['구분'].map({'near': '임박', '여유': '여유'})
                    chart(alt.Chart(long).mark_bar().encode(
                        y=alt.Y('stage:N', sort=list(STAGE_COLORS), title=None), x=alt.X('sum(블록):Q', title='블록'),
                        color=alt.Color('구분:N', scale=alt.Scale(domain=['임박', '여유'], range=['#e8590c', '#bac8ff']), title=None),
                        tooltip=['stage', '구분', '블록']), key='srt_stage')
        with c:
            with panel('srt-pipe', '격리·알림', f'최근 {minutes}분', height=L.sub):
                q = data['quarantine']
                if q is None:
                    st.caption('quarantine 표 없음')
                else:
                    st.markdown(f"**격리 줄** · {num(q['n'])}줄 (E_UNK {num(q['e_unk'])} · 비율 {pct(q['e_unk_rate'], 2)})")
                frame = pd.DataFrame(data['alerts'])
                if frame.empty:
                    st.caption('이 구간에 알림이 없습니다.')
                else:
                    _inner[0] = max(80, _inner[0] - 34)
                    frame['시각'] = frame['ts'].map(short_kst)
                    table(frame[['시각', 'kind', 'message']].rename(columns={'kind': '종류', 'message': '내용'}), 'srt_pipe')


# ---------- 블록 ----------

def blocks_tab():
    L = layout()
    try:
        data = stream_monitor.open_blocks(db_path())
    except Exception as error:      # noqa: BLE001
        db_error(error)
        return
    frame = pd.DataFrame(data['blocks'])
    counts = data['stage_counts']
    with st.container(key='kpi-blk'):
        cols = st.columns(6)
        cols[0].metric('열린 블록', num(data['total_open']), border=True, height=L.kpi,
                       help='목록은 경보 난 블록, 무로그 기준에 가까운 블록 순으로 최대 500개입니다.')
        for col, stage in zip(cols[1:4], STAGE_COLORS):
            col.metric(stage, num(counts.get(stage, 0)), border=True, height=L.kpi,
                       help={'쓰기 중': 'E26 3회 전. 로그 10분 없으면 이상(무로그)으로 닫힙니다.',
                             '쓰기 완료': '삭제 전. 로그 24시간 없으면 정리용으로 닫힙니다.',
                             '삭제 완료': 'E21 3회. 로그 30분 없으면 닫힙니다.'}[stage])
        cols[4].metric('경보 난 열린 블록', num(data['alerted']), border=True, height=L.kpi, help='종료 전에 규칙·모델이 경보한 블록입니다.')
        cols[5].metric('로그 시각 지금', full_kst(data['log_now'])[5:], border=True, height=L.kpi,
                       delta=f"{full_kst(data['log_now'])[:4]}년 로그" if data['log_now'] else None, delta_color='off', delta_arrow='off')
    selected, detail = None, None
    with st.container(key='main-blk'):
        left, right = st.columns([1.25, 1])
        with left:
            with panel('blk-list', '열린 블록', '행을 누르면 오른쪽에 그 블록의 로그 흐름이 나옵니다', height=L.main):
                if frame.empty:
                    empty('열린 블록이 없습니다.')
                else:
                    view = frame.assign(무로그=(frame['silent_sec'] / 60).round(1),
                                        근거=frame['alert_reason'].fillna('—'))
                    event = st.dataframe(
                        view[['block_id', 'stage', 'n_lines', '무로그', 'progress', '근거', 'alert_at']],
                        hide_index=True, width='stretch', height=_inner[0], key='blk_list',
                        on_select='rerun', selection_mode='single-row',
                        column_config={'block_id': '블록', 'stage': '단계', 'n_lines': '로그 수',
                                       '무로그': st.column_config.NumberColumn('무로그(분)', format='%.1f'),
                                       'progress': st.column_config.ProgressColumn('종료 기준까지', min_value=0, max_value=1, format='percent'),
                                       'alert_at': 'n번째 경보'})
                    rows = event.selection.rows if event and event.selection else []
                    selected = view.iloc[rows[0]]['block_id'] if rows else view.iloc[0]['block_id']
        with right:
            with panel('blk-flow', f'블록 로그 흐름 · {selected or "—"}', '로그 시각 순 · 빨간 세로선 = 경보가 난 로그', height=L.main):
                detail = stream_monitor.block_detail(db_path(), selected) if selected else None
                if not detail or not detail['lines']:
                    empty('블록을 고르면 표시합니다.')
                else:
                    lines = pd.DataFrame(detail['lines'])
                    lines['시각'] = to_kst_axis(lines['ts'])
                    lines['순서'] = range(1, len(lines) + 1)
                    order = sorted(lines['event_id'].unique(), key=lambda e: (len(e), e))
                    points = alt.Chart(lines).mark_circle(size=80, color=NORMAL, opacity=.85).encode(
                        x=alt.X('시각:T', title='로그 시각 (KST)', axis=alt.Axis(format='%H:%M')), y=alt.Y('event_id:N', sort=order, title=None),
                        tooltip=['순서', 'event_id', alt.Tooltip('시각:T', format='%Y-%m-%d %H:%M:%S')])
                    layers = [points]
                    marks = [d for d in detail['decisions'] if d.get('n_events') and d.get('is_anomaly') == 1]
                    if marks:
                        at = min(int(marks[0]['n_events']), len(lines)) - 1
                        layers.append(alt.Chart(pd.DataFrame({'시각': [lines['시각'].iloc[at]]})).mark_rule(
                            color=ANOMALY, strokeWidth=2).encode(x='시각:T'))
                    chart(alt.layer(*layers), key='blk_flow')
    with st.container(key='sub-blk'):
        a, b = st.columns([1, 1])
        with a:
            with panel('blk-lines', '선택 블록 로그 줄', '로그 시각 순', height=L.sub):
                if detail and detail['lines']:
                    lines['로그 시각'] = lines['ts'].map(full_kst)
                    lines['수신'] = lines['ingested_ts'].map(short_kst)
                    table(lines[['순서', '로그 시각', 'event_id', '수신', 'line_no']].rename(
                        columns={'event_id': '이벤트', 'line_no': '원본 줄'}), 'blk_lines')
                else:
                    empty('표시할 로그가 없습니다.')
        with b:
            note = '정답 ' + {1: '이상', 0: '정상'}.get(detail['label'], '미도착') if detail else None
            with panel('blk-dec', '선택 블록 판정 기록', note or '첫 경보 1행 + 종료 때 최종 1행', height=L.sub):
                decisions = pd.DataFrame(detail['decisions']) if detail else pd.DataFrame()
                if decisions.empty:
                    empty('아직 판정 행이 없습니다. 경보가 없고 블록이 열려 있으면 정상 진행 중입니다.')
                else:
                    decisions['시각'] = decisions['ts'].map(short_kst)
                    decisions['판정'] = decisions['is_anomaly'].map({1: '이상', 0: '정상'}).fillna('미확인')
                    table(decisions[['시각', 'reason', 'n_events', '판정', 'anomaly_prob', 'model_version']].rename(
                        columns={'reason': '근거', 'n_events': 'n번째 로그', 'anomaly_prob': '확률', 'model_version': '모델'}), 'blk_dec')


# ---------- 누적 ----------

def cumulative_tab():
    L = layout()
    try:
        data = stream_monitor.cumulative(db_path())
    except Exception as error:      # noqa: BLE001
        db_error(error)
        return
    totals, conf = data['totals'], data['confusion'] or {}
    delay = pd.DataFrame(data['delay'])
    with st.container(key='kpi-scum'):
        cols = st.columns(6)
        cols[0].metric('받은 로그', f"{num(totals['lines'])}줄", border=True, height=L.kpi,
                       delta=f"{full_kst(totals['log_first'])[:10]} ~ {full_kst(totals['log_last'])[:10]}" if totals['log_first'] else None,
                       delta_color='off', delta_arrow='off', help='로그 시각 범위(KST)입니다.')
        closed = (totals['blocks'] or 0) - (totals['open_blocks'] or 0)
        cols[1].metric('닫힌 블록', num(closed), border=True, height=L.kpi,
                       delta=f"열린 블록 {num(totals['open_blocks'])}", delta_color='off', delta_arrow='off')
        cols[2].metric('블록 F1', score(conf.get('f1')), border=True, height=L.kpi,
                       help='닫힌 블록의 최종 판정과 도착한 정답을 비교합니다. 정답이 없는 블록은 빼고, 0이나 정상으로 채우지 않습니다.')
        cols[3].metric('재현율 · 정밀도', f"{score(conf.get('recall'))} · {score(conf.get('precision'))}", border=True, height=L.kpi)
        per_1k = conf.get('false_per_1k')
        cols[4].metric('정상 1,000개당 오경보', '—' if per_1k is None else f'{per_1k:.1f}', border=True, height=L.kpi,
                       delta=None if per_1k is None else ('게이트 40 이하' if per_1k <= 40 else '게이트 40 초과'),
                       delta_color='off' if per_1k is None or per_1k <= 40 else 'inverse', delta_arrow='off',
                       help='기획안 게이트 기준: 정상 1,000개당 오경보 40건 이하.')
        median = delay['n_events'].median() if not delay.empty else None
        cols[5].metric('탐지 지연 중앙값', '—' if median is None or pd.isna(median) else f'{median:.0f}번째 로그', border=True, height=L.kpi,
                       help='블록 첫 경보가 몇 번째 로그에서 났는지(n_events)의 중앙값입니다. 정답과 무관하게 경보 블록 전체 기준입니다.')
    if not data['has_reason']:
        st.warning('predictions 에 n_events·reason 열이 없어 종료 판정·근거 집계를 할 수 없습니다.')
        return
    with st.container(key='main-scum'):
        left, right = st.columns([2.1, 1])
        with left:
            with panel('scum-hour', '로그 시각 1시간별 닫힌 블록과 이상 비율', '블록의 마지막 로그 시각 기준 · 막대=닫힌 블록 · 선=이상 비율', height=L.main):
                frame = pd.DataFrame(data['hourly'])
                if frame.empty:
                    empty('닫힌 블록이 없습니다.')
                else:
                    frame['시각'] = to_kst_axis(frame['hour']).dt.strftime('%m-%d %H시')
                    known = frame['closed'] - frame['unknown']
                    frame['rate'] = (frame['anomalies'] / known).where(known > 0)
                    base = alt.Chart(frame).encode(x=alt.X('시각:O', title=None, axis=alt.Axis(labelAngle=0)))
                    bars = base.mark_bar(color=NORMAL, opacity=.45).encode(
                        y=alt.Y('closed:Q', title='닫힌 블록'), tooltip=['시각', 'closed', 'anomalies', alt.Tooltip('rate:Q', format='.1%')])
                    line = base.mark_line(color=ANOMALY, point=True).encode(y=alt.Y('rate:Q', title='이상 비율', axis=alt.Axis(format='%')))
                    chart(alt.layer(bars, line).resolve_scale(y='independent'), key='scum_hour')
        with right:
            with panel('scum-reason', '첫 경보 근거', '규칙(즉시) · 모델(확률) · 무로그(주기 점검)', height=L.main):
                frame = pd.DataFrame(data['reasons'])
                if frame.empty:
                    empty('경보가 없습니다.')
                else:
                    total = frame['n'].sum()
                    frame['비율'] = frame['n'] / total
                    chart(alt.Chart(frame).mark_arc(innerRadius=55).encode(
                        theta='n:Q', color=alt.Color('group:N', scale=alt.Scale(domain=list(GROUP_COLORS), range=list(GROUP_COLORS.values())), title=None),
                        tooltip=['group', 'n', alt.Tooltip('비율:Q', format='.1%')]), key='scum_reason')
    with st.container(key='sub-scum'):
        a, b, c = st.columns([1.3, 1, 1])
        with a:
            with panel('scum-delay', '탐지 지연 분포', '첫 경보가 난 로그 순번(n_events) · 근거별', height=L.sub):
                if delay.empty:
                    empty('경보가 없습니다.')
                else:
                    delay['근거'] = delay['reason'].map(stream_monitor.reason_group)
                    chart(alt.Chart(delay).mark_bar().encode(
                        x=alt.X('n_events:O', title='n번째 로그', axis=alt.Axis(labelAngle=0)), y=alt.Y('count():Q', title='블록'),
                        color=alt.Color('근거:N', scale=alt.Scale(domain=list(GROUP_COLORS), range=list(GROUP_COLORS.values())), title=None)),
                        key='scum_delay')
        with b:
            with panel('scum-conf', '혼동행렬 (닫힌 블록)', f"정답 연결 {num(conf.get('matched'))}블록", height=L.sub):
                if not conf or not conf['matched']:
                    empty('정답이 연결된 닫힌 블록이 없습니다.')
                else:
                    cells = pd.DataFrame([
                        {'예측': '이상', '정답': '이상', 'n': conf['tp']}, {'예측': '이상', '정답': '정상', 'n': conf['fp']},
                        {'예측': '정상', '정답': '이상', 'n': conf['fn']}, {'예측': '정상', '정답': '정상', 'n': conf['tn']}])
                    cells['dark'] = cells['n'] >= max(cells['n'].max(), 1) * .25
                    base = alt.Chart(cells).encode(x=alt.X('정답:N', sort=['이상', '정상'], axis=alt.Axis(labelAngle=0, orient='top')),
                                                   y=alt.Y('예측:N', sort=['이상', '정상'], axis=alt.Axis(titleAngle=0, titleAlign='right')))
                    chart(base.mark_rect().encode(color=alt.Color('n:Q', scale=alt.Scale(scheme='blues', type='symlog'), legend=None))
                          + base.mark_text(fontSize=14, fontWeight='bold').encode(
                              text=alt.Text('n:Q', format=','), color=alt.condition('datum.dark', alt.value('#ffffff'), alt.value('#212529'))),
                          key='scum_conf')
        with c:
            with panel('scum-q', '격리 줄 사유', 'quarantine 표 전체 · E_UNK 는 템플릿 검토 신호', height=L.sub):
                frame = pd.DataFrame(data['quarantine'])
                if frame.empty:
                    empty('격리된 줄이 없습니다.')
                else:
                    chart(alt.Chart(frame).mark_bar(color=MUTED).encode(
                        y=alt.Y('reason:N', sort='-x', title=None), x=alt.X('n:Q', title='줄'), tooltip=['reason', 'n']), key='scum_q')
