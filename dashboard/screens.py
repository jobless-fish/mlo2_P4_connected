"""스크롤 없는 한 화면 탭 구성.

각 탭은 같은 틀을 쓴다: 위 KPI 줄(고정 높이) → 큰 그래프 줄 → 보조 줄.
줄 높이는 브라우저가 잰 창 높이와 탭 내용이 시작하는 위치로 나눠, 보통은 한 화면에 다 들어온다.
그래도 넘치는 경우(아주 작은 창·글자 확대 등)에는 내용을 잘라 숨기지 않고 페이지가 스크롤된다.
패널 안의 긴 표는 패널 안에서 스크롤된다.
"""
from __future__ import annotations

import io
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

from dashboard import live, monitor
from dashboard.charts import read_report

ANOMALY = '#d9480f'
NORMAL = '#4c6ef5'
MUTED = '#868e96'
STATE_COLORS = {'success': '#2f9e44', 'failed': '#e03131', 'running': '#1c7ed6', 'queued': '#f59f00',
                'upstream_failed': '#c2255c', 'skipped': '#adb5bd', '상태 미확인': '#868e96'}

CSS = """
<style>
/* 패널 높이는 창 높이에 맞춰 계산한다. 그래도 넘치면 잘라 숨기지 않고 페이지가 스크롤된다 (가로 스크롤만 막음). */
html, body, [data-testid="stApp"], [data-testid="stAppViewContainer"], [data-testid="stMain"] {
  overflow-x: hidden !important; }
/* 위 상태 문구는 한 줄로만: 길면 말줄임(마우스를 올리면 전체). 두 줄로 늘어나 아래 패널을 밀어내지 않게. */
.st-key-topbar [data-testid="stCaptionContainer"] p { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; margin: 0; }
header[data-testid="stHeader"], [data-testid="stToolbar"], [data-testid="stDecoration"], footer { display: none !important; }
[data-testid="stMainBlockContainer"], .block-container {
  padding: .5rem 1.1rem 0 1.1rem !important; max-width: 100% !important; }
[data-testid="stTabs"] [data-baseweb="tab-list"] { gap: .2rem; }
[data-testid="stTabs"] button[data-baseweb="tab"] { padding: .2rem .9rem; height: 34px; }
[data-testid="stTabs"] button[data-baseweb="tab"] p { font-size: .95rem; font-weight: 600; }
[data-testid="stTabs"] [data-baseweb="tab-panel"] { padding-top: .45rem; }
.panel-title { font-size: .92rem; font-weight: 700; margin: 0 !important; line-height: 1.3; }
.panel-head { overflow: hidden; margin-bottom: 0 !important; }
[data-testid="stMarkdownContainer"]:has(.panel-head), [data-testid="stMarkdown"]:has(.panel-head) { margin-bottom: 0 !important; }
[data-testid="stElementContainer"]:has(.panel-head) { flex: 0 0 auto !important; }
.panel-note { font-size: .74rem; color: #868e96; margin: 0 !important; line-height: 1.35;
  white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
[data-testid="stMetric"] { padding: .35rem .7rem !important; }
[data-testid="stMetricLabel"] p { font-size: .8rem; }
[data-testid="stMetricValue"] { font-size: 1.45rem; }
[data-testid="stAlert"] { padding: .3rem .6rem; }
[data-testid="stAlert"] p { font-size: .82rem; }
/* 스타일·창 높이 스크립트를 담은 보이지 않는 요소는 자리를 차지하지 않게 한다. */
[data-testid="stElementContainer"]:has(style), [data-testid="stElementContainer"]:has(.stHtml),
[data-testid="stElementContainer"]:has([data-testid="stHtml"]) { display: none !important; }
</style>
"""

# 창 높이를 쿠키에 적고, 크게 달라졌을 때만 한 번 다시 그린다 (패널 높이 계산용).
VIEWPORT_JS = """
<script>
(function () {
  const doc = window.parent && window.parent.document ? window.parent.document : document;
  const win = doc.defaultView || window;
  const read = (name) => {
    for (const part of doc.cookie.split('; ')) {
      const i = part.indexOf('=');
      if (part.slice(0, i) === name) { const v = parseInt(part.slice(i + 1), 10); return isNaN(v) ? null : v; }
    }
    return null;
  };
  const write = (name, v) => { doc.cookie = name + '=' + v + '; path=/; max-age=31536000; SameSite=Lax'; };
  const save = () => {
    const h = win.innerHeight;
    // 탭 내용이 실제로 시작하는 위치 (제목 줄·탭 줄 높이가 글자 크기·문구에 따라 달라서 잰다)
    const panel = doc.querySelector('[role="tabpanel"]:not([hidden])') || doc.querySelector('[data-baseweb="tab-panel"]');
    const top = panel ? Math.round(panel.getBoundingClientRect().top + win.scrollY) : null;
    let changed = false;
    const vh = read('dash_vh');
    if (vh === null || Math.abs(vh - h) > 40) { write('dash_vh', h); changed = true; }
    if (top !== null && top > 40 && top < 400) {
      const old = read('dash_top');
      if (old === null || Math.abs(old - top) > 12) { write('dash_top', top); changed = true; }
    }
    // 같은 탭에서 30초 안에 두 번 넘게 다시 읽지 않는다 (값이 계속 흔들려도 무한 새로고침 방지)
    if (changed) {
      const now = Date.now(), log = JSON.parse(win.sessionStorage.getItem('dash_reloads') || '[]').filter((t) => now - t < 30000);
      if (log.length < 2) { log.push(now); win.sessionStorage.setItem('dash_reloads', JSON.stringify(log)); win.location.reload(); }
    }
  };
  setTimeout(save, 700);
  if (!win.__dashResize) {
    win.__dashResize = true;
    let t; win.addEventListener('resize', () => { clearTimeout(t); t = setTimeout(save, 600); });
  }
})();
</script>
"""

TOP = 132        # 제목 줄 + 탭 줄 + 여백 (브라우저가 잰 값이 없을 때)
BOTTOM = 32      # 창 아래 여유 (마지막 패널 테두리가 창 끝에 붙지 않게)
GAP = 14
KPI = 108
_inner = [300]


class Layout:
    """창 높이(px)에서 KPI 줄 · 큰 그래프 줄 · 보조 줄 높이를 나눈다."""
    def __init__(self, viewport, top=None):
        viewport = max(640, min(int(viewport), 2400))
        top = TOP if not top else max(90, min(int(top) + 8, 400))   # 탭 내용 시작 + 탭 패널 안쪽 여백
        rest = viewport - top - BOTTOM - KPI - 2 * GAP
        self.viewport, self.kpi, self.top = viewport, KPI, top
        self.main = int(rest * .56)
        self.sub = rest - self.main
        self.full = viewport - top - BOTTOM


def _cookie(name):
    try:
        return int(st.context.cookies.get(name, 0))
    except (TypeError, ValueError, AttributeError):
        return 0


def layout():
    return Layout(_cookie('dash_vh') or 960, _cookie('dash_top') or None)


# ---------- 공통 조각 ----------

def css():
    st.markdown(CSS, unsafe_allow_html=True)
    st.html(VIEWPORT_JS, unsafe_allow_javascript=True, width=1)


def panel(key, title, note=None, height=300):
    _inner[0] = max(80, height - (70 if note else 54))
    box = st.container(border=True, key=f'panel-{key}', height=height, gap='xxsmall')
    with box:
        st.markdown(f"<div class='panel-head' style='height:{38 if note else 22}px'><div class='panel-title'>{title}</div>"
                    + (f"<div class='panel-note'>{note}</div>" if note else '') + '</div>', unsafe_allow_html=True)
    return box


def empty(text):
    st.info(text, icon=':material/info:')


def pct(value, digits=1):
    return '—' if value is None or pd.isna(value) else f'{value:.{digits}%}'


def num(value):
    return '—' if value is None or pd.isna(value) else f'{int(value):,}'


def score(value):
    return '—' if value is None or pd.isna(value) else f'{value:.3f}'


def kst(value):
    shown = live.display_time(value)
    return shown[5:16].replace('T', ' ') if shown and '미확인' not in shown else (shown or '—')


def ago(seconds):
    if seconds is None:
        return '—'
    if seconds < 90:
        return f'{seconds}초 전'
    if seconds < 5400:
        return f'{seconds // 60}분 전'
    if seconds < 172800:
        return f'{seconds // 3600}시간 전'
    return f'{seconds // 86400}일 전'


def chart(spec, key=None):
    st.altair_chart(spec.properties(height=_inner[0] - 34).configure_view(strokeWidth=0)
                    .configure_axis(labelFontSize=11, titleFontSize=11, grid=True, gridOpacity=.35)
                    .configure_legend(orient='top', labelFontSize=11, titleFontSize=11),
                    width='stretch', key=key)


def table(frame, key, column_config=None):
    st.dataframe(frame, hide_index=True, width='stretch', height=_inner[0], key=key,
                 column_config=column_config)


def db_path():
    return os.getenv('OPS_DB') or os.getenv('DB_PATH') or 'db/ops.db'


def thresholds():
    try:
        alert, rollback = float(os.getenv('ALERT_RATE') or '0.04'), float(os.getenv('ROLLBACK_RATE') or '0.15')
        if 0 <= alert < rollback <= 1:
            return alert, rollback
    except ValueError:
        pass
    return None, None


def db_error(error):
    if isinstance(error, FileNotFoundError):
        empty('운영 DB 파일이 아직 없습니다. 판정이 시작되면 표시됩니다.')
    else:
        st.error(f'운영 DB 조회 실패 ({type(error).__name__}). DB 파일·표·공유 경로를 확인해 주세요.')


# ---------- 실시간 ----------

def realtime_tab(minutes, bucket):
    L = layout()
    try:
        data = monitor.realtime(db_path(), minutes=minutes, bucket_seconds=bucket)
    except Exception as error:      # noqa: BLE001 - 화면에는 종류만 표시
        db_error(error)
        return
    alert_rate, rollback_rate = thresholds()
    buckets = pd.DataFrame(data['buckets'])
    if not buckets.empty:
        buckets['시각'] = pd.to_datetime(buckets['ts'], utc=True).dt.tz_convert('Asia/Seoul').dt.tz_localize(None)
    recent = buckets.tail(max(1, 300 // bucket)) if not buckets.empty else buckets
    before = buckets.iloc[-2 * len(recent):-len(recent)] if len(buckets) >= 2 * len(recent) else buckets.iloc[0:0]

    def window_rate(frame):
        known = frame['known'].sum() if not frame.empty else 0
        return frame['anomalies'].fillna(0).sum() / known if known else None

    per_min = lambda frame: frame['total'].sum() / (len(frame) * bucket / 60) if len(frame) else None
    with st.container(key='kpi-rt'):
        cols = st.columns(5)
        now_rate, prev_rate = window_rate(recent), window_rate(before)
        cols[0].metric('처리량 (최근 5분)', '—' if per_min(recent) is None else f'{per_min(recent):,.1f}건/분',
                       delta=None if per_min(before) is None or per_min(recent) is None else f'{per_min(recent) - per_min(before):+,.1f}', border=True, height=L.kpi)
        cols[1].metric('이상 판정률 (최근 5분)', pct(now_rate),
                       delta=None if now_rate is None or prev_rate is None else f'{(now_rate - prev_rate) * 100:+.1f}%p',
                       delta_color='inverse',
                       border=True, height=L.kpi, help=f'경보 기준 {pct(alert_rate)} · 롤백 기준 {pct(rollback_rate)}')
        stale = data.get('seconds_since_latest')
        cols[2].metric('마지막 판정', ago(stale), delta='유입 멈춤' if stale and stale > 600 else None,
                       delta_color='inverse', delta_arrow='off', border=True, height=L.kpi,
                       help='마지막 판정 이후 경과 시간입니다. 10분 넘게 새 판정이 없으면 표시합니다.')
        cols[3].metric(f'알림 (최근 {minutes}분)', num(len(data['alerts'])) if not data['alert_error'] else '—',
                       border=True, height=L.kpi, help=data['alert_error'])
        cols[4].metric('판정 모델 버전', f"v{data['latest_model']}" if data.get('latest_model') else '—', border=True, height=L.kpi,
                       help='가장 최근 판정에 기록된 모델 버전입니다. MLflow champion 과 다를 수 있습니다.')
    anchored = f"새 판정 없음 → 마지막 판정({kst(data['latest'])}) 기준 · " if data['anchored_to_latest'] else ''
    with st.container(key='main-rt'):
        left, right = st.columns([2.1, 1])
        with left:
            with panel('rt-flow', f'{bucket}초 단위 판정 수와 이상 판정률',
                       anchored + f"{kst(data.get('start'))} ~ {kst(data.get('end'))} KST · 막대=판정 수 · 선=이상 판정률 · 점선=경보·롤백 기준", height=L.main):
                if buckets.empty or not buckets['total'].any():
                    empty('이 구간에 판정이 없습니다.')
                else:
                    base = alt.Chart(buckets).encode(x=alt.X('시각:T', title=None, axis=alt.Axis(format='%H:%M')))
                    bars = base.mark_bar(color=NORMAL, opacity=.35).encode(
                        y=alt.Y('total:Q', title='판정 수'), tooltip=['시각:T', 'total:Q', 'anomalies:Q', alt.Tooltip('rate:Q', format='.1%')])
                    line = base.mark_line(color=ANOMALY, point=alt.OverlayMarkDef(size=18)).encode(
                        y=alt.Y('rate:Q', title='이상 판정률', axis=alt.Axis(format='%'), scale=alt.Scale(domain=[0, max(.2, (rollback_rate or 0) * 1.3)])))
                    layers = [line]
                    for value, dash in ((alert_rate, [4, 3]), (rollback_rate, [1, 2])):
                        if value is not None:
                            layers.append(alt.Chart(pd.DataFrame({'y': [value]})).mark_rule(color=ANOMALY, strokeDash=dash, opacity=.7)
                                          .encode(y='y:Q'))
                    chart(alt.layer(bars, alt.layer(*layers)).resolve_scale(y='independent'), key='rt_flow')
        with right:
            with panel('rt-anoms', '최근 이상 판정', '새 판정이 위로 · 최대 50건', height=L.main):
                frame = pd.DataFrame(data['anomalies'])
                if frame.empty:
                    empty('이 구간에 이상 판정이 없습니다.')
                else:
                    frame['시각'] = frame['ts'].map(kst)
                    table(frame[['시각', 'block_id', 'anomaly_prob', 'model_version']].rename(
                        columns={'block_id': '블록', 'anomaly_prob': '확률', 'model_version': '모델'}), 'rt_anoms',
                        {'확률': st.column_config.ProgressColumn('확률', min_value=0, max_value=1, format='%.2f')})
    with st.container(key='sub-rt'):
        a, b, c = st.columns([1.15, 1.15, 1])
        with a:
            with panel('rt-prob', '이상 확률 분포', f'최근 {minutes}분 판정 · 최대 5,000건', height=L.sub):
                probs = pd.DataFrame({'확률': data.get('probabilities') or []})
                if probs.empty:
                    empty('표시할 확률 값이 없습니다.')
                else:
                    chart(alt.Chart(probs).mark_bar(color=NORMAL).encode(
                        x=alt.X('확률:Q', bin=alt.Bin(extent=[0, 1], step=.05), title='이상 확률'),
                        y=alt.Y('count():Q', title='건수', scale=alt.Scale(type='symlog'))), key='rt_prob')
        with b:
            with panel('rt-alerts', '최근 알림', data['alert_error'] or f'최근 {minutes}분 · 새 알림이 위로', height=L.sub):
                frame = pd.DataFrame(data['alerts'])
                if data['alert_error']:
                    st.warning('alerts 표가 없어 알림을 조회하지 못했습니다.')
                elif frame.empty:
                    empty('이 구간에 알림이 없습니다.')
                else:
                    frame['시각'] = frame['ts'].map(kst)
                    table(frame[['시각', 'kind', 'message']].rename(columns={'kind': '종류', 'message': '내용'}), 'rt_alerts')
        with c:
            with panel('rt-state', '유입 상태', '재생 상태·정답 도착', height=L.sub):
                replay = live.read_replay_state()
                st.markdown(f"**재생** · {replay or '재생 상태 파일 없음'}")
                st.markdown(f"**정답 도착 (이 구간)** · {num(data.get('labels_in_window'))}건")
                st.markdown(f"**누적 판정 행** · {num(data.get('total_rows'))}행")
                if data['invalid_timestamps']:
                    st.warning(f"시각 형식 미확인 {data['invalid_timestamps']:,}행은 시간 집계에서 뺐습니다.")


# ---------- 누적 ----------

def cumulative_tab():
    L = layout()
    try:
        data, computed, running = monitor.cumulative_cached(db_path())
    except Exception as error:      # noqa: BLE001
        db_error(error)
        return
    if data is None:
        # 처음 한 번은 판정 전체를 집계하느라 시간이 걸린다. 빈 화면 대신 안내를 보여 주고 끝나면 자동으로 채운다
        with st.container(key='full-cum-wait'):
            st.info('누적 집계 중입니다. 판정이 많으면 처음 한 번은 수십 초 걸릴 수 있어요. 끝나면 이 화면이 자동으로 채워집니다.',
                    icon=':material/hourglass_top:')
        for _ in range(60):                       # 다 되면 바로 다시 그린다 (자동 갱신 15초를 기다리지 않게)
            time.sleep(1)
            if monitor.cumulative_cached(db_path())[0] is not None:
                st.rerun()
        return
    if data.get('error'):
        db_error(RuntimeError(data['error']))
        return
    asof = (f" · 집계 {kst(datetime.fromtimestamp(computed, timezone.utc).isoformat())[6:]} 기준"
            + (' (새 판정 다시 집계 중)' if running else '')) if computed else ''
    t, conf, labels = data['totals'], data['confusion'], data['labels']
    with st.container(key='kpi-cum'):
        cols = st.columns(6)
        series = pd.DataFrame(data['by_date'])
        cols[0].metric('누적 판정', num(t['total']), border=True, height=L.kpi,
                       help=f"블록 {num(t['blocks'])}개 · {kst(t['first_ts'])} ~ {kst(t['last_ts'])} KST")
        cols[1].metric('누적 이상 판정', num(t['anomalies']), border=True, height=L.kpi,
                       delta=f"{pct(t['anomalies'] / t['known'] if t['known'] else None)} 판정 중", delta_color='off', delta_arrow='off')
        cols[2].metric('정답 연결 블록', num(conf['matched']) if conf else '—', border=True, height=L.kpi,
                       help='블록별 마지막 판정과 마지막 정답을 연결한 수입니다.' if conf else 'labels 표가 없습니다.')
        for col, key, name in ((cols[3], 'precision', '정밀도'), (cols[4], 'recall', '재현율'), (cols[5], 'f1', 'F1')):
            col.metric(f'{name} (정답 기준)', score(conf[key]) if conf else '—', border=True, height=L.kpi,
                       help='정답이 도착한 블록만 계산합니다. 양성이 없어 계산할 수 없으면 — 로 둡니다.')
    with st.container(key='main-cum'):
        left, right = st.columns([2.1, 1])
        with left:
            with panel('cum-date', '날짜별 판정 수와 이상 판정률', '판정 시각의 KST 날짜 기준 · 표 전체 집계' + asof, height=L.main):
                frame = pd.DataFrame(data['by_date'])
                if frame.empty:
                    empty('누적 판정이 없습니다.')
                else:
                    frame['rate'] = frame.apply(lambda r: r['anomalies'] / r['known'] if r['known'] else None, axis=1)
                    base = alt.Chart(frame).encode(x=alt.X('date:O', title=None, axis=alt.Axis(labelAngle=0)))
                    bars = base.mark_bar(color=NORMAL, opacity=.45).encode(y=alt.Y('total:Q', title='판정 수'),
                                                                          tooltip=['date', 'total', 'anomalies', alt.Tooltip('rate:Q', format='.1%')])
                    line = base.mark_line(color=ANOMALY, point=True).encode(y=alt.Y('rate:Q', title='이상 판정률', axis=alt.Axis(format='%')))
                    chart(alt.layer(bars, line).resolve_scale(y='independent'), key='cum_date')
        with right:
            with panel('cum-conf', '혼동행렬 (정답 도착 블록)',
                       f"연결 {num(conf['matched'])}블록 · 정답 {num(labels['blocks'])}블록" if conf else 'labels 표 없음', height=L.main):
                if not conf or not conf['matched']:
                    empty('판정과 연결된 정답이 아직 없습니다.')
                else:
                    cells = pd.DataFrame([
                        {'예측': '이상', '정답': '이상', 'n': conf['tp']}, {'예측': '이상', '정답': '정상', 'n': conf['fp']},
                        {'예측': '정상', '정답': '이상', 'n': conf['fn']}, {'예측': '정상', '정답': '정상', 'n': conf['tn']}])
                    top = max(cells['n'].max(), 1)
                    cells['dark'] = cells['n'] >= top * 0.25
                    base = alt.Chart(cells).encode(x=alt.X('정답:N', sort=['이상', '정상'], axis=alt.Axis(labelAngle=0, orient='top')),
                                                   y=alt.Y('예측:N', sort=['이상', '정상'], axis=alt.Axis(titleAngle=0, titleAlign='right')))
                    chart(base.mark_rect().encode(color=alt.Color('n:Q', scale=alt.Scale(scheme='blues', type='symlog'), legend=None))
                          + base.mark_text(fontSize=15, fontWeight='bold').encode(text=alt.Text('n:Q', format=','),
                          color=alt.condition('datum.dark', alt.value('#ffffff'), alt.value('#212529'))), key='cum_conf')
    with st.container(key='sub-cum'):
        a, b, c = st.columns([1.3, 1.1, .9])
        with a:
            unit = data.get('unit') or '배치'
            with panel('cum-day', f'{unit}별 예측 이상률 vs 실제 이상률', f'실제 = 그 {unit}에 도착한 정답 중 이상 비율'
                       + (' · 12/22 이전 일차 DB' if unit == '일차' else ''), height=L.sub):
                frame = pd.DataFrame(data['by_batch'])
                if frame.empty:
                    empty('일차가 기록된 판정이 없습니다.')
                else:
                    frame['예측 이상률'] = frame.apply(lambda r: r['anomalies'] / r['known'] if r['known'] else None, axis=1)
                    frame['실제 이상률'] = frame.apply(lambda r: r['positives'] / r['labelled'] if r['labelled'] else None, axis=1)
                    long = frame.melt(id_vars='batch', value_vars=['예측 이상률', '실제 이상률'], var_name='항목', value_name='비율').dropna()
                    chart(alt.Chart(long).mark_line(point=True).encode(
                        x=alt.X('batch:O', title=unit, axis=alt.Axis(labelAngle=0)), y=alt.Y('비율:Q', axis=alt.Axis(format='%'), title=None),
                        color=alt.Color('항목:N', scale=alt.Scale(domain=['예측 이상률', '실제 이상률'], range=[ANOMALY, '#212529']), title=None,
                                        legend=alt.Legend(orient='top')),
                        tooltip=[alt.Tooltip('batch:O', title=unit), '항목', alt.Tooltip('비율:Q', format='.2%')]), key='cum_day')
        with b:
            with panel('cum-model', '모델 버전별 판정', '버전이 처음 쓰인 순서', height=L.sub):
                frame = pd.DataFrame(data['by_model'])
                if frame.empty:
                    empty('판정 기록이 없습니다.')
                else:
                    frame['이상 판정률'] = frame.apply(lambda r: r['anomalies'] / r['known'] if r['known'] else None, axis=1)
                    frame['기간'] = frame['first_ts'].map(kst) + ' ~ ' + frame['last_ts'].map(kst)
                    table(frame[['model_version', 'total', '이상 판정률', '기간']].rename(
                        columns={'model_version': '버전', 'total': '판정 수'}), 'cum_model',
                        {'이상 판정률': st.column_config.NumberColumn(format='percent')})
        with c:
            with panel('cum-alerts', '알림 종류별 누적', data['alert_error'] or 'alerts 표 전체', height=L.sub):
                frame = pd.DataFrame(data['alerts_by_kind'])
                if frame.empty:
                    empty('누적 알림이 없습니다.' if not data['alert_error'] else 'alerts 표가 없습니다.')
                else:
                    chart(alt.Chart(frame).mark_bar(color=ANOMALY).encode(
                        y=alt.Y('kind:N', sort='-x', title=None), x=alt.X('n:Q', title='건수')), key='cum_alerts')


# ---------- 모델 ----------

def fit_width(png, height):
    """패널 높이에 맞춰 이미지 폭(px)을 정한다. 이미지가 패널 밖으로 넘쳐 스크롤되지 않게 한다."""
    from PIL import Image
    with Image.open(io.BytesIO(png)) as image:
        width, tall = image.size
    return max(80, int(max(80, height) * width / max(tall, 1)))


@st.cache_data(ttl=60, max_entries=20, show_spinner=False)
def evaluation_files(uri, run_id):
    return live.read_evaluation_artifacts(uri, run_id)


def is_stream_model(row):
    if row is None:
        return False
    value = row.get('pipeline')
    return isinstance(value, str) and value == 'stream'


def unified_scores(row):
    """로그 단위 모델은 블록 재생 지표(block_*)를, 기존 모델은 기존 지표를 같은 칸에 놓는다. 없는 값은 None."""
    if row is None:
        return {'정밀도': None, '재현율': None, 'F1': None, 'PR-AUC': None}
    if is_stream_model(row):
        return {'정밀도': row.get('block_precision'), '재현율': row.get('block_recall'), 'F1': row.get('block_f1'), 'PR-AUC': None}
    return {'정밀도': row.get('precision'), '재현율': row.get('recall'), 'F1': row.get('f1'), 'PR-AUC': row.get('pr_auc')}


def model_tab(health=None):
    """health 가 주어지면(로그 단위 화면) 마지막 칸에 API 서비스 버전을 champion 과 대조해 보인다.
    champion 이 로그 단위 모델(태그 pipeline=stream)이면 KPI 를 블록 F1·오경보·탐지 지연으로 바꾼다."""
    L = layout()
    uri = os.getenv('MLFLOW_TRACKING_URI', 'http://localhost:5000')
    try:
        rows, truncated = live.read_models(uri)
    except Exception as error:      # noqa: BLE001
        st.error(f'MLflow 조회 실패 ({type(error).__name__}). 서버 주소와 실행 상태를 확인해 주세요.')
        return
    if not rows:
        empty('MLflow 연결은 됐지만 등록된 hdfs-anomaly 버전이 없습니다.')
        return
    regular = [row for row in rows if not str(row.get('purpose') or '').startswith('EXAMPLE')] or rows
    by_alias = {alias: row for row in regular for alias in str(row.get('alias') or '').split(', ') if alias}
    champion = by_alias.get('champion') or {}
    stream = is_stream_model(champion)
    with st.container(key='kpi-model'):
        cols = st.columns(5)
        for col, alias, name in ((cols[0], 'champion', '운영 모델 (champion)'), (cols[1], 'previous', '직전 모델 (previous)')):
            row = by_alias.get(alias)
            kind = '로그 단위' if is_stream_model(row) else '블록 단위'
            col.metric(name, f"v{row['model_version']}" if row else '—', border=True, height=L.kpi,
                       delta=f"{kind} · F1 {score(unified_scores(row)['F1'])}" if row else None, delta_color='off', delta_arrow='off',
                       help=(row.get('version_reason') or row.get('reason')) if row else '별칭이 없습니다.')
        if stream:
            per_1k = champion.get('false_alerts_per_1k_normal')
            cols[2].metric('정상 1,000개당 오경보', '—' if per_1k is None else f'{per_1k:.1f}', border=True, height=L.kpi,
                           delta=None if per_1k is None else ('게이트 40 이하' if per_1k <= 40 else '게이트 40 초과'),
                           delta_color='off' if per_1k is None or per_1k <= 40 else 'inverse', delta_arrow='off',
                           help='① 검증 블록을 로그 단위로 재생해 잰 값입니다(MLflow false_alerts_per_1k_normal).')
            delay, seconds = champion.get('detect_delay_logs_p50'), champion.get('detect_delay_sec_p50')
            cols[3].metric('탐지 지연 중앙값', '—' if delay is None else f'{delay:.0f}번째 로그', border=True, height=L.kpi,
                           delta=None if seconds is None else f'{seconds:,.0f}초', delta_color='off', delta_arrow='off',
                           help='이상 블록을 처음 경보한 로그 순번·경과 시간의 중앙값입니다.')
        else:
            cols[2].metric('champion 재현율', score(champion.get('recall')), border=True, height=L.kpi)
            cols[3].metric('champion 1,000건당 이상 판정', '—' if champion.get('alerts_per_1k') is None else f"{champion['alerts_per_1k']:.1f}",
                           border=True, height=L.kpi, help='경보 예산 기준과 비교해 보세요.')
        if health is None:
            cols[4].metric('등록 버전 수', num(len(regular)), border=True, height=L.kpi,
                           help='일반 버전은 최대 100개까지 조회합니다.' if truncated else None)
        else:
            served = health.get('model_version') if isinstance(health, dict) else None
            same = None if served is None or not champion else str(served) == str(champion.get('model_version'))
            cols[4].metric('API 서비스 버전 (/health)', f'v{served}' if served is not None else '—', border=True, height=L.kpi,
                           delta={True: 'champion 과 같음', False: 'champion 과 다름', None: '대조 불가'}[same],
                           delta_color={True: 'normal', False: 'inverse', None: 'off'}[same], delta_arrow='off',
                           help=health.get('error') if isinstance(health, dict) and health.get('error') else
                           ' · '.join(f'{k} {health.get(k)}' for k in ('rules_version', 'template_dict_version', 'threshold', 'mode')))
    frame = pd.DataFrame(regular)
    frame['방식'] = frame.apply(lambda r: '로그' if is_stream_model(r) else '블록', axis=1)
    frame['버전'] = 'v' + frame['model_version'].astype(str) + frame['방식'].map({'로그': ' (로그)', '블록': ''})
    with st.container(key='main-model'):
        left, right = st.columns([1.6, 1])
        with left:
            with panel('model-scores', '버전별 검증 성능', '로그 단위 모델은 블록 재생 지표(block_*) · 없는 지표는 비워 둠', height=L.main):
                names = ['정밀도', '재현율', 'F1', 'PR-AUC']
                long = pd.DataFrame([{'버전': r['버전'], '지표': k, '값': v}
                                     for _, r in frame.iterrows() for k, v in unified_scores(r).items()])
                long['값'] = pd.to_numeric(long['값'], errors='coerce')
                long = long[long['값'].between(0, 1)]
                if long.empty:
                    empty('검증 지표가 없습니다.')
                else:
                    chart(alt.Chart(long).mark_bar().encode(
                        x=alt.X('버전:N', title=None, sort=list(frame['버전']), axis=alt.Axis(labelAngle=0)),
                        xOffset=alt.XOffset('지표:N', sort=names),
                        y=alt.Y('값:Q', scale=alt.Scale(domain=[0, 1]), title=None),
                        color=alt.Color('지표:N', title=None, sort=names, legend=alt.Legend(orient='top')),
                        tooltip=['버전', '지표', alt.Tooltip('값:Q', format='.3f')]), key='model_scores')
        with right:
            with panel('model-eval', '평가 자료', '선택한 버전의 MLflow evaluation/', height=L.main):
                evaluation_panel(uri, regular, by_alias)
    with st.container(key='sub-model'):
        with panel('model-table', '버전 목록', '별칭·방식·게이트 결과·사유', height=L.sub):
            frame['F1'] = frame.apply(lambda r: unified_scores(r)['F1'], axis=1)
            frame['재현율'] = frame.apply(lambda r: unified_scores(r)['재현율'], axis=1)
            cols = [c for c in ['버전', 'alias', '방식', 'gate_result', 'F1', '재현율', 'false_alerts_per_1k_normal',
                                'detect_delay_logs_p50', 'alerts_per_1k', 'reason', 'template_dict_version', 'ts'] if c in frame]
            if 'ts' in frame:
                frame['ts'] = frame['ts'].map(kst)
            table(frame[cols].rename(columns={'alias': '별칭', 'gate_result': '게이트', 'alerts_per_1k': '1k당 판정',
                                              'false_alerts_per_1k_normal': '정상 1k당 오경보', 'detect_delay_logs_p50': '지연(로그)',
                                              'reason': '사유', 'template_dict_version': '템플릿 사전', 'ts': '갱신(KST)'}), 'model_table',
                  {'F1': st.column_config.NumberColumn('F1', format='%.3f'), '재현율': st.column_config.NumberColumn('재현율', format='%.3f')})


def _csv(files, name):
    return pd.read_csv(io.BytesIO(files[name]), encoding='utf-8-sig')


def evaluation_panel(uri, regular, by_alias):
    options = {row['model_version']: row for row in regular}
    default = by_alias.get('champion', regular[0])['model_version']
    version = st.selectbox('버전', list(options), index=list(options).index(default), label_visibility='collapsed',
                           format_func=lambda key: f"v{key} · {options[key]['alias'] or '별칭 없음'}"
                           + (' · 로그 단위' if is_stream_model(options[key]) else ''), key='eval_version')
    run_id = options[version].get('run_id')
    if not run_id:
        empty('연결된 MLflow 실행이 없습니다.')
        return
    try:
        files = evaluation_files(uri, run_id)
    except Exception as error:      # noqa: BLE001
        st.error(f'평가 자료 조회 실패 ({type(error).__name__}).')
        files = {}
    views = [name for name, present in (
        ('혼동행렬', (files.get('confusion_matrix.png') or b'').startswith(b'\x89PNG\r\n\x1a\n')),
        ('임계값 비교', 'thresholds.csv' in files),
        ('Type별 탐지', 'types.csv' in files or 'recall_by_anomaly_type.csv' in files),
        ('특징 중요도', 'feature_importance.csv' in files),
        ('오탐·미탐 사례', 'error_cases.csv' in files)) if present]
    if not views:
        empty('혼동행렬·임계값 비교·Type별 탐지·특징 중요도 자료가 없습니다.')
        return
    shown = st.segmented_control('평가 자료', views, default=views[0], key=f'eval_view_{run_id}',
                                 label_visibility='collapsed') or views[0]
    _inner[0] = max(80, _inner[0] - 100)   # 버전 선택·자료 선택 줄 높이
    try:
        if shown == '혼동행렬':
            st.image(files['confusion_matrix.png'], width=fit_width(files['confusion_matrix.png'], _inner[0] - 8))
        elif shown == '임계값 비교':
            frame = _csv(files, 'thresholds.csv')
            frame = frame[pd.to_numeric(frame['threshold'], errors='coerce').notna()]
            if 'config' in frame and frame['config'].nunique() > 1:
                frame = frame[frame['config'] == frame['config'].iloc[0]]
            base = alt.Chart(frame).encode(x=alt.X('threshold:Q', title='임계값'))
            alarms = base.mark_line(point=True, color=ANOMALY).encode(
                y=alt.Y('false_alerts_per_1k_normal:Q', title='정상 1k당 오경보'),
                tooltip=['threshold', alt.Tooltip('false_alerts_per_1k_normal:Q', format='.1f'),
                         alt.Tooltip('block_f1:Q', format='.3f')])
            budget = alt.Chart(pd.DataFrame({'y': [40]})).mark_rule(color=ANOMALY, strokeDash=[4, 3]).encode(y='y:Q')
            f1 = base.mark_line(point=True, color=NORMAL).encode(
                y=alt.Y('block_f1:Q', title='블록 F1 (파랑)', scale=alt.Scale(domain=[0, 1])))
            chart(alt.layer(alt.layer(alarms, budget), f1).resolve_scale(y='independent'), key='model_eval_thr')
        elif shown == 'Type별 탐지':
            if 'types.csv' in files:
                frame = _csv(files, 'types.csv')
                frame = frame.rename(columns={frame.columns[0]: '항목'}) if 'type' not in frame else frame.rename(columns={'type': '항목'})
                frame['항목'] = 'Type ' + frame['항목'].astype(str)
                values = frame.set_index('항목')['recall']
            else:
                values = pd.read_csv(io.BytesIO(files['recall_by_anomaly_type.csv']), index_col=0).iloc[:, 0]
                values.index.name = '항목'
            top = pd.to_numeric(values, errors='coerce').dropna().head(12).rename('재현율').reset_index()
            chart(alt.Chart(top).mark_bar(color=NORMAL).encode(
                y=alt.Y('항목:N', sort='-x', title=None), x=alt.X('재현율:Q', scale=alt.Scale(domain=[0, 1]), axis=alt.Axis(tickCount=5)),
                tooltip=['항목', alt.Tooltip('재현율:Q', format='.3f')]), key='model_eval_type')
        elif shown == '특징 중요도':
            values = pd.read_csv(io.BytesIO(files['feature_importance.csv']), index_col=0)
            values = pd.to_numeric(values['importance'] if 'importance' in values else values.iloc[:, 0], errors='coerce').dropna()
            top = values.sort_values(ascending=False).head(12).rename('중요도').rename_axis('항목').reset_index()
            chart(alt.Chart(top).mark_bar(color=NORMAL).encode(
                y=alt.Y('항목:N', sort='-x', title=None), x=alt.X('중요도:Q', axis=alt.Axis(tickCount=5)),
                tooltip=['항목', alt.Tooltip('중요도:Q', format='.3f')]), key='model_eval_fi')
        else:
            frame = _csv(files, 'error_cases.csv')
            cols = [c for c in ('kind', 'block_id', 'type', 'decision', 'decision_n_events', 'close_reason', 'cause') if c in frame]
            table(frame[cols].rename(columns={'kind': '종류', 'block_id': '블록', 'type': 'Type', 'decision': '판정',
                                              'decision_n_events': 'n번째', 'close_reason': '종료', 'cause': '원인 추정'}), 'model_eval_cases')
    except (ValueError, KeyError, IndexError) as error:
        st.error(f'평가 자료 형식을 읽지 못했습니다 ({type(error).__name__}).')


# ---------- 자동화 ----------

def automation_tab():
    L = layout()
    url = os.getenv('AIRFLOW_API_URL', '')
    runs, run_error = [], None
    if url:
        try:
            runs = live.read_dag_runs(url, os.getenv('AIRFLOW_API_USER', ''), os.getenv('AIRFLOW_API_PASSWORD', ''))
        except Exception as error:      # noqa: BLE001
            run_error = f'Airflow API 조회 실패 ({type(error).__name__})'
    frame = pd.DataFrame(runs)
    with st.container(key='kpi-auto'):
        dags = live.dag_ids()
        cols = st.columns(len(dags))
        for col, dag in zip(cols, dags):
            latest = frame[frame['dag_id'] == dag].head(1) if not frame.empty else frame
            state = latest.iloc[0]['state'] if not latest.empty else None
            col.metric(dag, state or '—', border=True, height=L.kpi,
                       delta=kst(latest.iloc[0]['ts']) if not latest.empty else ('API 미설정' if not url else run_error and '조회 실패'),
                       delta_color='off', delta_arrow='off')
    with st.container(key='main-auto'):
        left, right = st.columns([2.1, 1])
        with left:
            with panel('auto-runs', 'DAG 실행 흐름', 'DAG별 최근 20회 · 점 색 = 결과', height=L.main):
                if not url:
                    empty('Airflow API 주소(AIRFLOW_API_URL)가 설정되지 않았습니다.')
                elif run_error:
                    st.error(run_error + '. 실행 상태·계정·DAG 등록 여부를 확인해 주세요.')
                elif frame.empty:
                    empty('DAG 실행 기록이 없습니다.')
                else:
                    plot = frame.assign(state=frame['state'].fillna('상태 미확인'),
                                        시각=pd.to_datetime(frame['ts'], errors='coerce', utc=True).dt.tz_convert('Asia/Seoul').dt.tz_localize(None))
                    chart(alt.Chart(plot.dropna(subset=['시각'])).mark_circle(size=90, opacity=.85).encode(
                        x=alt.X('시각:T', title=None), y=alt.Y('dag_id:N', title=None, sort=dags),
                        color=alt.Color('state:N', title=None, scale=alt.Scale(domain=list(STATE_COLORS), range=list(STATE_COLORS.values()))),
                        tooltip=['dag_id', 'state', 'run_id', 'ts']), key='auto_runs')
        with right:
            with panel('auto-alerts', '알림 종류별 누적', 'alerts 표 전체', height=L.main):
                try:
                    counts = monitor.alert_counts(db_path())       # 누적 탭의 전체 집계를 부르지 않는 가벼운 조회
                    kinds = None if counts is None else pd.DataFrame(counts)
                    if counts is None:
                        empty('alerts 표가 없습니다.')
                except Exception as error:      # noqa: BLE001
                    db_error(error)
                    kinds = None
                if kinds is not None:
                    if kinds.empty:
                        empty('알림 기록이 없습니다.')
                    else:
                        chart(alt.Chart(kinds).mark_bar(color=ANOMALY).encode(
                            y=alt.Y('kind:N', sort='-x', title=None), x=alt.X('n:Q', title='건수')), key='auto_kinds')
    with st.container(key='sub-auto'):
        a, b, c = st.columns([1, 1.15, 1.15])
        with a:
            with panel('auto-table', '최근 DAG 실행', '최신순', height=L.sub):
                if frame.empty:
                    empty('표시할 실행이 없습니다.')
                else:
                    shown = frame.assign(ts=frame['ts'].map(kst)).sort_values('ts', ascending=False)
                    table(shown[['dag_id', 'state', 'ts', 'run_id']].rename(columns={'ts': '시각(KST)'}), 'auto_table')
        with b:
            with panel('auto-retrain', '재학습 기록', 'retrain_runs · 드리프트 → 재학습 → 결정 · 최신 50건', height=L.sub):
                try:
                    total, rows = live.read_optional(db_path(), 'retrain_runs', 50)
                    runs_view = pd.DataFrame(rows)
                    if total is None:
                        empty('재학습 기록 표(retrain_runs)가 아직 없습니다.')
                    elif runs_view.empty:
                        empty('재학습 기록이 없습니다.')
                    else:
                        runs_view['시각'] = runs_view['checked_at'].map(kst)
                        runs_view['API 확인'] = runs_view['api_ok'].map(lambda v: '확인' if v in (1, True) else ('불일치' if v in (0, False) else '알 수 없음'))
                        table(runs_view[['시각', 'reason', 'batch', 'candidate', 'decision', 'champion', 'api_version', 'API 확인']].rename(columns={
                            'reason': '이유', 'batch': '배치', 'candidate': '후보', 'decision': '결정', 'champion': 'champion', 'api_version': 'API 버전'}),
                            'auto_retrain')
                except Exception as error:      # noqa: BLE001
                    db_error(error)
        with c:
            with panel('auto-delivery', '알림 전달 결과', 'alert_delivery · 채널별 결과 · 최신 100건', height=L.sub):
                try:
                    total, rows = live.read_optional(db_path(), 'alert_delivery', 100)
                    sent = pd.DataFrame(rows)
                    if total is None:
                        empty('알림 전달 표(alert_delivery)가 아직 없습니다.')
                    elif sent.empty:
                        empty('알림 전달 기록이 없습니다.')
                    else:
                        status = {'delivered': '전달', 'failed': '실패', 'not_configured': '채널 미설정'}
                        sent['시각'] = sent['alert_ts'].map(kst)
                        sent['결과'] = sent['status'].map(lambda v: status.get(v, v or '알 수 없음'))
                        table(sent[['시각', 'kind', 'title', 'channel', '결과']].rename(columns={'kind': '종류', 'title': '제목', 'channel': '채널'}),
                              'auto_delivery')
                except Exception as error:      # noqa: BLE001
                    db_error(error)


# ---------- 드리프트 ----------

DRIFT_MIN_EXCEEDED = 2     # drift_signal v2: 핵심 패턴 중 이 개수 이상이 임계값을 넘으면 드리프트 (④ monitoring/settings.py)


def drift_patterns(items):
    """drift_items 에서 판정 항목(임계값이 있는 핵심 패턴)만 검사(ts·batch)별로 묶는다."""
    frame = pd.DataFrame(items)
    if 'batch' not in frame and 'day' in frame:  # day-ok: 12/22 이전 일차 DB 를 "일차"로 읽기만 함
        frame = frame.rename(columns={'day': 'batch'})  # day-ok: 12/22 이전 일차 DB 를 "일차"로 읽기만 함
    if frame.empty or 'threshold' not in frame:
        return pd.DataFrame()
    frame = frame[frame['threshold'].notna()].copy()
    for key in ('ref_value', 'cur_value', 'distance', 'threshold'):
        frame[key] = pd.to_numeric(frame[key], errors='coerce')
    frame['exceeded'] = frame['exceeded'].map(lambda v: None if v is None or pd.isna(v) else bool(int(v)))
    return frame


def drift_tab():
    L = layout()
    try:
        total, rows = live.read_table(db_path(), 'drift', 1000)
        _, item_rows = live.read_optional(db_path(), 'drift_items', 5000)
    except Exception as error:      # noqa: BLE001
        db_error(error)
        return
    patterns = drift_patterns(item_rows)
    frame = pd.DataFrame(list(reversed(rows)))
    unit = '배치'
    if 'batch' not in frame and 'day' in frame:      # 12/22 이전 일차 DB: 배치와 다른 값이라 "일차"로 적는다  day-ok
        frame, unit = frame.rename(columns={'day': 'batch'}), '일차'  # day-ok: 12/22 이전 일차 DB 를 "일차"로 읽기만 함
        rows = [{**row, 'batch': row.get('day')} for row in rows]  # day-ok: 12/22 이전 일차 DB 를 "일차"로 읽기만 함
    if not frame.empty:
        frame['검사 순서'] = range(1, len(frame) + 1)
        for key in ('drift_share', 'recall', 'pred_rate', 'true_rate'):
            frame[key] = pd.to_numeric(frame.get(key), errors='coerce').where(lambda s: s.between(0, 1))
    last = frame.iloc[-1] if not frame.empty else None
    last_items = pd.DataFrame()
    if last is not None and not patterns.empty:
        last_items = patterns[(patterns['ts'] == last['ts']) & (patterns['batch'].astype(str) == str(last['batch']))]
    judged = len(last_items) if not last_items.empty else 4
    threshold = DRIFT_MIN_EXCEEDED / judged
    exceeded = int(last_items['exceeded'].eq(True).sum()) if not last_items.empty else (
        None if last is None or pd.isna(last['drift_share']) else int(round(last['drift_share'] * judged)))
    with st.container(key='kpi-drift'):
        cols = st.columns(5)
        cols[0].metric('마지막 검사 초과 패턴', '—' if exceeded is None else f'{exceeded} / {judged}', border=True, height=L.kpi,
                       help=f'핵심 패턴 {judged}개 중 {DRIFT_MIN_EXCEEDED}개 이상이 임계값을 넘으면 드리프트')
        detected = None if last is None or pd.isna(last.get('detected')) else bool(last['detected'])
        cols[1].metric('마지막 판정', '—' if detected is None else ('드리프트' if detected else '정상'), border=True, height=L.kpi,
                       delta=f"{unit} {last['batch']} · {kst(last['ts'])}" if last is not None else None, delta_color='off', delta_arrow='off')
        cols[2].metric('검사 횟수', num(total), border=True, height=L.kpi)
        hits = int(frame['detected'].eq(True).sum()) if not frame.empty and 'detected' in frame else None
        cols[3].metric('드리프트 감지', num(hits), border=True, height=L.kpi)
        cols[4].metric('마지막 검사 재현율', score(last['recall']) if last is not None else '—', border=True, height=L.kpi)
    with st.container(key='main-drift'):
        left, right = st.columns([1.5, 1])
        with left:
            with panel('drift-share', '검사별 초과 패턴 비율', f'점선 = 기준({DRIFT_MIN_EXCEEDED}/{judged}) · 빨간 점 = 감지', height=L.main):
                if frame.empty or frame['drift_share'].isna().all():
                    empty('드리프트 검사 기록이 없습니다.')
                else:
                    base = alt.Chart(frame).encode(x=alt.X('검사 순서:Q', axis=alt.Axis(tickMinStep=1)))
                    layers = [base.mark_line(color=NORMAL).encode(y=alt.Y('drift_share:Q', scale=alt.Scale(domain=[0, 1]), title='초과 비율', axis=alt.Axis(format='%'))),
                              base.mark_circle(size=70).encode(y='drift_share:Q',
                                  color=alt.condition('datum.detected == true', alt.value(ANOMALY), alt.value(NORMAL)),
                                  tooltip=['검사 순서', alt.Tooltip('batch:N', title=unit), 'ts', alt.Tooltip('drift_share:Q', format='.0%'), 'detected']),
                              alt.Chart(pd.DataFrame({'y': [threshold]})).mark_rule(strokeDash=[4, 3], color=ANOMALY).encode(y='y:Q')]
                    chart(alt.layer(*layers), key='drift_share')
        with right:
            with panel('drift-items', '마지막 검사의 핵심 패턴', '막대 = 기준과의 거리 · 눈금 = 임계값 · 빨강 = 초과', height=L.main):
                if last_items.empty:
                    empty('항목별 결과(drift_items)가 없습니다.' if patterns.empty else '마지막 검사의 항목별 결과가 없습니다.')
                else:
                    view = last_items.assign(초과=last_items['exceeded'].map({True: '초과', False: '정상'}).fillna('알 수 없음'))
                    bars = alt.Chart(view).mark_bar().encode(
                        y=alt.Y('name:N', title=None, sort=None), x=alt.X('distance:Q', title='거리(JS)'),
                        color=alt.Color('초과:N', legend=None, scale=alt.Scale(domain=['초과', '정상', '알 수 없음'], range=[ANOMALY, NORMAL, '#9aa0a6'])),
                        tooltip=['name', alt.Tooltip('ref_value:Q', title='기준', format='.2f'), alt.Tooltip('cur_value:Q', title='배치', format='.2f'),
                                 alt.Tooltip('distance:Q', format='.3f'), alt.Tooltip('threshold:Q', format='.3f'), '초과'])
                    ticks = alt.Chart(view).mark_tick(color='#202124', thickness=2, size=22).encode(y=alt.Y('name:N', sort=None), x='threshold:Q')
                    chart(alt.layer(bars, ticks), key='drift_items')
    with st.container(key='sub-drift'):
        a, b = st.columns([1.5, 1])
        with a:
            with panel('drift-table', '검사 기록', '최신순 · 최대 1,000건', height=L.sub):
                if frame.empty:
                    empty('검사 기록이 없습니다.')
                else:
                    view = frame.iloc[::-1][['검사 순서', 'batch', 'ts', 'drift_share', 'detected', 'recall', 'pred_rate', 'true_rate']].copy()
                    view['ts'] = view['ts'].map(kst)
                    view['detected'] = view['detected'].map(lambda v: '감지' if v in (1, True, '1') else ('없음' if v in (0, False, '0') else '알 수 없음'))
                    table(view, 'drift_table',
                          {'batch': st.column_config.TextColumn(unit), 'ts': st.column_config.TextColumn('검사 시각'),
                           'drift_share': st.column_config.NumberColumn('초과 비율', format='percent'),
                           'detected': st.column_config.TextColumn('판정'),
                           'recall': st.column_config.NumberColumn('재현율', format='percent'),
                           'pred_rate': st.column_config.NumberColumn('예측 이상률', format='percent'),
                           'true_rate': st.column_config.NumberColumn('실제 이상률', format='percent')})
        with b:
            with panel('drift-report', 'Evidently 리포트', '공유 reports 폴더의 HTML', height=L.sub):
                reports = {row['report_path']: row for row in rows if row.get('report_path')}
                if not reports:
                    empty('리포트 경로가 기록된 검사가 없습니다.')
                else:
                    chosen = st.selectbox('리포트', list(reports), label_visibility='collapsed', key='drift_report_pick',
                                          format_func=lambda key: f"{unit} {reports[key]['batch']} · {kst(reports[key].get('ts'))}")
                    directory = os.getenv('DASHBOARD_REPORTS_DIR', str(Path(__file__).resolve().parents[1] / 'reports'))
                    try:
                        html = read_report(chosen, directory)
                        st.download_button('HTML 리포트 내려받기', html, file_name=Path(chosen.replace('\\', '/')).name,
                                           mime='text/html', key='drift_report_download', width='stretch')
                        st.caption('리포트는 내려받아 브라우저에서 엽니다.')
                    except (ValueError, OSError, UnicodeError) as error:
                        st.warning(f'리포트를 읽지 못했습니다 ({type(error).__name__}).')
