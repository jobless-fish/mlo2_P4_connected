"""스크롤 없는 한 화면 탭 구성.

각 탭은 같은 틀을 쓴다: 위 KPI 줄(고정 높이) → 큰 그래프 줄 → 보조 줄.
줄 높이는 브라우저가 잰 창 높이와 탭 내용이 시작하는 위치로 나눠, 보통은 한 화면에 다 들어온다.
그래도 넘치는 경우(아주 작은 창·글자 확대 등)에는 내용을 잘라 숨기지 않고 페이지가 스크롤된다.
패널 안의 긴 표는 패널 안에서 스크롤된다.
"""
from __future__ import annotations

import html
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
.model-note { font-size: .76rem; color: #495057; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; line-height: 1.4; }
.model-note.warn { color: #d9480f; font-weight: 600; }
.st-key-kpi-model [data-testid="stSelectbox"] label p { font-size: .8rem; }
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
    // 창 너비: 좁으면 카드를 두 줄로 놓는다 (기준 NARROW 를 넘나들 때만 다시 읽는다)
    const w = win.innerWidth, vw = read('dash_vw');
    if (vw === null || (vw < __NARROW__) !== (w < __NARROW__)) { write('dash_vw', w); changed = true; }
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
NARROW = 1200    # 창 너비가 이보다 좁으면 카드를 두 줄로 (글자가 '정답 연결 …' 처럼 잘리지 않게)
MIN_MAIN = 260   # 그래프 줄 최소 높이: 창이 낮아도 그래프가 납작해지지 않게 (그만큼은 아래로 내려 봄)
MIN_SUB = 210
_inner = [300]


class Layout:
    """창 높이(px)에서 KPI 줄 · 큰 그래프 줄 · 보조 줄 높이를 나눈다. 좁은 창이면 KPI 카드는 두 줄."""
    def __init__(self, viewport, top=None, width=None):
        viewport = max(640, min(int(viewport), 2400))
        top = TOP if not top else max(90, min(int(top) + 8, 400))   # 탭 내용 시작 + 탭 패널 안쪽 여백
        self.narrow = bool(width) and int(width) < NARROW
        self.kpi_rows = 2 if self.narrow else 1
        self.kpi_total = KPI * self.kpi_rows + GAP * (self.kpi_rows - 1)
        rest = viewport - top - BOTTOM - self.kpi_total - 2 * GAP
        self.viewport, self.kpi, self.top = viewport, KPI, top
        self.main = max(MIN_MAIN, int(rest * .56))
        self.sub = max(MIN_SUB, rest - int(rest * .56))
        self.full = viewport - top - BOTTOM


def _cookie(name):
    try:
        return int(st.context.cookies.get(name, 0))
    except (TypeError, ValueError, AttributeError):
        return 0


def layout():
    return Layout(_cookie('dash_vh') or 960, _cookie('dash_top') or None, _cookie('dash_vw') or None)


def kpi_columns(L, spec):
    """KPI 카드 칸. 좁은 창이면 두 줄로 나누고, 둘째 줄도 첫째 줄과 같은 칸 너비를 쓴다."""
    spec = [1] * spec if isinstance(spec, int) else list(spec)
    if not L.narrow or len(spec) < 4:
        return st.columns(spec)
    half = (len(spec) + 1) // 2
    first, second = spec[:half], spec[half:]
    cols = list(st.columns(first))
    cols += list(st.columns(second + [1] * (len(first) - len(second))))[:len(second)]
    return cols


# ---------- 공통 조각 ----------

def css():
    st.markdown(CSS, unsafe_allow_html=True)
    st.html(VIEWPORT_JS.replace('__NARROW__', str(NARROW)), unsafe_allow_javascript=True, width=1)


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
        cols = kpi_columns(L, 6)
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
                    # 눈금이 다른 두 값을 한 그래프에 겹치지 않고 위아래 두 그래프로 (12/22 어진 제안)
                    tip = ['date', 'total', 'anomalies', alt.Tooltip('rate:Q', format='.1%')]
                    base = alt.Chart(frame).encode(x=alt.X('date:O', title=None, axis=alt.Axis(labelAngle=0)), tooltip=tip)
                    whole = _inner[0]
                    _inner[0] = whole // 2 + 14
                    chart(base.mark_bar(color=NORMAL, opacity=.6).encode(y=alt.Y('total:Q', title='판정 수')), key='cum_date_total')
                    chart(base.mark_line(color=ANOMALY, point=True).encode(
                        y=alt.Y('rate:Q', title='이상 판정률', axis=alt.Axis(format='%'))), key='cum_date_rate')
                    _inner[0] = whole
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


MODEL_NAMES = {'logreg': 'Logistic Regression', 'random_forest': 'Random Forest', 'xgboost': 'XGBoost',
               'isolation_forest': 'Isolation Forest', 'operated': '운영 평가'}
GATE_NAMES = {'passed': '통과', 'forced': '강제 투입', 'rejected': '거부', 'failed': '거부'}


def model_name(row):
    """MLflow model_type 태그를 사람이 읽는 이름으로. 모르면 None."""
    kind = (row or {}).get('model_type')
    return MODEL_NAMES.get(kind, kind) if kind else None


def version_label(row, champion=None):
    """'v15 · Random Forest · 운영 중' (이름·운영 여부는 아는 것만)."""
    parts = [f"v{row['model_version']}"]
    if name := model_name(row):
        parts.append(name)
    if is_stream_model(row):
        parts.append('로그 단위')
    if champion and str(row['model_version']) == str(champion.get('model_version')):
        parts.append('운영 중')
    return ' · '.join(parts)


def model_tab(health=None):
    """버전을 골라서 보는 화면 (12/22 요청). 처음에는 운영 중인 모델(champion)이 골라져 있고,
    고른 버전으로 큰 지표 4개 · 심사 결과 · 혼동행렬이 함께 바뀐다. health 가 있으면 API 버전을 대조해 보인다."""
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
    options = {str(row['model_version']): row for row in regular}
    default = str(champion.get('model_version') or regular[0]['model_version'])
    with st.container(key='kpi-model'):
        cols = kpi_columns(L, [1.5, 1, 1, 1, 1] + ([1] if health is not None else []))
        with cols[0]:
            version = st.selectbox('볼 버전', list(options), index=list(options).index(default) if default in options else 0,
                                   format_func=lambda key: version_label(options[key], champion), key='model_version_pick')
            picked = options[version]
            gate = picked.get('gate_result')
            note = f"심사 {GATE_NAMES.get(gate, gate) if gate else '기록 없음'}"
            if why := (picked.get('reason') or picked.get('version_reason')):
                note += f' · {why}'
            if champion and version != str(champion.get('model_version')):
                st.markdown(f"<div class='model-note warn'>운영 중이 아닌 버전입니다 · 운영: {html.escape(version_label(champion))}</div>"
                            f"<div class='model-note' title='{html.escape(note)}'>{html.escape(note)}</div>", unsafe_allow_html=True)
            else:
                st.markdown(f"<div class='model-note' title='{html.escape(note)}'>{html.escape(note)}</div>", unsafe_allow_html=True)
        scores = unified_scores(picked)
        for col, name in zip(cols[1:5], ('정밀도', '재현율', 'F1', 'PR-AUC')):
            col.metric(name, score(scores[name]), border=True, height=L.kpi,
                       help='로그 단위 모델은 블록 재생 지표(block_*)입니다. 값이 없으면 — 로 둡니다.')
        if health is not None:
            served = health.get('model_version') if isinstance(health, dict) else None
            same = None if served is None or not champion else str(served) == str(champion.get('model_version'))
            cols[5].metric('API 서비스 버전', f'v{served}' if served is not None else '—', border=True, height=L.kpi,
                           delta={True: '운영 모델과 같음', False: '운영 모델과 다름', None: '대조 불가'}[same],
                           delta_color={True: 'normal', False: 'inverse', None: 'off'}[same], delta_arrow='off')
    tall = L.main + L.sub + GAP          # 버전 목록 표를 뺀 자리를 그래프·혼동행렬에 준다
    with st.container(key='main-model'):
        left, right = st.columns([1.25, 1])
        with left:
            with panel('model-scores', '버전별 검증 성능', '고른 버전은 진하게 · 로그 단위 모델은 블록 재생 지표 · 없는 지표는 비워 둠'
                       + (' · 최대 100개 버전' if truncated else ''), height=tall):
                names = ['정밀도', '재현율', 'F1', 'PR-AUC']
                order = [version_label(r) for r in regular]
                long = pd.DataFrame([{'버전': version_label(r), '지표': k, '값': v, '고름': str(r['model_version']) == version}
                                     for r in regular for k, v in unified_scores(r).items()])
                long['값'] = pd.to_numeric(long['값'], errors='coerce')
                long = long[long['값'].between(0, 1)]
                if long.empty:
                    empty('검증 지표가 없습니다.')
                else:
                    chart(alt.Chart(long).mark_bar().encode(
                        y=alt.Y('버전:N', title=None, sort=order, axis=alt.Axis(labelLimit=220)),
                        yOffset=alt.YOffset('지표:N', sort=names),
                        x=alt.X('값:Q', scale=alt.Scale(domain=[0, 1]), title=None),
                        color=alt.Color('지표:N', title=None, sort=names, legend=alt.Legend(orient='top')),
                        opacity=alt.condition('datum.고름', alt.value(1), alt.value(.3)),
                        tooltip=['버전', '지표', alt.Tooltip('값:Q', format='.3f')]), key='model_scores')
        with right:
            with panel('model-eval', f'혼동행렬 · {version_label(picked)}', '선택한 버전의 MLflow evaluation/confusion_matrix.png',
                       height=tall):
                confusion_panel(uri, picked)


def confusion_panel(uri, row):
    """혼동행렬만 크게 보인다 (특징 중요도·자료 선택 버튼은 12/22 요청으로 뺐다)."""
    run_id = row.get('run_id')
    if not run_id:
        empty('연결된 MLflow 실행이 없습니다.')
        return
    try:
        files = evaluation_files(uri, run_id)
    except Exception as error:      # noqa: BLE001
        st.error(f'평가 자료 조회 실패 ({type(error).__name__}).')
        return
    png = files.get('confusion_matrix.png') or b''
    if not png.startswith(b'\x89PNG\r\n\x1a\n'):
        empty('이 버전에는 혼동행렬 그림이 없습니다.')
        return
    # 패널 높이에 맞춘 폭을 주면, 패널이 더 좁을 때는 Streamlit 이 패널 폭으로 줄인다 → 높이·폭 모두 넘치지 않음
    st.image(png, width=fit_width(png, _inner[0] - 8))


# ---------- 자동화 ----------

AUTO_CSS = """<style>
.auto-status { display: flex; gap: 18px; align-items: center; border: 1px solid #dee2e6; border-radius: 8px; padding: 7px 14px;
  font-size: .84rem; margin-bottom: 8px; flex-wrap: wrap; }
.auto-status b { font-weight: 700; } .auto-status .why { color: #868e96; font-size: .76rem; }
.auto-status .on { color: #2f9e44; } .auto-status .off { color: #e03131; } .auto-status .unk { color: #868e96; }
.flow { display: flex; flex-direction: column; gap: 6px; }
.flow .step { display: grid; grid-template-columns: 22px 120px 1fr; align-items: center; gap: 8px; font-size: .82rem; }
.flow .dot { width: 14px; height: 14px; border-radius: 50%; background: #dee2e6; margin: 0 auto; }
.flow .dot.done { background: #2f9e44; } .flow .dot.bad { background: #e03131; } .flow .dot.wait { background: #f59f00; }
.flow .name { font-weight: 600; } .flow .what { color: #495057; } .flow .what small { color: #868e96; }
.flow .rid { color: #868e96; font-size: .72rem; margin-bottom: 4px; word-break: break-all; }
.need { font-size: .8rem; } .need li { margin: 2px 0; } .need .ok { color: #2f9e44; }
</style>"""

DECISION_NAMES = {'promoted': '승격', 'promote': '승격', 'rejected': '거부', 'reject': '거부', 'kept': '유지', 'keep': '유지',
                  'skipped': '건너뜀', 'failed': '실패', 'pending': '대기'}


def airflow_status(url, switches, health, run_error):
    """상태 줄 문구: 동작 중/멈춤과 이유. 꺼짐과 할 일 없음을 구분한다."""
    if not url:
        return 'unk', '알 수 없음', 'Airflow API 주소(AIRFLOW_API_URL)가 없어 확인할 수 없습니다'
    if run_error:
        return 'off', '확인 실패', run_error
    if health not in (None, 'healthy'):
        return 'off', '멈춤', f'스케줄러 상태 {health}'
    known = {k: v for k, v in switches.items() if v is not None}
    off = [k for k, v in known.items() if v is False]
    if known and len(off) == len(known):
        return 'off', '멈춤', '모든 DAG 이 꺼져 있습니다 (새 DAG 은 꺼진 채 등록됩니다)'
    if off:
        return 'on', '동작 중', '꺼진 DAG: ' + ', '.join(off)
    if not known:
        return 'unk', '알 수 없음', 'DAG 켜짐/꺼짐을 읽지 못했습니다'
    return 'on', '동작 중', '모든 DAG 켜짐' + ('' if health else ' · 스케줄러 상태는 읽지 못함')


def version_match(last_run, api_version):
    """운영 모델(마지막 재학습의 champion)과 API 가 쓰는 버전이 같은지."""
    champion = None if last_run is None else last_run.get('champion')
    if champion in (None, '') or api_version in (None, ''):
        return 'unk', f"운영 {version(champion)} · API {version(api_version)}", '한쪽 값을 읽지 못해 비교할 수 없습니다'
    same = str(champion).lstrip('v') == str(api_version).lstrip('v')
    return ('on' if same else 'off'), f"운영 {version(champion)} · API {version(api_version)}", '일치' if same else '불일치'


def retrain_flow(run, drift_rows):
    """마지막 재학습 흐름: 감지 → 라벨 대기 → 평가 → 승격/거부 → API 확인 (Run ID 로 연결)."""
    if run is None:
        return "<div class='flow'><div class='rid'>재학습 기록(retrain_runs)이 아직 없습니다. ③ 이 처음 기록할 때 표가 생깁니다.</div></div>"
    batch = run.get('batch')
    if batch is not None and pd.isna(batch):
        batch = None
    elif isinstance(batch, float) and batch.is_integer():     # 최초 학습(batch 빈칸)과 섞이면 1.0 으로 읽힌다
        batch = int(batch)
    hit = [r for r in drift_rows if str(r.get('batch')) == str(batch)]
    decision = DECISION_NAMES.get(str(run.get('decision') or ''), run.get('decision'))
    api_ok = run.get('api_ok')
    steps = [
        ('done' if hit or run.get('reason') else '', '감지', f"{run.get('reason') or '이유 미기록'} · 배치 {batch if batch is not None else '—'}"
         + (f" <small>({kst(hit[-1].get('ts'))})</small>" if hit else '')),
        ('done' if run.get('folder') else 'wait', '라벨 대기', f"학습 자료 {html.escape(str(run.get('folder')))}" if run.get('folder') else '정답 도착 전'),
        ('done' if run.get('candidate') else 'wait', '평가', f"후보 {version(run.get('candidate'))}" if run.get('candidate') else '후보 없음'),
        ('done' if decision in ('승격', '유지') else ('bad' if decision in ('거부', '실패') else 'wait'), '승격 / 거부',
         f"{html.escape(str(decision or '—'))} · 운영 {version(run.get('champion'))}"),
        ('done' if api_ok in (1, True) else ('bad' if api_ok in (0, False) else 'wait'), 'API 확인',
         f"API {version(run.get('api_version'))} · " + ('확인' if api_ok in (1, True) else ('불일치' if api_ok in (0, False) else '확인 전'))
         + (f" <small>({kst(run.get('checked_at'))})</small>" if run.get('checked_at') else '')),
    ]
    body = ''.join(f"<div class='step'><div class='dot {state}'></div><div class='name'>{name}</div><div class='what'>{what}</div></div>"
                   for state, name, what in steps)
    rid = html.escape(str(run.get('run_id') or '—'))
    drift_id = html.escape(str(run.get('drift_run_id') or '—'))
    return f"<div class='flow'><div class='rid'>Run ID {rid} · 드리프트 실행 {drift_id}</div>{body}</div>"


LOCAL_HOSTS = ('mailhog', '127.0.0.1', 'localhost', 'host.docker.internal')


def receiver(channel, details):
    """알림을 받은 곳 (12/22 2차 피드백 1: 수신 환경을 밝힌다).
    메일은 alert_delivery.detail 의 서버 주소로 가린다. Slack 은 detail 이 'HTTP 200' 뿐이라
    배포 때 ALERT_RECEIVER_SLACK(예: '실제 Slack 채널', '이 PC 안 로컬 수신기')을 적어 두지 않으면 모름으로 둔다."""
    kind = str(channel).split('#')[0].lower()
    label = os.getenv(f'ALERT_RECEIVER_{kind.upper()}', '').strip()
    if label:
        return label
    text = ' '.join(str(d) for d in details if d)
    if kind == 'email':
        if any(h in text for h in LOCAL_HOSTS):
            return '시험 메일함 (이 PC 안 · 실제 메일함 아님)'
        return '메일 서버 (실제 메일함 도착은 확인 안 됨)' if text else '모름'
    return '모름 (실제 Slack 인지 확인 안 됨)'


def _took(ms):
    return f'{ms:.0f} ms' if ms < 1000 else f'{ms / 1000:.1f}초'


def alert_summary(timing, delivery):
    """조건 충족 대비 발송, 채널별 받는 곳·전달 성공·보낸 때→받았다는 응답까지 (alert_timing · alert_delivery)."""
    rows = []
    if timing is not None and not timing.empty:
        sent = timing['sent_at'].notna() & (timing['skipped'].fillna('') == '')
        rows.append({'항목': '알림 조건 충족', '값': f'{len(timing):,}회'})
        rows.append({'항목': '그중 발송', '값': f'{int(sent.sum()):,}회'})
        for reason, n in timing.loc[~sent, 'skipped'].fillna('미기록').replace('', '미기록').value_counts().items():
            rows.append({'항목': f'건너뜀 · {reason}', '값': f'{n:,}회'})
    if delivery is not None and not delivery.empty:
        for channel, part in delivery.groupby('channel'):
            ok = int((part['status'] == 'delivered').sum())
            details = part['detail'].dropna().unique().tolist() if 'detail' in part else []
            rows.append({'항목': f'{channel} 받는 곳', '값': receiver(channel, details)})
            rows.append({'항목': f'{channel} 전달 성공', '값': f'{ok:,} / {len(part):,}'})
            took = pd.to_numeric(part.get('elapsed_ms'), errors='coerce').dropna() if 'elapsed_ms' in part else pd.Series(dtype=float)
            if len(took):
                rows.append({'항목': f'{channel} 보낸 때→받았다는 응답', '값': f'평균 {_took(took.mean())} · 최대 {_took(took.max())}'})
            arrived = part['at'].dropna() if 'at' in part else pd.Series(dtype=object)
            if len(arrived):
                rows.append({'항목': f'{channel} 마지막 도착', '값': kst(max(arrived))})
    return pd.DataFrame(rows)


def automation_tab():
    """자동화 탭 (12/22 어진 제안 1·2·6 우선): 상태 줄 → DAG 카드 → 실행 흐름 · 마지막 재학습 흐름 → 알림 · 재학습 기록 · 확인 필요."""
    L = layout()
    st.markdown(AUTO_CSS, unsafe_allow_html=True)
    url = os.getenv('AIRFLOW_API_URL', '')
    user, password = os.getenv('AIRFLOW_API_USER', ''), os.getenv('AIRFLOW_API_PASSWORD', '')
    runs, run_error, switches, health, info = [], None, {}, None, {}
    if url:
        try:
            runs = live.read_dag_runs(url, user, password)
        except Exception as error:      # noqa: BLE001
            run_error = f'Airflow API 조회 실패 ({type(error).__name__})'
        try:
            info = live.read_dag_info(url, user, password)
            switches = {dag: value['on'] for dag, value in info.items()}
            health = live.read_airflow_health(url, user, password)
        except Exception:      # noqa: BLE001  켜짐/꺼짐·스케줄러는 못 읽어도 나머지 화면은 그린다
            info, switches, health = {}, {}, None
    frame = pd.DataFrame(runs)

    def optional(table, limit):
        try:
            total, rows = live.read_optional(db_path(), table, limit)
            return None if total is None else pd.DataFrame(rows)
        except Exception:      # noqa: BLE001
            return None
    retrains, delivery, timing = optional('retrain_runs', 50), optional('alert_delivery', 1000), optional('alert_timing', 5000)
    drift_rows = optional('drift', 100)
    last_run = None if retrains is None or retrains.empty else retrains.sort_values('checked_at').iloc[-1].to_dict()
    try:
        api_version = live.read_health(os.getenv('API_URL', 'http://api:8000').rstrip('/') + '/health', timeout=2).get('model_version')
    except Exception:      # noqa: BLE001
        api_version = None

    # 1) 상태 줄
    tone, word, why = airflow_status(url, switches, health, run_error)
    vtone, vtext, vwhy = version_match(last_run, api_version)
    st.markdown(f"<div class='auto-status'><span>자동화 <b class='{tone}'>● {word}</b> <span class='why'>{html.escape(why)}</span></span>"
                f"<span>모델 버전 <b class='{vtone}'>{vtext}</b> <span class='why'>{vwhy}</span></span>"
                f"<span>감시 주기 <b>{html.escape(str((info.get('monitor_dag') or {}).get('schedule') or '—'))}</b> "
                "<span class='why'>monitor_dag</span></span></div>", unsafe_allow_html=True)

    # 2) DAG 카드: 켜짐/꺼짐 · 성공률 · 걸린 시간 · 마지막 결과
    with st.container(key='kpi-auto'):
        dags = live.dag_ids()
        cols = kpi_columns(L, len(dags))
        for col, dag in zip(cols, dags):
            part = frame[frame['dag_id'] == dag] if not frame.empty else frame
            switch = switches.get(dag)
            value = {True: '켜짐', False: '꺼짐'}.get(switch, '—')
            if part.empty:
                note = 'API 미설정' if not url else ('조회 실패' if run_error else '실행 0회')
            else:
                done = part[part['state'].isin(['success', 'failed'])]
                rate = f"성공 {int((done['state'] == 'success').sum())}/{len(done)}" if len(done) else '끝난 실행 없음'
                secs = pd.to_numeric(part.get('seconds'), errors='coerce').dropna() if 'seconds' in part else pd.Series(dtype=float)
                took = f" · 평균 {secs.mean():.0f}초" if len(secs) else ''
                note = f"{rate}{took} · 마지막 {part.iloc[0]['state'] or '—'}"
            col.metric(dag, value, border=True, height=L.kpi, delta=note, delta_color='off', delta_arrow='off',
                       help=f'최근 {len(part)}회 기준 (DAG 마다 최근 100회까지 읽음)')

    main = max(MIN_MAIN, L.main - 40)
    with st.container(key='main-auto'):
        left, right = st.columns([1.7, 1])
        with left:
            with panel('auto-runs', 'DAG 실행 흐름', 'DAG별 최근 100회 · 점 색 = 결과', height=main):
                if not url:
                    empty('Airflow API 주소(AIRFLOW_API_URL)가 설정되지 않았습니다.')
                elif run_error:
                    st.error(run_error + '. 실행 상태·계정·DAG 등록 여부를 확인해 주세요.')
                elif frame.empty:
                    empty('DAG 실행 기록이 없습니다. 위 상태 줄에서 DAG 이 꺼져 있는지 확인해 주세요.')
                else:
                    plot = frame.assign(state=frame['state'].fillna('상태 미확인'),
                                        시각=pd.to_datetime(frame['ts'], errors='coerce', utc=True).dt.tz_convert('Asia/Seoul').dt.tz_localize(None))
                    chart(alt.Chart(plot.dropna(subset=['시각'])).mark_circle(size=90, opacity=.85).encode(
                        x=alt.X('시각:T', title=None), y=alt.Y('dag_id:N', title=None, sort=dags),
                        color=alt.Color('state:N', title=None, scale=alt.Scale(domain=list(STATE_COLORS), range=list(STATE_COLORS.values()))),
                        tooltip=['dag_id', 'state', 'run_id', 'ts']), key='auto_runs')
        with right:
            with panel('auto-flow', '마지막 재학습 흐름', '감지 → 라벨 대기 → 평가 → 승격/거부 → API 확인 · 자료: retrain_runs', height=main):
                st.markdown(retrain_flow(last_run, [] if drift_rows is None else drift_rows.to_dict('records')), unsafe_allow_html=True)
    with st.container(key='sub-auto'):
        a, b, c = st.columns([1, 1.25, 1])
        with a:
            every = (info.get('monitor_dag') or {}).get('schedule')
            with panel('auto-alerts', '알림', f"받는 곳 · 전달 성공 · 도착까지 시간 · 감시 주기 {every or '모름'} · 자료: alert_timing, alert_delivery", height=L.sub):
                summary = alert_summary(timing, delivery)
                if summary.empty:
                    empty('알림 기록 표(alert_timing·alert_delivery)가 아직 없습니다. ③ 이 처음 알림을 보낼 때 생깁니다.')
                else:
                    table(summary, 'auto_alert_summary')
        with b:
            with panel('auto-retrain', '재학습 기록', 'retrain_runs · 최신 50건', height=L.sub):
                if retrains is None:
                    empty('재학습 기록 표(retrain_runs)가 아직 없습니다.')
                elif retrains.empty:
                    empty('재학습 기록이 없습니다.')
                else:
                    view = retrains.sort_values('checked_at', ascending=False).copy()
                    view['시각'] = view['checked_at'].map(kst)
                    view['결정'] = view['decision'].map(lambda v: DECISION_NAMES.get(str(v), v))
                    view['API 확인'] = view['api_ok'].map(lambda v: '확인' if v in (1, True) else ('불일치' if v in (0, False) else '알 수 없음'))
                    table(view[['시각', 'reason', 'batch', 'candidate', '결정', 'champion', 'api_version', 'API 확인', 'run_id']].rename(columns={
                        'reason': '이유', 'batch': '배치', 'candidate': '후보', 'champion': '운영', 'api_version': 'API 버전', 'run_id': 'Run ID'}),
                        'auto_retrain')
        with c:
            with panel('auto-need', '확인 필요', '실패한 실행 · 전달 못 한 알림 · 버전 불일치', height=L.sub):
                items = []
                if not frame.empty:
                    for dag, n in frame[frame['state'] == 'failed'].groupby('dag_id').size().items():
                        items.append(f'{dag} 실패 {n}회 (최근 100회 중)')
                if delivery is not None and not delivery.empty:
                    bad = delivery[delivery['status'] != 'delivered']
                    for (channel, status), n in bad.groupby(['channel', 'status']).size().items():
                        items.append(f"{channel} 알림 {'채널 미설정' if status == 'not_configured' else '전달 실패'} {n}건")
                if vwhy == '불일치':
                    items.append(f'모델 버전 불일치: {vtext}')
                unknown = [] if url and not run_error else ['DAG 실행 기록을 읽지 못해 실패 여부를 모릅니다']
                text = ''.join(f'<li>{html.escape(i)}</li>' for i in items + unknown) or "<li class='ok'>확인이 필요한 항목이 없습니다</li>"
                st.markdown(f"<ul class='need'>{text}</ul>", unsafe_allow_html=True)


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


PATTERN_NOTES = {'쓰기 멈춤': '이벤트 종류가 E22·E5 뿐', '복제·여분 삭제': 'E25·E18·E16·E6 있음, 또는 E21 4번 이상·E23 보다 먼저',
                 '삭제 오류': 'E20 있음', '삭제 뒤 저장': 'E28 있음'}     # ④ monitoring/blocks.py 설명과 같은 말


def _ratio_text(value):
    """drift_items 의 ref_value·cur_value 는 이미 % 값이다 (monitoring/opsdb.py). 100 을 다시 곱하지 않는다."""
    return '—' if value is None or pd.isna(value) else f'{value:.2f}%'


def _baseline_at(ts, retrains):
    """그 검사 때의 기준 모델 = 검사 전 마지막 재학습 기록의 champion. 기록이 없으면 모름(None)."""
    when = pd.to_datetime(ts, errors='coerce', utc=True)
    best = None
    for row in retrains:
        done = pd.to_datetime(row.get('checked_at'), errors='coerce', utc=True)
        if row.get('champion') and not pd.isna(done) and not pd.isna(when) and done < when and (best is None or done > best[0]):
            best = (done, str(row['champion']))
    return best[1] if best else None


def drift_checks(rows, patterns, retrains):
    """검사(drift 한 행)마다 넘은 패턴 수·이름·판정·기준 모델을 한 줄로. 오래된 것부터."""
    checks = []
    for order, row in enumerate(reversed(rows), 1):
        items = patterns[(patterns['ts'] == row['ts']) & (patterns['batch'].astype(str) == str(row['batch']))] if not patterns.empty else pd.DataFrame()
        judged = len(items) if not items.empty else None
        over = _ordered(items)[items['exceeded'].eq(True)]['name'].tolist() if not items.empty else None
        share = pd.to_numeric(row.get('drift_share'), errors='coerce')
        count = len(over) if over is not None else (None if pd.isna(share) else int(round(share * 4)))
        detected = row.get('detected')
        detected = None if detected is None or pd.isna(detected) else bool(int(detected))
        checks.append({'order': order, 'batch': row.get('batch'), 'ts': row.get('ts'), 'judged': judged or 4, 'count': count,
                       'names': over, 'detected': detected, 'items': _ordered(items) if not items.empty else items, 'baseline': _baseline_at(row.get('ts'), retrains),
                       'report_path': row.get('report_path'), 'recall': row.get('recall'),
                       'pred_rate': row.get('pred_rate'), 'true_rate': row.get('true_rate')})
    return checks


def _flag(value):
    """초과 여부를 True/False/None 으로 (numpy bool·0/1 도 받는다). 모르면 None."""
    if value is None or (not isinstance(value, (bool, str)) and pd.isna(value)):
        return None
    return bool(value)


def _ordered(items):
    """패턴을 늘 같은 순서로 (④ 설명 순서, 모르는 이름은 뒤에)."""
    order = {name: i for i, name in enumerate(PATTERN_NOTES)}
    return items.assign(_o=items['name'].map(lambda n: order.get(n, 99))).sort_values('_o').drop(columns='_o')


def _verdict(detected):
    if detected is None:
        return "<span class='dz unk'>● 알 수 없음</span>"
    return "<span class='dz hit'>● 드리프트</span>" if detected else "<span class='dz ok'>● 정상</span>"


def evidence_table(check):
    """패턴별 근거: 기준 비율 · 이번 배치 · 거리 · 임계값 · 거리÷임계값 막대(1.0배 선) · 초과 여부."""
    items = check['items']
    top = max(2.0, float((items['distance'] / items['threshold']).max() or 0) * 1.1)
    rows = []
    for _, item in items.iterrows():
        ratio = item['distance'] / item['threshold'] if item['threshold'] else None
        over = _flag(item['exceeded'])
        width = 0 if ratio is None or pd.isna(ratio) else min(100, ratio / top * 100)
        color = ANOMALY if over else NORMAL
        state = "<span class='dz hit'>● 초과</span>" if over is True else ("<span class='dz ok'>● 이내</span>" if over is False else '—')
        rows.append(f"<tr><td title='{html.escape(PATTERN_NOTES.get(item['name'], ''))}'><b>{html.escape(str(item['name']))}</b>"
                    f"<small>{html.escape(PATTERN_NOTES.get(item['name'], ''))}</small></td>"
                    f"<td class='n'>{_ratio_text(item['ref_value'])}</td><td class='n'>{_ratio_text(item['cur_value'])}</td>"
                    f"<td class='n'>{item['distance']:.4f}</td><td class='n'>{item['threshold']:.4f}</td>"
                    f"<td class='bar'><div class='track'><i style='width:{width:.1f}%;background:{color}'></i>"
                    f"<em style='left:{100 / top:.1f}%'></em></div><span>{'—' if ratio is None or pd.isna(ratio) else f'{ratio:.1f}배'}</span></td>"
                    f"<td>{state}</td></tr>")
    head = ("<tr><th>패턴</th><th class='n'>기준 비율</th><th class='n'>이번 배치</th><th class='n'>거리</th><th class='n'>임계값</th>"
            "<th>거리 ÷ 임계값 (세로선 = 1.0배)</th><th>초과 여부</th></tr>")
    return f"<table class='dz-table'>{head}{''.join(rows)}</table>"


def evidence_summary(check):
    """한 줄 결론: n개 중 m개 초과 → 감지 기준을 채웠는지."""
    count, judged = check['count'], check['judged']
    if count is None:
        return "<div class='dz-sum'>넘은 패턴 수를 알 수 없습니다.</div>"
    verdict = ('감지 기준(2개 이상)을 채움 → <b>드리프트</b>' if count >= DRIFT_MIN_EXCEEDED
               else '감지 기준(2개 이상)에 못 미침 → <b>정상</b>')
    return (f"<div class='dz-sum'>{judged}개 중 <b>{count}개가 임계값을 넘음</b> → {verdict}. "
            f"<span>임계값은 패턴마다 다릅니다 (기준 모델 {version(check['baseline'])}).</span></div>")


def _count_text(check):
    return '—' if check['count'] is None else str(check['count']) + ' / ' + str(check['judged'])


def record_table(checks, unit):
    """검사 기록: 최신순, 판정은 색 점으로."""
    head = (f"<tr><th class='n'>검사 순서</th><th class='n'>{unit}</th><th>검사 시각 (KST)</th><th>기준 모델</th>"
            "<th class='n'>넘은 패턴</th><th>판정</th><th>넘은 패턴 이름</th></tr>")
    body = ''.join(
        f"<tr><td class='n'>{c['order']}</td><td class='n'>{html.escape(str(c['batch']))}</td><td>{kst(c['ts'])}</td>"
        f"<td>{version(c['baseline'])}</td><td class='n'>{_count_text(c)}</td>"
        f"<td>{_verdict(c['detected'])}</td>"
        f"<td>{'—' if c['names'] is None else html.escape(', '.join(c['names']) or '없음')}</td></tr>" for c in checks[::-1])
    return f"<table class='dz-table rec'>{head}{body}</table>"


def trend_table(checks, unit='배치'):
    """배치별 추이: 열 = 검사, 행 = 넘은 패턴 수 막대 · 판정 · 패턴별 초과 · 기준 모델."""
    names = []
    for check in checks:
        if not check['items'].empty:
            names += [n for n in check['items']['name'] if n not in names]
    head = ''.join(f"<th>{unit} {html.escape(str(c['batch']))}</th>" for c in checks)
    bars = ''
    for c in checks:
        height = 0 if c['count'] is None else c['count'] / max(c['judged'], 1) * 100
        color = ANOMALY if (c['count'] or 0) >= DRIFT_MIN_EXCEEDED else NORMAL
        bars += (f"<td class='col'><b>{'—' if c['count'] is None else c['count']}</b><div class='colbox'><em style='bottom:{DRIFT_MIN_EXCEEDED / 4 * 100:.0f}%'></em>"
                 f"<i style='height:{height:.0f}%;background:{color}'></i></div></td>")
    rows = [f"<tr><th class='rh'></th>{head}</tr>",
            f"<tr><td class='rh'>넘은 패턴 수<small>점선 = 감지 기준 2개</small></td>{bars}</tr>",
            "<tr><td class='rh'>판정</td>" + ''.join('<td>' + _verdict(c['detected']) + '</td>' for c in checks) + '</tr>']
    for name in names:
        cells = ''
        for c in checks:
            hit = c['items'][c['items']['name'] == name]['exceeded'] if not c['items'].empty else pd.Series(dtype=object)
            value = _flag(hit.iloc[0]) if len(hit) else None
            cells += "<td class='hit'>초과</td>" if value is True else ("<td class='dim'>–</td>" if value is False else "<td class='dim'>?</td>")
        rows.append(f"<tr><td class='rh'>{html.escape(str(name))}</td>{cells}</tr>")
    rows.append("<tr><td class='rh'>기준 모델</td>" + ''.join('<td>' + version(c['baseline']) + '</td>' for c in checks) + '</tr>')
    return (f"<table class='dz-trend'>{''.join(rows)}</table>"
            "<div class='dz-foot'>한 패턴만 넘으면 판정은 정상입니다. 이 표에서 그런 검사를 따로 볼 수 있습니다.</div>")


def version(value):
    return '—' if value in (None, '') else f'v{value}'


DECISIONS = {'promoted': '승격', 'promote': '승격', 'rejected': '거부', 'reject': '거부', 'kept': '유지', 'keep': '유지',
             'skipped': '건너뜀', 'failed': '실패'}


def retrain_links(checks, retrains):
    """감지된 검사마다 그 뒤 재학습이 어떻게 됐는지 칩으로 잇는다 (retrain_runs.batch 로 연결)."""
    out = []
    for c in [c for c in checks if c['detected']][::-1][:4]:
        runs = [r for r in retrains if str(r.get('batch')) == str(c['batch'])]
        chips = [f"배치 {html.escape(str(c['batch']))} 감지"]
        if runs:
            run = sorted(runs, key=lambda r: str(r.get('checked_at')))[-1]
            if run.get('candidate'):
                chips.append(f"후보 {version(run['candidate'])}")
            if run.get('decision'):
                chips.append(html.escape(DECISIONS.get(str(run['decision']), str(run['decision']))))
            api = {1: ' · API 확인', 0: ' · API 불일치'}.get(run.get('api_ok'), '')
            if run.get('champion'):
                chips.append(f"운영 {version(run['champion'])}{api}")
            tail = ''
        else:
            tail = "<span class='chip wait'>재학습 기록 없음</span>"
        line = ' → '.join(f"<span class='chip'>{chip}</span>" for chip in chips) + (f' → {tail}' if tail else '')
        out.append(f"<div class='dz-link'><small>배치 {html.escape(str(c['batch']))} · {kst(c['ts'])}</small><div>{line}</div></div>")
    return ''.join(out) or "<div class='dz-link'><small>감지된 검사가 없습니다.</small></div>"


def threshold_table(checks):
    """기준 모델별 패턴 임계값 (같은 기준 모델의 검사에서 기록된 값)."""
    by_model = {}
    for c in checks:
        if c['items'].empty:
            continue
        key = version(c['baseline'])
        for _, item in c['items'].iterrows():
            by_model.setdefault(key, {})[item['name']] = item['threshold']
    if not by_model:
        return ''
    models = list(by_model)
    names = list(dict.fromkeys(n for m in models for n in by_model[m]))
    head = ''.join(f"<th class='n'>{'기준 모름' if m == '—' else html.escape(m)}</th>" for m in models)
    body = ''.join(f"<tr><td>{html.escape(n)}</td>" + ''.join(
        f"<td class='n'>{'—' if by_model[m].get(n) is None else f'{by_model[m][n]:.4f}'}</td>" for m in models) + '</tr>' for n in names)
    return f"<table class='dz-table small'><tr><th>패턴별 임계값</th>{head}</tr>{body}</table>"


DRIFT_CSS = """<style>
.dz { font-weight: 600; white-space: nowrap; } .dz.hit { color: #e03131; } .dz.ok { color: #1c7ed6; } .dz.unk { color: #868e96; }
.dz-table { width: 100%; border-collapse: collapse; font-size: .8rem; }
.dz-table th { font-size: .72rem; color: #868e96; font-weight: 600; text-align: left; padding: 4px 6px; border-bottom: 1px solid #dee2e6; }
.dz-table td { padding: 7px 6px; border-bottom: 1px solid #f1f3f5; vertical-align: middle; }
.dz-table td small { display: block; color: #868e96; font-size: .66rem; line-height: 1.2; max-width: 230px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.dz-table .n { text-align: right; white-space: nowrap; }
.dz-table td.bar { min-width: 160px; } .dz-table td.bar span { font-size: .74rem; }
.dz-table .track { position: relative; display: inline-block; width: calc(100% - 44px); height: 12px; vertical-align: middle; }
.dz-table .track i { position: absolute; left: 0; top: 0; bottom: 0; border-radius: 2px; }
.dz-table .track em { position: absolute; top: -4px; bottom: -4px; border-left: 1px dashed #495057; }
.dz-table.small { font-size: .78rem; margin-top: 8px; } .dz-table.small td { padding: 4px 6px; }
.st-key-panel-drift-evidence .dz-sum { margin-top: 4px; }
.st-key-kpi-drift [data-testid='stMetricValue'] { font-weight: 700; font-size: 1.6rem; }
.dz-sum { padding: 8px 12px; border: 1px solid #dee2e6; border-radius: 6px; font-size: .8rem; line-height: 1.35; }
.dz-sum span { color: #868e96; font-size: .74rem; }
.dz-foot { color: #868e96; font-size: .7rem; margin-top: 4px; }
.dz-table.rec td { padding: 6px 6px; } .dz-table.rec th { padding: 5px 6px; }
.dz-trend { width: 100%; border-collapse: collapse; font-size: .78rem; table-layout: fixed; line-height: 1.3; }
.dz-trend th, .dz-trend td { text-align: center; padding: 4px 4px; border-bottom: 1px solid #f1f3f5; }
.dz-trend th { font-size: .74rem; color: #495057; }
.dz-trend .rh { text-align: left; width: 26%; color: #495057; font-weight: 500; }
.dz-trend .rh small { display: block; color: #868e96; font-size: .66rem; }
.dz-trend td.hit { font-weight: 700; color: #212529; } .dz-trend td.dim { color: #adb5bd; }
.dz-trend .colbox { position: relative; height: 56px; width: 22px; margin: 0 auto; }
.dz-trend .colbox i { position: absolute; bottom: 0; left: 0; right: 0; border-radius: 2px 2px 0 0; }
.dz-trend .colbox em { position: absolute; left: -40px; right: -40px; border-top: 1px dashed #868e96; }
.dz-link { margin-bottom: 8px; } .dz-link small { color: #868e96; font-size: .72rem; }
.chip { display: inline-block; border: 1px solid #ced4da; border-radius: 6px; padding: 1px 8px; font-size: .76rem; margin: 2px 0; white-space: nowrap; }
.chip.wait { border-style: dashed; color: #868e96; }
</style>"""


def drift_tab():
    """드리프트 탭 (12/22 시안): 카드 5개 → 패턴별 근거 · 배치별 추이 → 검사 기록 · 재학습 연결."""
    L = layout()
    try:
        total, rows = live.read_table(db_path(), 'drift', 1000)
        _, item_rows = live.read_optional(db_path(), 'drift_items', 5000)
        _, retrains = live.read_optional(db_path(), 'retrain_runs', 200)
    except Exception as error:      # noqa: BLE001
        db_error(error)
        return
    st.markdown(DRIFT_CSS, unsafe_allow_html=True)
    unit = '배치'
    if rows and 'batch' not in rows[0] and 'day' in rows[0]:      # 12/22 이전 일차 DB: 배치와 다른 값이라 "일차"로 적는다  day-ok
        rows, unit = [{**row, 'batch': row.get('day')} for row in rows], '일차'  # day-ok: 12/22 이전 일차 DB 를 "일차"로 읽기만 함
    patterns = drift_patterns(item_rows)
    checks = drift_checks(rows, patterns, retrains)
    last = checks[-1] if checks else None
    with st.container(key='kpi-drift'):
        cols = kpi_columns(L, 5)
        verdict = None if last is None or last['detected'] is None else (':red[●] 드리프트' if last['detected'] else ':blue[●] 정상')
        cols[0].metric('마지막 판정', verdict or '—', border=True, height=L.kpi,
                       delta=f"{unit} {last['batch']} · {kst(last['ts'])}" if last else None, delta_color='off', delta_arrow='off')
        cols[1].metric('넘은 패턴', '—' if not last or last['count'] is None else f"{last['count']} / {last['judged']}", border=True,
                       height=L.kpi, delta=f'{DRIFT_MIN_EXCEEDED}개 이상이면 드리프트', delta_color='off', delta_arrow='off')
        names = last['names'] if last else None
        cols[2].metric('넘은 패턴 이름', '—' if names is None else (' · '.join(names) or '없음'), border=True, height=L.kpi,
                       delta='마지막 검사 기준' if last else None, delta_color='off', delta_arrow='off')
        batches = [str(c['batch']) for c in checks]
        cols[3].metric('검사 횟수', num(total), border=True, height=L.kpi,
                       delta=f'{unit} {batches[0]} ~ {batches[-1]}' if batches else None, delta_color='off', delta_arrow='off')
        hits = [c for c in checks if c['detected']]
        cols[4].metric('드리프트 감지', num(len(hits)) if checks else '—', border=True, height=L.kpi,
                       delta=', '.join(f"{unit} {c['batch']}" for c in hits) or None, delta_color='off', delta_arrow='off')
    if not checks:
        with st.container(key='main-drift'):
            empty('드리프트 검사 기록이 없습니다.')
        return
    with st.container(key='main-drift'):
        left, right = st.columns([1.75, 1])
        with left:
            with st.container(border=True, key='panel-drift-evidence', height=L.main, gap='xxsmall'):
                labels = {c['order']: f"검사: {unit} {c['batch']} · {kst(c['ts'])}" for c in checks}
                head, choose = st.columns([2.6, 1], vertical_alignment='top')
                head.markdown("<div class='panel-head' style='height:38px'><div class='panel-title'>패턴별 근거</div>"
                              "<div class='panel-note'>주요 패턴 4개의 블록 비율을 기준 모델이 학습한 블록과 비교 · 거리는 Jensen-Shannon 거리 · "
                              "자료: drift_items 표</div></div>", unsafe_allow_html=True)
                pick = choose.selectbox('검사', list(labels)[::-1], format_func=labels.get, label_visibility='collapsed', key='drift_pick')
                check = next(c for c in checks if c['order'] == pick)
                with st.container(height=max(80, L.main - 128), border=False):
                    if check['items'].empty:
                        empty('이 검사의 패턴별 결과(drift_items)가 없습니다.')
                    else:
                        st.markdown(evidence_table(check), unsafe_allow_html=True)
                st.markdown(evidence_summary(check), unsafe_allow_html=True)
        with right:
            with panel('drift-trend', f'{unit}별 추이', '검사마다 넘은 패턴 수와 패턴별 초과 여부 · 자료: drift, drift_items 표', height=L.main):
                with st.container(height=_inner[0], border=False):
                    st.markdown(trend_table(checks[-6:], unit), unsafe_allow_html=True)
    sub = max(MIN_SUB, L.sub) - REF_ROW   # 다른 탭과 같은 전체 높이 (참고 자료 줄만큼 뺌) · 넘치는 검사 기록·임계값 표는 칸 안에서 스크롤
    with st.container(key='sub-drift'):
        a, b = st.columns([1.75, 1])
        with a:
            with panel('drift-table', '검사 기록', '최신순 · 넘은 패턴 = drift_items(없으면 drift_share × 4) · 최대 1,000건', height=sub):
                with st.container(height=_inner[0], border=False):
                    st.markdown(record_table(checks, unit), unsafe_allow_html=True)
        with b:
            with panel('drift-retrain', '재학습 연결', '감지된 뒤 일어난 일 · 자료: retrain_runs 표, 임계값은 drift_items', height=sub):
                with st.container(height=_inner[0], border=False):
                    st.markdown(retrain_links(checks, retrains or []) + threshold_table(checks), unsafe_allow_html=True)
    with st.container(key='ref-drift'):
        reference_popover(rows, unit, checks)


REF_ROW = 56     # 드리프트 탭 맨 아래 '참고 자료' 줄


def reference_popover(rows, unit, checks):
    """판정에 쓰지 않는 참고 자료: Evidently 리포트 내려받기 · 성능 관측(재현율·예측/실제 이상률)."""
    with st.expander('**참고 자료** · 판정에 쓰지 않는 값 · Evidently 리포트 · 성능 관측(재현율, 예측 이상률, 실제 이상률)', expanded=False):
        perf = pd.DataFrame([{unit: c['batch'], '검사 시각': kst(c['ts']), '재현율': c['recall'],
                              '예측 이상률': c['pred_rate'], '실제 이상률': c['true_rate']} for c in checks[::-1]])
        for key in ('재현율', '예측 이상률', '실제 이상률'):
            perf[key] = pd.to_numeric(perf[key], errors='coerce').where(lambda s: s.between(0, 1))
        st.dataframe(perf, hide_index=True, width='stretch', column_config={
            key: st.column_config.NumberColumn(format='percent') for key in ('재현율', '예측 이상률', '실제 이상률')})
        reports = {row['report_path']: row for row in rows if row.get('report_path')}
        if not reports:
            st.caption('리포트 경로가 기록된 검사가 없습니다.')
            return
        chosen = st.selectbox('리포트', list(reports), key='drift_report_pick',
                              format_func=lambda key: f"{unit} {reports[key]['batch']} · {kst(reports[key].get('ts'))}")
        directory = os.getenv('DASHBOARD_REPORTS_DIR', str(Path(__file__).resolve().parents[1] / 'reports'))
        try:
            page = read_report(chosen, directory)
            st.download_button('HTML 리포트 내려받기', page, file_name=Path(chosen.replace('\\', '/')).name,
                               mime='text/html', key='drift_report_download', width='stretch')
        except (ValueError, OSError, UnicodeError) as error:
            st.warning(f'리포트를 읽지 못했습니다 ({type(error).__name__}).')
