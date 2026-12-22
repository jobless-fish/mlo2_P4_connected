"""실시간 조회 결과의 그래프·MLflow 평가 자료·공유 드리프트 리포트 표시."""
import io
import os
from html import escape
from pathlib import Path

import pandas as pd
import streamlit as st
import streamlit.components.v1 as components

from dashboard.charts import prediction_batches, probability_histogram, drift_history, read_report
from dashboard.live import read_evaluation_artifacts, read_alert_history, display_time


def kst_axis_ms(value):
    """KST 벽시계를 UTC 축에 그려 브라우저 시간대와 관계없이 같은 눈금을 표시한다.

    그래프 전용 좌표이며 실제 시각은 +09:00 문자열로 툴팁에 보존한다.
    DB 조회·집계 경계에는 사용하지 않는다.
    """
    return pd.Timestamp(display_time(value)).tz_localize(None).value // 1_000_000


def render_alert_history(path):
    st.subheader('시간별 경보율·롤백 기록')
    interval = st.selectbox('경보율 집계 간격', [60, 30],
                            format_func=lambda seconds: f'{seconds}초', key='alert_interval')
    try:
        alert_rate = float(os.getenv('ALERT_RATE') or '0.04')
        rollback_rate = float(os.getenv('ROLLBACK_RATE') or '0.15')
        if not 0 <= alert_rate < rollback_rate <= 1:
            raise ValueError('기준값 범위')
        history = read_alert_history(path, interval)
    except Exception as error:
        st.error(f'경보율 조회 실패 ({type(error).__name__}). DB·표·기준값 설정을 확인해 주세요.')
        return
    if history['invalid_timestamps']:
        st.warning(f"시각 미확인 판정 {history['invalid_timestamps']:,}행은 시간 집계에서 제외했습니다.")
    if not history['buckets']:
        st.info('시간 집계가 가능한 판정 기록이 없습니다.')
        return
    # 조회 결과는 UTC 집계 그대로 유지하고 화면용 복사본만 KST로 바꾼다.
    history = dict(history, **{key: display_time(history[key]) for key in ('start', 'end', 'latest')},
        rollbacks=[dict(row, ts=display_time(row['ts']), kst_axis=kst_axis_ms(row['ts']))
                   for row in history['rollbacks']])
    st.caption(f"마지막 판정·롤백 기록 기준 최근 60분 · {interval}초 구간 · KST")
    st.caption(f"표시 범위 {history['start']} ~ {history['end']} · 마지막 판정 {history['latest']}")
    st.caption('표의 최근 1,000행 제한과 별개로 해당 구간 전체를 집계합니다. 빈 구간·미확인 판정은 정상 0%로 채우지 않습니다.')
    unknown = sum(row['total'] - row['known'] for row in history['buckets'])
    if unknown:
        st.warning(f'판정 미확인 {unknown:,}행은 경보율 분모에서 제외했습니다.')
    # 끊긴 구간을 넘어 선으로 잇지 않는다.
    segment = 0
    points = []
    for row in history['buckets']:
        if row['rate'] is None:
            segment += 1
        else:
            points.append(dict(row, ts=display_time(row['ts']), kst_axis=kst_axis_ms(row['ts']), segment=segment))
    x = {'field': 'kst_axis', 'type': 'temporal', 'scale': {'type': 'utc',
         'domain': [kst_axis_ms(history['start']), kst_axis_ms(history['end'])]}, 'axis': {'title': '기록 시각 (KST)', 'format': '%H:%M:%S'}}
    layers = [{'data': {'values': points}, 'mark': {'type': 'line', 'point': True},
        'encoding': {'x': x, 'y': {'field': 'rate', 'type': 'quantitative',
            'scale': {'domain': [0, 1]}, 'axis': {'title': '이상 판정 비율', 'format': '.0%'}},
            'detail': {'field': 'segment', 'type': 'nominal'},
            'tooltip': [{'field': 'ts', 'type': 'nominal', 'title': '구간 시작 (KST)'},
                        {'field': 'rate', 'title': '경보율', 'format': '.1%'},
                        {'field': 'known', 'title': '판정 확인 건수'},
                        {'field': 'anomalies', 'title': '이상 건수'},
                        {'field': 'models', 'title': '기록된 모델 버전'}]}}]
    for label, value, color in [('알림', alert_rate, '#d97706'), ('롤백', rollback_rate, '#dc2626')]:
        layers.append({'data': {'values': [{'rate': value, 'label': f'{label} 표시 기준 {value:.0%}'}]},
            'mark': {'type': 'rule', 'strokeDash': [6, 4], 'color': color},
            'encoding': {'y': {'field': 'rate', 'type': 'quantitative'},
                         'tooltip': [{'field': 'label', 'title': '현재 설정'}]}})
    if history['rollbacks']:
        layers.append({'data': {'values': history['rollbacks']},
            'mark': {'type': 'rule', 'color': '#7c3aed', 'strokeWidth': 2},
            'encoding': {'x': x, 'tooltip': [{'field': 'ts', 'type': 'nominal', 'title': '롤백 기록 시각 (KST)'},
                                           {'field': 'message', 'title': '실제 알림 기록'}]}})
    st.vega_lite_chart({'layer': layers}, width='stretch')
    st.caption(f'현재 표시 기준: 알림 {alert_rate:.1%} · 롤백 {rollback_rate:.1%}. 과거 적용값은 아닐 수 있습니다. 실제 자동화는 최소 이상 건수·연속 주기·모델별 집계 조건도 적용합니다.')
    if history['rollback_error']:
        st.warning('롤백 기록 조회 실패 · alerts 표·열을 확인해 주세요. 롤백 없음으로 판단하지 않습니다.')
    elif history['rollbacks']:
        st.caption('보라색 세로선은 같은 구간의 alerts.kind=rollback 기록 시각입니다. 모델 태그에서 추정하지 않습니다.')
        st.dataframe(pd.DataFrame(history['rollbacks']).drop(columns='kst_axis'), hide_index=True, width='stretch')
    else:
        st.info('표시 구간에 기록된 롤백 알림이 없습니다.')


@st.cache_data(ttl=60, max_entries=20, show_spinner=False)
def evaluation_files(uri, run_id):
    return read_evaluation_artifacts(uri, run_id)


def render_models(rows, uri):
    regular = [row for row in rows if not str(row.get('purpose') or '').startswith('EXAMPLE')]
    if len(regular) != len(rows):
        if not st.checkbox('합성 검증 모델도 비교', value=not bool(regular), key='include_example_models'):
            rows = regular
    if not rows:
        st.info('선택한 조건에 해당하는 모델이 없습니다.')
        return
    frame = pd.DataFrame(rows)
    frame['모델 버전'] = frame.apply(lambda row: f"{row.get('model_type') or '모델'} · v{row['model_version']}", axis=1)
    frame = frame.set_index('모델 버전')
    scores = frame[['precision', 'recall', 'f1', 'pr_auc']].apply(pd.to_numeric, errors='coerce')
    scores = scores.where(scores.ge(0) & scores.le(1))
    st.subheader('모델별 검증 성능')
    if scores.notna().any().any():
        st.bar_chart(scores, stack=False, width='stretch')
    else:
        st.info('조회한 모델에 검증 성능 지표가 없습니다.')
    budgets = pd.to_numeric(frame['alerts_per_1k'], errors='coerce')
    budgets = budgets.where(budgets.between(0, 1000)).dropna()
    if not budgets.empty:
        st.subheader('1,000건당 이상 판정 수')
        st.bar_chart(budgets, width='stretch')
    st.caption('각 모델 버전이 MLflow에 기록한 검증 결과입니다. 지표가 없는 값은 0으로 보충하지 않습니다.')
    st.subheader('모델 평가 자료')
    options = {row['model_version']: row for row in rows}
    selected = st.selectbox('평가 자료를 볼 모델 버전', list(options),
                           format_func=lambda key: f"v{key} · {options[key]['alias'] or '별칭 없음'} · {options[key].get('purpose') or '목적 미기록'}",
                           key='evaluation_version')
    row = options[selected]
    if not row.get('run_id'):
        st.info('이 버전에는 연결된 MLflow 실행이 없습니다.')
        return
    st.caption(f"선택 버전 v{selected} · 실행 {row['run_id']} · 해당 실행의 evaluation/ 자료")
    try:
        files = evaluation_files(uri, row['run_id'])
    except Exception as error:
        st.error(f'평가 자료 조회 실패 ({type(error).__name__}). MLflow 아티팩트 연결을 확인해 주세요.')
        return
    for column, (name, title) in zip(st.columns(2), [('confusion_matrix.png', '혼동행렬'),
                                                     ('feature_importance.png', '특징 중요도 이미지')]):
        with column:
            st.markdown('#### ' + title)
            if name in files:
                if not files[name].startswith(b'\x89PNG\r\n\x1a\n'):
                    st.warning(f'{title} 파일이 PNG 형식이 아닙니다.')
                    continue
                st.image(files[name], caption=f'v{selected} · {title}', width='stretch')
            else:
                st.info(f'선택한 실행에 {title} 자료가 없습니다.')
    if 'feature_importance.csv' in files:
        try:
            importance = pd.read_csv(io.BytesIO(files['feature_importance.csv']), index_col=0)
            values = pd.to_numeric(importance['importance'], errors='coerce').dropna()
            values = values[values.ge(0)].sort_values(ascending=False).head(29)
            if not values.empty:
                st.subheader('이벤트별 특징 중요도')
                st.bar_chart(values, horizontal=True, width='stretch')
        except (ValueError, KeyError, pd.errors.ParserError):
            st.warning('특징 중요도 CSV의 importance 열을 읽을 수 없습니다.')
    if 'recall_by_anomaly_type.csv' in files:
        try:
            recall = pd.read_csv(io.BytesIO(files['recall_by_anomaly_type.csv']), index_col=0)
            values = pd.to_numeric(recall['recall'], errors='coerce')
            values = values[values.between(0, 1)].dropna()
            if not values.empty:
                st.subheader('이상 유형별 재현율')
                st.bar_chart(values, width='stretch')
        except (ValueError, KeyError, pd.errors.ParserError):
            st.warning('이상 유형별 재현율 CSV를 읽을 수 없습니다.')


def render_table_charts(table, rows):
    st.caption('아래 그래프는 위에서 조회한 최근 최대 1,000행 기준입니다. 전체 이력 집계가 아닙니다.')
    if table == 'predictions':
        batches = prediction_batches(rows)
        st.subheader('배치별 이상 판정 건수')
        known = batches['이상 건수'].dropna()
        if not known.empty:
            st.bar_chart(known, width='stretch')
        else:
            st.info('집계 가능한 정상·이상 판정이 없습니다.')
        rates = batches['이상 건수'] / batches['판정 확인 행'].replace(0, float('nan'))
        if rates.notna().any():
            st.subheader('배치별 이상 판정 비율')
            st.bar_chart(rates.rename('이상 비율'), width='stretch')
        unknown = int((batches['전체 행'] - batches['판정 확인 행']).sum())
        if unknown:
            st.warning(f'판정 미확인 {unknown}행은 비율의 분모와 이상 건수에서 제외했습니다.')
        histogram = probability_histogram(rows)
        if not histogram.empty:
            st.subheader('이상 확률 분포')
            st.bar_chart(histogram, width='stretch')
    elif table == 'labels':
        values = [row['label'] for row in rows if type(row.get('label')) is bool]
        if values:
            st.subheader('도착한 정답 분포')
            st.bar_chart(pd.Series({'정상': values.count(False), '이상': values.count(True)}, name='정답 건수'))
        st.caption('판정과 정답을 임의로 결합해 성능을 계산하지 않습니다.')
    elif table == 'alerts':
        frame = pd.DataFrame(rows)
        st.subheader('알림 종류별 건수')
        st.bar_chart(frame['kind'].fillna('종류 미확인').value_counts().rename('알림 건수'))
        times = pd.to_datetime(frame['ts'], utc=True, errors='coerce').dropna()
        if not times.empty:
            st.subheader('시간별 알림 건수 (KST)')
            hours = times.dt.tz_convert('Asia/Seoul').dt.strftime('%Y-%m-%d %H:00 KST')
            st.bar_chart(hours.value_counts().sort_index().rename('알림 건수'))
    elif table == 'drift':
        try:
            threshold = float(os.getenv('DRIFT_SHARE_THRESHOLD', '0.25'))
            if not 0 < threshold <= 1:
                raise ValueError
        except ValueError:
            st.error('DRIFT_SHARE_THRESHOLD 설정은 0보다 크고 1 이하여야 합니다.')
            return
        history = drift_history(rows, threshold)
        st.subheader('드리프트 검사 추이')
        if history['드리프트 열 비율'].notna().any():
            render_ratio_lines(history[['드리프트 열 비율', '현재 설정 기준값']])
        else:
            st.info('아직 숫자로 기록된 드리프트 결과가 없습니다.')
        scores = history[['재현율', '예측 이상률', '실제 이상률']]
        if scores.notna().any().any():
            st.subheader('드리프트 검사 시점의 성능 관측')
            render_ratio_lines(scores)
        st.caption('가로축은 오래된 기록부터 검사 순서입니다. 같은 배치의 여러 검사도 각각 표시합니다. 기준선은 현재 설정이며 과거 감지 판정을 변경하지 않습니다.')
        render_report(rows)


def render_report(rows):
    st.subheader('Evidently 드리프트 리포트')
    reports = {}
    for row in rows:
        if row.get('report_path'):
            reports.setdefault(row['report_path'], row)
    if not reports:
        st.info('조회한 기록에 리포트 경로가 없습니다.')
        return
    selected = st.selectbox('리포트 선택', list(reports), key='drift_report',
                           format_func=lambda key: f"배치 {reports[key]['batch']} · {reports[key].get('ts') or '시각 미확인'}")
    directory = os.getenv('DASHBOARD_REPORTS_DIR', str(Path(__file__).resolve().parents[1] / 'reports'))
    try:
        html = read_report(selected, directory)
    except (ValueError, OSError, UnicodeError) as error:
        st.warning(f'리포트를 읽지 못했습니다 ({type(error).__name__}). reports 공유 마운트와 파일 생성을 확인해 주세요.')
        return
    st.caption('공유 reports 폴더의 HTML입니다. 같은 경로를 생산자가 덮어쓴 경우 최신 파일이 표시됩니다.')
    st.caption('HTML 안의 Dataset Drift 기준은 리포트 생성 당시 Evidently 설정입니다. 위 기준선과 다르면 생성 담당자의 확인이 필요합니다. 넓은 표는 리포트 영역에서 가로로 스크롤할 수 있습니다.')
    st.download_button('HTML 리포트 내려받기', html, file_name=Path(selected.replace('\\', '/')).name,
                       mime='text/html', key='download_drift_report')
    # Evidently의 JS는 실행하되 부모 앱의 세션·DOM 접근은 허용하지 않는다.
    components.html(f'<div style="overflow-x:auto"><iframe title="Evidently report" sandbox="allow-scripts allow-downloads" '
                    f'srcdoc="{escape(html, quote=True)}" style="width:1100px;min-width:100%;height:740px;border:0"></iframe></div>',
                    height=780, scrolling=False)


def render_ratio_lines(frame):
    data = frame.reset_index().melt(id_vars='검사 순서', var_name='항목', value_name='비율')
    st.vega_lite_chart(data, {
        'mark': {'type': 'line', 'point': True},
        'encoding': {
            'x': {'field': '검사 순서', 'type': 'quantitative', 'axis': {'tickMinStep': 1}},
            'y': {'field': '비율', 'type': 'quantitative', 'scale': {'domain': [0, 1]}},
            'color': {'field': '항목', 'type': 'nominal'},
            'tooltip': [{'field': '검사 순서'}, {'field': '항목'}, {'field': '비율'}],
        },
    }, width='stretch')


def render_dag_chart(rows):
    frame = pd.DataFrame(rows)
    frame['state'] = frame['state'].fillna('상태 미확인')
    counts = frame.groupby(['dag_id', 'state']).size().unstack(fill_value=0)
    st.subheader('DAG별 실행 상태 건수')
    st.bar_chart(counts, width='stretch')
    st.caption('API가 반환한 DAG별 최근 20개 실행 기준입니다.')
