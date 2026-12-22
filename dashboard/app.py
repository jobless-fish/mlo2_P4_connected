"""Streamlit dashboard shell. Run: streamlit run dashboard/app.py"""
import hmac
import json
import os
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard import demo_screen, hub_auth
from dashboard.catalog import FIELD_ALIASES, FIELD_LABELS, KINDS, PARTS
from dashboard.storage import BOOLEAN, MAX_BYTES, Registry, normalize, parse_table, validate_mapping
from dashboard.live import read_replay_state, display_time
from dashboard import screens, stream_monitor, stream_screens

st.set_page_config(page_title='HDFS · 운영 대시보드', page_icon='📊', layout='wide', initial_sidebar_state='collapsed')


LOGIN_COOKIE = 'dash_login'
LOGIN_HOURS = 12


def login_token(password, day=None):
    """비밀번호로 만든 그날의 서명값. 쿠키에는 비밀번호 대신 이 값만 남는다 (비밀번호가 바뀌면 무효)."""
    import time
    day = day or time.strftime('%Y-%m-%d', time.gmtime())
    return hmac.new(password.encode(), f'dashboard-login:{day}'.encode(), 'sha256').hexdigest()


def remembered(password):
    """새로고침(창 크기 맞춤 포함)해도 로그인이 풀리지 않게, 오늘·어제 서명값 쿠키를 받아 준다."""
    import time
    try:
        value = st.context.cookies.get(LOGIN_COOKIE)
    except AttributeError:
        return False
    if not isinstance(value, str) or not value:
        return False
    return any(hmac.compare_digest(value, login_token(password, time.strftime('%Y-%m-%d', time.gmtime(time.time() - 86400 * back))))
               for back in (0, 1))


def remember_login(password):
    st.html(f"<script>(window.parent.document||document).cookie='{LOGIN_COOKIE}={login_token(password)}; path=/; "
            f"max-age={LOGIN_HOURS * 3600}; SameSite=Lax';</script>", unsafe_allow_javascript=True, width=1)


def check_access():
    password = os.getenv('DASHBOARD_PASSWORD', '')
    if not password or st.session_state.get('authenticated'):
        if password and st.session_state.pop('remember_login', False):
            remember_login(password)
        return
    if remembered(password):
        st.session_state.authenticated = True
        return
    if hub_auth.verify(hub_auth.header_token(), password):   # 뷰엉이 허브 로그인으로 들어옴: 다시 묻지 않음
        st.session_state.authenticated = True
        return
    st.title('프로젝트 대시보드')
    with st.form('login'):
        submitted = st.text_input('팀 접속 비밀번호', type='password')
        if st.form_submit_button('접속'):
            if hmac.compare_digest(submitted.encode(), password.encode()):
                st.session_state.authenticated = True
                st.session_state.remember_login = True
                st.rerun()
            st.error('비밀번호를 확인해 주세요.')
    st.stop()


def register_data(registry, part):
    st.subheader('데이터 등록')
    st.caption('파일마다 데이터 종류와 열의 의미를 설정합니다. 등록한 파일·설정은 서버에 저장됩니다.')
    kinds = [key for key, value in KINDS.items() if value[1] == part]
    kind = st.selectbox('데이터 종류', kinds, format_func=lambda key: KINDS[key][0], key=f'kind_{part}')
    left, right = st.columns(2)
    with left:
        name = st.text_input('데이터 이름', placeholder='예: 배치 1 판정 결과', key=f'name_{part}_{kind}')
        uploaded = st.file_uploader('파일 선택 · CSV / JSON', type=['csv', 'json'],
                                    max_upload_size=MAX_BYTES // 1024 // 1024, key=f'file_{part}_{kind}')
    with right:
        encoding = st.selectbox('문자 인코딩', ['utf-8-sig', 'cp949'], key=f'enc_{part}_{kind}')
        delimiter = st.selectbox('CSV 구분자', [',', '\t', ';'],
                                 format_func=lambda value: {',': '쉼표 (,)', '\t': '탭', ';': '세미콜론 (;)'}[value],
                                 key=f'delim_{part}_{kind}')
    note = st.text_input('설명·대상 배치', placeholder='선택 사항', key=f'note_{part}_{kind}')
    if uploaded is None:
        st.info('데이터를 선택하면 열 연결 설정과 미리보기가 나타납니다.')
        return
    raw = uploaded.getvalue()
    try:
        columns, records = parse_table(raw, Path(uploaded.name).suffix, encoding, delimiter)
    except ValueError as error:
        st.error(str(error))
        return
    st.caption(f'{len(records):,}행 · {len(columns)}열 · 파일 상한 {MAX_BYTES // 1024 // 1024}MB')
    st.markdown('#### 열 연결')
    required, optional = KINDS[kind][2:]
    mapping, bool_values = {}, {}
    for index, field in enumerate(required + optional):
        options = [''] + columns
        names = {name.casefold().replace('_', '') for name in [field] + FIELD_ALIASES.get(field, [])}
        match = next((column for column in columns if column.casefold().replace('_', '') in names), '')
        selected = st.selectbox(
            f'{FIELD_LABELS[field]} ({field})' + (' · 필수' if field in required else ' · 선택'),
            options, index=options.index(match), format_func=lambda value: value or '연결하지 않음',
            key=f'map_{part}_{kind}_{uploaded.file_id}_{index}',
        )
        if selected:
            mapping[field] = selected
            if field in BOOLEAN:
                values = [str(row.get(selected, '')).strip() for row in records[:1000]]
                samples = list(dict.fromkeys(value for value in values if value))[:6]
                st.caption('파일 값 예시: ' + ', '.join(samples))
                a, b = st.columns(2)
                default_true, default_false = ('true', 'false') if {'true', 'false'} & {value.casefold() for value in samples} else ('1', '0')
                with a:
                    true = st.text_input('이상 / 감지에 해당하는 값', value=default_true,
                                         key=f'true_{part}_{kind}_{uploaded.file_id}_{field}')
                with b:
                    false = st.text_input('정상 / 미감지에 해당하는 값', value=default_false,
                                          key=f'false_{part}_{kind}_{uploaded.file_id}_{field}')
                bool_values[field] = {'true': true, 'false': false}
    with st.expander('원본 미리보기 · 앞 20행', expanded=True):
        st.dataframe(pd.DataFrame(records[:20]), hide_index=True, use_container_width=True)
    if st.button('연결 확인', key=f'validate_{part}'):
        try:
            validate_mapping(kind, columns, mapping, bool_values)
            preview = normalize(records, mapping, bool_values)
            st.dataframe(pd.DataFrame(preview[:20]), hide_index=True, use_container_width=True)
            st.success('열 연결과 값 형식을 확인했습니다. 등록하면 서버에 저장됩니다.')
        except ValueError as error:
            st.error(str(error))
    if st.button('서버에 등록', type='primary', key=f'save_{part}'):
        try:
            registry.save(part=part, kind=kind, name=name, filename=uploaded.name, raw=raw,
                          mapping=mapping, bool_values=bool_values, encoding=encoding,
                          delimiter=delimiter, note=note)
            st.session_state['saved_notice'] = '데이터와 열 설정을 서버에 저장했습니다.'
            st.rerun()
        except (ValueError, OSError) as error:
            st.error(str(error))


def render_dataset(metadata, records):
    kind = metadata['kind']
    frame = pd.DataFrame(records)
    st.subheader(metadata['name'])
    st.caption(f"{KINDS[kind][0]} · {metadata['original_name']} · 등록 시각(KST) {display_time(metadata['uploaded_at'])}")
    if metadata['note']:
        st.caption(metadata['note'])
    st.caption('선택한 등록 파일 기준 · 서버의 라이브 상태가 아닙니다.')
    if kind == 'predictions':
        one, two, three = st.columns(3)
        one.metric('등록 판정', f'{len(frame):,}건')
        known = frame['is_anomaly'].dropna()
        two.metric('이상 판정', f'{int(known.sum()):,}건')
        three.metric('판정 비율', f'{known.mean():.1%}' if len(known) else '—')
        if 'batch' in frame and frame['batch'].notna().any():
            st.bar_chart(frame.groupby('batch', dropna=True)['is_anomaly'].sum().rename('예측 이상 건수'))
    elif kind == 'experiments':
        metrics = [column for column in ['f1', 'precision', 'recall', 'pr_auc'] if column in frame]
        if metrics:
            st.bar_chart(frame.set_index('model_name')[metrics])
    elif kind == 'drift':
        st.caption('선택한 파일의 데이터 드리프트 열 비율')
        if frame['batch'].duplicated().any():
            st.info('같은 배치의 검사 기록이 여러 개 있어 표로 표시합니다.')
        else:
            values = frame.set_index('batch')[['drift_share']].copy()
            st.line_chart(values)
    elif kind == 'dag_runs':
        st.caption('파일에 담긴 실행 상태입니다. Airflow의 현재 상태를 직접 조회하지 않습니다.')
    elif kind == 'stream_comparison':
        metrics = [c for c in ['block_f1', 'block_recall', 'block_precision'] if c in frame]
        if metrics:
            st.bar_chart(frame.set_index('config')[metrics])
    elif kind == 'stream_thresholds':
        for column, title in (('false_alerts_per_1k_normal', '정상 1,000개당 오경보 (게이트 40 이하)'), ('cost', '비용')):
            if column in frame and frame['threshold'].notna().any():
                st.caption(title)
                st.line_chart(frame.dropna(subset=['threshold']).pivot_table(index='threshold', columns='config', values=column))
    elif kind == 'stream_types':
        if 'recall' in frame:
            st.bar_chart(frame.set_index('type')[['recall']])
    elif kind == 'stream_error_cases':
        st.bar_chart(frame['case_kind'].value_counts().rename('사례 수'))
    st.dataframe(frame.head(100), hide_index=True, use_container_width=True)
    st.caption(f'앞 {min(len(frame), 100):,}행 표시 / 전체 {len(frame):,}행')
    with st.expander('이 파일의 열 연결 설정'):
        mapping = json.loads(metadata['mapping'])
        st.dataframe([{'화면 항목': FIELD_LABELS[key], '원본 열': value} for key, value in mapping.items()],
                     hide_index=True, use_container_width=True)


STREAM_TABS = ['실시간', '블록', '누적', '모델', '자동화', '드리프트', '등록 파일']
TABS = ['실시간', '누적', '모델', '자동화', '드리프트', '시연', '등록 파일']


def registered_files():
    st.caption('보조 기능 · 파트별 결과 파일을 서버에 등록하고 조회합니다. 서버의 라이브 상태가 아닙니다.')
    registry = Registry(os.getenv('DASHBOARD_DATA_DIR', 'storage/dashboard'))
    left, right = st.columns([1, 3])
    with left:
        part = st.radio('파트', list(PARTS), format_func=lambda value: PARTS[value], key='file_part')
        registered = registry.list(part)
        st.metric('등록 데이터', f'{len(registered)}개')
        st.metric('등록 행 수', f"{sum(row['row_count'] for row in registered):,}행")
        mode = st.radio('작업', ['등록 데이터 보기', '데이터 추가·설정'], key='file_mode')
    with right:
        if message := st.session_state.pop('saved_notice', None):
            st.success(message)
        if mode == '데이터 추가·설정':
            register_data(registry, part)
        elif not registered:
            st.info('이 파트에 등록한 데이터가 없습니다. 데이터 추가·설정에서 시작해 주세요.')
            for value in KINDS.values():
                if value[1] == part:
                    st.write('• ' + value[0])
        else:
            by_id = {row['id']: row for row in registered}
            identifier = st.selectbox('표시할 데이터', list(by_id),
                                      format_func=lambda key: f"{by_id[key]['name']} · {KINDS[by_id[key]['kind']][0]}",
                                      key=f'view_{part}')
            try:
                metadata, records = registry.load(identifier)
                render_dataset(metadata, records)
            except (ValueError, OSError) as error:
                st.error(f'등록 파일을 읽지 못했습니다: {error}')


def topbar():
    from datetime import datetime, timezone
    with st.container(key='topbar'):
        title, status, options = st.columns([2.3, 3.2, 1.2], vertical_alignment='center')
        title.markdown('#### HDFS 로그 이상 탐지 · 운영 대시보드')
        notes = [f"조회 {display_time(datetime.now(timezone.utc).isoformat())[11:19]} KST"]
        if stream_monitor.is_stream(screens.db_path()):
            notes.append('로그 단위 표(raw_logs·block_state) 기준 화면')
        if replay := read_replay_state():
            notes.append(replay)
        if notice := os.getenv('DASHBOARD_DATA_NOTICE', ''):
            notes.append('⚠ ' + notice)
        status.caption(' · '.join(notes))
        with options.popover('화면 설정', icon=':material/tune:', width='stretch'):
            st.radio('실시간 범위', [30, 60, 180], index=1, format_func=lambda m: f'최근 {m}분', key='rt_minutes', horizontal=True)
            st.radio('집계 간격', [30, 60, 300], index=1, format_func=lambda s: f'{s}초' if s < 60 else f'{s // 60}분',
                     key='rt_bucket', horizontal=True)
            st.toggle('자동 갱신 (15초)', value=True, key='auto_refresh')
            if st.button('지금 새로 조회', icon=':material/refresh:', width='stretch'):
                st.cache_data.clear()
                st.rerun()
            if url := os.getenv('DASHBOARD_PUBLIC_URL', ''):
                st.link_button('팀 공동 접속 주소', url)
            st.caption('DB 저장은 UTC · 화면 표시는 KST · 미확인 값은 0으로 채우지 않습니다.')


def main():
    check_access()
    screens.css()
    topbar()
    every = '15s' if st.session_state.get('auto_refresh', True) else None
    minutes = st.session_state.get('rt_minutes', 60)
    bucket = st.session_state.get('rt_bucket', 60)
    if stream_monitor.is_stream(screens.db_path()):
        stream_main(every, minutes, bucket)
        return
    tabs = st.tabs(TABS, key='tab', on_change='rerun')
    with tabs[0]:
        if tabs[0].open:
            st.fragment(run_every=every)(screens.realtime_tab)(minutes, bucket)
    with tabs[1]:
        if tabs[1].open:
            st.fragment(run_every=every)(screens.cumulative_tab)()
    with tabs[2]:
        if tabs[2].open:
            screens.model_tab()
    with tabs[3]:
        if tabs[3].open:
            st.fragment(run_every=every)(screens.automation_tab)()
    with tabs[4]:
        if tabs[4].open:
            screens.drift_tab()
    with tabs[5]:
        if tabs[5].open:
            st.fragment(run_every='3s' if every else None)(demo_screen.demo_tab)()
    with tabs[6]:
        if tabs[6].open:
            with st.container(key='full-files'):
                registered_files()


def stream_main(every, minutes, bucket):
    """운영 DB에 로그 단위 표(raw_logs·block_state)가 있을 때의 탭 구성."""
    tabs = st.tabs(STREAM_TABS, key='tab', on_change='rerun')
    with tabs[0]:
        if tabs[0].open:
            st.fragment(run_every=every)(stream_screens.realtime_tab)(minutes, bucket)
    with tabs[1]:
        if tabs[1].open:
            st.fragment(run_every=every)(stream_screens.blocks_tab)()
    with tabs[2]:
        if tabs[2].open:
            st.fragment(run_every=every)(stream_screens.cumulative_tab)()
    with tabs[3]:
        if tabs[3].open:
            screens.model_tab(health=stream_screens.health() or {'error': 'API_HEALTH_URL 미설정'})
    with tabs[4]:
        if tabs[4].open:
            st.fragment(run_every=every)(screens.automation_tab)()
    with tabs[5]:
        if tabs[5].open:
            screens.drift_tab()
    with tabs[6]:
        if tabs[6].open:
            with st.container(key='full-files'):
                registered_files()

if __name__ == '__main__':
    main()
