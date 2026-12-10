"""Streamlit dashboard shell. Run: streamlit run dashboard/app.py"""
import hmac
import json
import os
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard.catalog import FIELD_LABELS, KINDS, PARTS
from dashboard.storage import BOOLEAN, MAX_BYTES, Registry, normalize, parse_table, validate_mapping

st.set_page_config(page_title='HDFS · 파트별 데이터 허브', page_icon='📊', layout='wide')


def check_access():
    password = os.getenv('DASHBOARD_PASSWORD', '')
    if not password or st.session_state.get('authenticated'):
        return
    st.title('프로젝트 대시보드')
    with st.form('login'):
        submitted = st.text_input('팀 접속 비밀번호', type='password')
        if st.form_submit_button('접속'):
            if hmac.compare_digest(submitted.encode(), password.encode()):
                st.session_state.authenticated = True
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
        name = st.text_input('데이터 이름', placeholder='예: 5일차 판정 결과', key=f'name_{part}_{kind}')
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
        match = next((column for column in columns if column.casefold().replace('_', '') == field.casefold().replace('_', '')), '')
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
    st.caption(f"{KINDS[kind][0]} · {metadata['original_name']} · 등록 시각(UTC) {metadata['uploaded_at']}")
    if metadata['note']:
        st.caption(metadata['note'])
    st.caption('선택한 등록 파일 기준 · 서버의 라이브 상태가 아닙니다.')
    if kind == 'predictions':
        one, two, three = st.columns(3)
        one.metric('등록 판정', f'{len(frame):,}건')
        known = frame['is_anomaly'].dropna()
        two.metric('이상 판정', f'{int(known.sum()):,}건')
        three.metric('판정 비율', f'{known.mean():.1%}' if len(known) else '—')
        if 'day' in frame and frame['day'].notna().any():
            st.bar_chart(frame.groupby('day', dropna=True)['is_anomaly'].sum().rename('예측 이상 건수'))
    elif kind == 'experiments':
        metrics = [column for column in ['f1', 'precision', 'recall', 'pr_auc'] if column in frame]
        if metrics:
            st.bar_chart(frame.set_index('model_name')[metrics])
    elif kind == 'drift':
        st.caption('데이터 드리프트 열 비율 · 기획 기준 0.25 (팀 환경에서 재검증 필요)')
        if frame['day'].duplicated().any():
            st.info('같은 일차의 검사 기록이 여러 개 있어 표로 표시합니다.')
        else:
            values = frame.set_index('day')[['drift_share']].copy()
            values['기획 기준'] = 0.25
            st.line_chart(values)
    elif kind == 'dag_runs':
        st.caption('파일에 담긴 실행 상태입니다. Airflow의 현재 상태를 직접 조회하지 않습니다.')
    st.dataframe(frame.head(100), hide_index=True, use_container_width=True)
    st.caption(f'앞 {min(len(frame), 100):,}행 표시 / 전체 {len(frame):,}행')
    with st.expander('이 파일의 열 연결 설정'):
        mapping = json.loads(metadata['mapping'])
        st.dataframe([{'화면 항목': FIELD_LABELS[key], '원본 열': value} for key, value in mapping.items()],
                     hide_index=True, use_container_width=True)


def main():
    check_access()
    with st.sidebar:
        st.markdown('### HDFS · 데이터 허브')
        part = st.radio('파트별 메뉴', list(PARTS), format_func=lambda value: PARTS[value])
        st.divider()
        st.caption('각 파트의 결과를 서버 한곳에 모읍니다.')
        st.caption('현재 단계: 파일 등록·표시 틀')
    st.title(PARTS[part])
    st.caption('데이터 종류 지정 → 열 의미 연결 → 서버 등록 → 화면 반영')
    registry = Registry(os.getenv('DASHBOARD_DATA_DIR', 'storage/dashboard'))
    registered = registry.list(part)
    a, b, c = st.columns(3)
    a.metric('등록 데이터', f'{len(registered)}개')
    b.metric('등록 행 수', f"{sum(row['row_count'] for row in registered):,}행")
    c.metric('외부 서비스 연결', '미연결')
    if message := st.session_state.pop('saved_notice', None):
        st.success(message)
    view, settings = st.tabs(['등록 데이터 보기', '데이터 추가·설정'])
    with view:
        if not registered:
            st.info('이 파트에 등록한 데이터가 없습니다. 데이터 추가·설정에서 시작해 주세요.')
            st.markdown('#### 이 파트가 받을 데이터')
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
    with settings:
        register_data(registry, part)


if __name__ == '__main__':
    main()
