"""Streamlit dashboard shell. Run: streamlit run dashboard/app.py"""
import hmac
import os
import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard import demo_screen, hub_auth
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


STREAM_TABS = ['실시간', '블록', '누적', '모델', '자동화', '드리프트']
# 12/22: 실시간 탭 자리에 시연 탭을 두고, 등록 파일 탭은 뺐다 (보조 기능이라 운영 화면에서 제외)
TABS = ['시연', '누적', '모델', '자동화', '드리프트', 'API·송신']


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
            if stream_monitor.is_stream(screens.db_path()):      # 실시간 탭은 로그 단위 화면에만 있다
                st.radio('실시간 범위', [30, 60, 180], index=1, format_func=lambda m: f'최근 {m}분', key='rt_minutes', horizontal=True)
                st.radio('집계 간격', [30, 60, 300], index=1, format_func=lambda s: f'{s}초' if s < 60 else f'{s // 60}분',
                         key='rt_bucket', horizontal=True)
            st.toggle('자동 갱신 (시연 3초 · 나머지 15초)', value=True, key='auto_refresh')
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
            st.fragment(run_every='3s' if every else None)(demo_screen.demo_tab)()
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
            from dashboard import api_screen
            st.fragment(run_every=every)(api_screen.api_tab)()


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

if __name__ == '__main__':
    main()
