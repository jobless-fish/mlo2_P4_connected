"""뷰엉이 허브에 로그인해 [운영 대시보드] 탭으로 들어온 사람은 대시보드 비밀번호를 다시 묻지 않는다.

허브 관리자·리더가 허브 [운영 대시보드] 관리 카드에 이 대시보드의 DASHBOARD_PASSWORD 와 같은 비밀번호를 넣어 두면,
허브가 통과시킬 때 서버의 Caddy 가 Streamlit 요청(웹소켓 포함)에 X-Viewops-Dash-Auth 헤더를 붙인다.
  형식: v1.<만료 유닉스초>.<hex HMAC-SHA256(키=DASHBOARD_PASSWORD, 글="viewops-dash|v1|<만료>")>   (10분짜리 서명 표)
비밀번호 자체는 오가지 않는다. 내부 IP 로 바로 들어오면 이 헤더가 없으니 지금처럼 비밀번호를 묻는다.
허브 쪽 같은 확인: viewops hub/dash.py 의 auto_verify.
"""
import hashlib
import hmac
import time

HEADER = 'X-Viewops-Dash-Auth'
VALID_SEC = 600     # 허브가 주는 표의 유효 시간
SKEW_SEC = 300      # 허브 서버와 이 컴퓨터의 시계 차를 이만큼 봐준다


def verify(token, password, now=None):
    """형식·만료(시계 차 봐줌)·서명이 모두 맞으면 True."""
    now = time.time() if now is None else now
    parts = (token or '').split('.')
    if not password or len(parts) != 3 or parts[0] != 'v1' or not parts[1].isdigit() or len(parts[2]) != 64:
        return False
    exp = int(parts[1])
    if exp < now - SKEW_SEC or exp > now + VALID_SEC + SKEW_SEC:
        return False
    want = hmac.new(password.encode(), f'viewops-dash|v1|{exp}'.encode(), hashlib.sha256).hexdigest()
    return hmac.compare_digest(want, parts[2])


def header_token():
    """이 화면을 연 요청에 허브가 붙인 표. 없거나 읽을 수 없으면 ''."""
    try:
        import streamlit as st
        return st.context.headers.get(HEADER, '') or ''
    except Exception:
        return ''
