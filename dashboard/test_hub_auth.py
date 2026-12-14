"""허브 로그인으로 들어온 요청(서명 표)이면 비밀번호를 다시 묻지 않는지. 실행: python -m unittest dashboard.test_hub_auth"""
import hashlib
import hmac
import os
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

from dashboard import hub_auth

PASSWORD = 'EXAMPLE-dashboard'


def token(password=PASSWORD, exp=None):
    """허브(viewops hub/dash.py auto_token)가 만드는 것과 같은 표."""
    exp = int(time.time()) + 600 if exp is None else exp
    return f'v1.{exp}.' + hmac.new(password.encode(), f'viewops-dash|v1|{exp}'.encode(), hashlib.sha256).hexdigest()


class VerifyTests(unittest.TestCase):
    def test_accepts_only_valid_tokens(self):
        now = time.time()
        good = token()
        self.assertTrue(hub_auth.verify(good, PASSWORD))
        self.assertFalse(hub_auth.verify(good, 'other-password'))
        self.assertFalse(hub_auth.verify(good[:-1] + ('0' if good[-1] != '0' else '1'), PASSWORD))
        self.assertFalse(hub_auth.verify(token(exp=int(now) - 301), PASSWORD))         # 만료(시계 차 5분 넘음)
        self.assertTrue(hub_auth.verify(token(exp=int(now) - 200), PASSWORD))          # 시계 차 안
        self.assertFalse(hub_auth.verify(token(exp=int(now) + 7200), PASSWORD))        # 너무 먼 만료
        for bad in ('', '-', 'v1.x.y', 'v2.1.' + 'a' * 64, '{http.reverse_proxy.header.X-Viewops-Dash-Auth}'):
            self.assertFalse(hub_auth.verify(bad, PASSWORD), bad)
        self.assertFalse(hub_auth.verify(good, ''))


class LoginTests(unittest.TestCase):
    def run_app(self, header):
        with patch.dict(os.environ, {'DASHBOARD_PASSWORD': PASSWORD}), \
                patch('dashboard.hub_auth.header_token', return_value=header), \
                patch('dashboard.live.read_models', return_value=([], False)), \
                patch('dashboard.live.read_table', return_value=(0, [])):
            return AppTest.from_file(str(Path(__file__).with_name('app.py')), default_timeout=30).run()

    def test_no_header_asks_password(self):
        app = self.run_app('')
        self.assertFalse(app.exception)
        self.assertTrue(any(t.label == '팀 접속 비밀번호' for t in app.text_input))

    def test_forged_header_asks_password(self):
        app = self.run_app(token('wrong-password'))
        self.assertTrue(any(t.label == '팀 접속 비밀번호' for t in app.text_input))

    def test_hub_token_skips_password(self):
        app = self.run_app(token())
        self.assertFalse(app.exception)
        self.assertFalse(any(t.label == '팀 접속 비밀번호' for t in app.text_input))
        self.assertTrue(app.sidebar.radio)


if __name__ == '__main__':
    unittest.main()
