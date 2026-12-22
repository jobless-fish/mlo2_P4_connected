import unittest
from unittest import mock

from dashboard import app


class LoginCookieTest(unittest.TestCase):
    def test_token_depends_on_password_and_day(self):
        self.assertNotEqual(app.login_token('a', '2026-12-22'), app.login_token('b', '2026-12-22'))
        self.assertNotEqual(app.login_token('a', '2026-12-22'), app.login_token('a', '2026-12-23'))

    def test_remembered_accepts_today_rejects_wrong_or_missing(self):
        token = app.login_token('pw')
        with mock.patch.object(app.st, 'context') as context:
            context.cookies = {app.LOGIN_COOKIE: token}
            self.assertTrue(app.remembered('pw'))
            self.assertFalse(app.remembered('other'))
            context.cookies = {}
            self.assertFalse(app.remembered('pw'))


if __name__ == '__main__':
    unittest.main()
