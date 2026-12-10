"""Streamlit AppTest. 실행 중인 검증 MLflow·운영 DB를 대상으로 화면을 확인한다."""
import unittest
from pathlib import Path

from streamlit.testing.v1 import AppTest


class AppTests(unittest.TestCase):
    def test_live_menus_and_file_mode(self):
        app = AppTest.from_file(str(Path(__file__).with_name('app.py')), default_timeout=30)
        app.run()
        self.assertFalse(app.exception)
        self.assertFalse(app.error)
        self.assertTrue(app.dataframe)
        for part in ('api', 'automation', 'drift'):
            app.sidebar.radio[0].set_value(part).run()
            self.assertFalse(app.exception)
            self.assertFalse(app.error)
            self.assertTrue(app.dataframe)
        app.sidebar.radio[1].set_value('등록 파일 조회·추가').run()
        self.assertFalse(app.exception)
        self.assertTrue(app.file_uploader)


if __name__ == '__main__':
    unittest.main()
