"""③ fullrun.py: 기록이 끝난 뒤 송신기를 남기지 않는다."""
import shlex
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
from common import fullrun  # noqa: E402


def _args(tmp_path, code):
    # 송신기 대신 짧은 파이썬. 뒤에 붙는 streamer/send.py 인자는 sys.argv 로 들어가 무시된다
    return SimpleNamespace(send_python=f"{shlex.quote(sys.executable)} -c {shlex.quote(code)}", send_dir=tmp_path,
                           rate=1, api="http://x", ops_db=tmp_path / "ops.db")


class _Log(list):
    def __call__(self, step, text, **kw):
        self.append(text)


@pytest.mark.parametrize("code", [
    "import time; time.sleep(60)",
    "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print('ready', flush=True); time.sleep(60)",
])
def test_running_sender_is_stopped(tmp_path, code):
    log, out = _Log(), []
    t = threading.Thread(target=lambda: out.append(fullrun.send(_args(tmp_path, code), 2, log)), daemon=True)
    t.start()
    end = time.time() + 10
    while not fullrun.SENDERS and time.time() < end:
        time.sleep(0.02)
    proc = next(iter(fullrun.SENDERS))
    time.sleep(0.5)
    assert fullrun.stop_senders(log, wait=1) == 1
    t.join(5)
    assert proc.poll() is not None and not fullrun.SENDERS
    assert out[0]["stopped"] is True            # 우리가 멈춘 것은 실패로 보지 않는다
    assert any("중간에 멈춤" in x for x in log)


def test_finished_and_failed_sender(tmp_path):
    log = _Log()
    assert fullrun.send(_args(tmp_path, "print('ok')"), 1, log)["stopped"] is False
    assert fullrun.stop_senders(log) == 0
    with pytest.raises(RuntimeError, match="송신 실패"):
        fullrun.send(_args(tmp_path, "raise SystemExit(3)"), 1, log)
    assert not fullrun.SENDERS
