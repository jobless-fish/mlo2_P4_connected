"""③ 자동화 24시간 운영 시험 (Airflow 없이). 실행: python -m unittest discover -s tests -p "test_automation*.py" -v

- ALWAYS_ON=1 설정값 (1분 감시·30분 쿨다운·매일 정리·D1 은 세 값이 다 있어야)  → AlwaysOnSettingsTests
- 재생 칸 고르기·자르기·② 송신기 호출 (k3s CronJob 이 부르는 replay.py)   → ReplayTests
- 다음 바퀴에 같은 일차가 다시 들어오면 드리프트를 다시 잰다                 → DriftRecheckTests
- 7일 보관 정리·Airflow 로그·airflow db clean                               → CleanupTests
- Cloudflare D1 요약 올리기 (가짜 D1 서버, 토큰은 Authorization 머리에만)    → D1Tests
- 뷰엉이 허브 서버 사본 보내기 (가짜 허브, 열쇠는 X-Dash-Key 머리에만)      → HubPushTests
"""
from __future__ import annotations

import contextlib
import io
import json
import os
import sqlite3
import stat
import sys
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))
sys.path.insert(0, str(ROOT / "tests"))

from automation_fakes import FakeD1, FakeHub, World, utc  # noqa: E402

from common import d1, hubpush, jobs, opsdb, replay  # noqa: E402
from common import settings as cfg  # noqa: E402

T0 = utc(2026, 12, 17, 5, 0)
ENV_KEYS = ("ALWAYS_ON", "DEMO_MODE", "CF_ACCOUNT_ID", "D1_DATABASE_ID", "CF_API_TOKEN", "CF_API_BASE",
            "D1_EXPORT_EVERY_SEC", "REPLAY_ITEMS", "REPLAY_SLOT_SEC", "REPLAY_RATE", "REPLAY_FILL", "KEEP_DAYS",
            "AIRFLOW_LOG_KEEP_DAYS", "AIRFLOW_LOG_DIR", "AIRFLOW_DB_CLEAN", "DRIFT_RECHECK_MIN_ROWS",
            "FAKE_SEND_EXIT", "SLACK_WEBHOOK_URL", "HUB_URL", "HUB_DASH_KEY", "HUB_PUSH_EVERY_SEC",
            "KEEP_BATCHES", "REVIEW_WAIT_SEC", "REVIEW_TIMEOUT_SEC", "ALERT_WINDOW_SEC", "ALERT_GROUP_GAP_SEC",
            "ALERT_REMIND_SEC")


class Base(unittest.TestCase):
    env: dict = {}

    def setUp(self):
        self._saved = {k: os.environ.get(k) for k in ENV_KEYS}
        self.w = World(demo=False)
        os.environ.update(self.env)
        cfg.reload()

    def tearDown(self):
        self.w.close()
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        cfg.reload()

    def setenv(self, **kv):
        os.environ.update({k: str(v) for k, v in kv.items()})
        return cfg.reload()


class AlwaysOnSettingsTests(Base):
    def test_always_on_defaults(self):
        s = self.setenv(ALWAYS_ON=1)
        self.assertTrue(s.always_on)
        self.assertEqual(s.schedule, "* * * * *")                       # 1분마다 감시
        self.assertEqual(s.alert_cooldown, timedelta(minutes=30))         # 같은 알림은 30분에 한 번
        self.assertEqual((s.retries, s.retry_delay.seconds, s.retry_max_delay.seconds), (2, 15, 30))
        self.assertEqual((s.drift_every, s.drift_quiet), (timedelta(minutes=10), timedelta(minutes=5)))
        self.assertEqual(s.cleanup_schedule, "30 18 * * *")               # 한국 03:30
        self.assertEqual((s.keep_days, s.log_keep_days, s.recheck_min), (7, 3, 100))
        self.assertEqual(s.replay_rows, 648)                              # 3600초 × 0.2건 × 0.9
        self.assertEqual(s.replay_items, tuple(str(i) for i in range(1, 11)) + ("drift",))
        self.assertIsNone(s.export_every)                                 # D1 설정이 없으면 돌지 않는다
        self.assertIn("모드=24시간", s.summary())
        # 1분 창 × 12건/분 은 알림 기준(이상 10건)을 거의 못 채운다 → [이상] 은 최근 50분(600블록)을 센다 (피드백 1)
        self.assertEqual(s.alert_window, timedelta(minutes=50))
        self.assertEqual(round(s.alert_window.total_seconds() * s.replay_rate), 600)   # ① 운영 평가의 판정 창
        self.assertEqual((s.alert_group_gap, s.alert_remind), (timedelta(minutes=30), timedelta(hours=4)))
        self.assertIn("묶음 1800초 안에 다시 채우면 같은 장애·14400초마다 지속 알림", s.summary())
        s = self.setenv(ALWAYS_ON=1, ALERT_GROUP_GAP_SEC=0, ALERT_WINDOW_SEC=600)
        self.assertEqual((s.alert_group_gap, s.alert_window), (timedelta(0), timedelta(minutes=10)))
        self.assertIn("같은 알림 1800초에 한 번", s.summary())
        with self.assertRaises(ValueError):
            self.setenv(ALERT_WINDOW_SEC=30)                              # 감시 주기(60초)보다 짧은 창

    def test_normal_and_demo_have_no_daily_cleanup(self):
        self.assertIsNone(self.setenv(ALWAYS_ON=0).cleanup_schedule)
        s = self.setenv(ALWAYS_ON=1, DEMO_MODE=1)                         # 시연 모드가 먼저
        self.assertEqual(s.schedule, timedelta(seconds=30))

    def test_d1_needs_all_three_and_token_hidden(self):
        self.assertFalse(self.setenv(CF_ACCOUNT_ID="acc", D1_DATABASE_ID="db").d1_on)
        s = self.setenv(CF_API_TOKEN="tok-SECRET-1")
        self.assertTrue(s.d1_on)
        self.assertEqual(s.export_every, timedelta(minutes=10))
        self.assertIn("D1 켜짐", s.summary())
        self.assertNotIn("tok-SECRET-1", s.summary())
        self.assertNotIn("tok-SECRET-1", repr(s.summary()))

    def test_hub_needs_both_and_key_hidden(self):
        self.assertFalse(self.setenv(HUB_URL="https://hub.example.test/").hub_on)
        self.assertIsNone(cfg.S.hub_schedule)                             # 열쇠가 없으면 돌지 않는다
        s = self.setenv(HUB_DASH_KEY="vhd_SECRET-KEY-1")
        self.assertTrue(s.hub_on)
        self.assertEqual(s.hub_url, "https://hub.example.test")           # 끝의 / 는 뗀다
        self.assertEqual(s.hub_schedule, timedelta(minutes=10))
        self.assertIn("허브 사본 켜짐", s.summary())
        for text in (s.summary(), repr(s), str(s)):
            self.assertNotIn("vhd_SECRET-KEY-1", text)
        for k, v in (("HUB_PUSH_EVERY_SEC", "30"), ("HUB_URL", "hub.example.test")):
            os.environ[k] = v
            with self.assertRaises(ValueError, msg=k):
                cfg.reload()
            os.environ[k] = {"HUB_PUSH_EVERY_SEC": "600", "HUB_URL": "https://hub.example.test"}[k]
        cfg.reload()

    def test_replay_items_and_bad_values(self):
        self.assertEqual(cfg.replay_items("1,3-5,drift"), ("1", "3", "4", "5", "drift"))
        self.assertEqual(cfg.replay_items(" 01 , drift "), ("1", "drift"))
        for bad in ("5-3", "", "a b", "1;2"):
            with self.assertRaises(ValueError, msg=bad):
                cfg.replay_items(bad)
        for k, v in (("REPLAY_RATE", "0"), ("REPLAY_FILL", "1.5"), ("REPLAY_SLOT_SEC", "30"),
                     ("KEEP_DAYS", "-1"), ("D1_EXPORT_EVERY_SEC", "10"), ("DRIFT_RECHECK_MIN_ROWS", "0")):
            os.environ[k] = v
            with self.assertRaises(ValueError, msg=k):
                cfg.reload()
            os.environ.pop(k)
        cfg.reload()


class ReplayTests(Base):
    # 1분 칸, 칸마다 6건 (60초 × 0.1건 × 1.0), 순서 1 → 2 → 3 → drift
    env = {"REPLAY_ITEMS": "1-3,drift", "REPLAY_SLOT_SEC": "60", "REPLAY_RATE": "0.1", "REPLAY_FILL": "1"}

    def setUp(self):
        super().setUp()
        n = int(T0.timestamp()) // 60
        n -= n % 4
        self.t = datetime.fromtimestamp(n * 60, timezone.utc)   # 1일차 칸의 시작
        self.cycle = n // 4
        self.w.write_day_file("1", rows=10)
        self.w.write_day_file("2", rows=4)                       # 칸보다 짧은 파일
        self.w.write_day_file("drift", rows=10)                  # 3일차 파일은 없음

    def at(self, minutes: int, seconds: int = 20) -> datetime:
        return self.t + timedelta(minutes=minutes, seconds=seconds)

    def test_plan_rotates_and_moves_offset_each_cycle(self):
        p = replay.plan(self.at(0))
        self.assertEqual((p["item"], p["label"], p["rows"], p["source_rows"]), ("1", "1일차", 6, 10))
        self.assertEqual(p["offset"], (self.cycle * 6) % 10)
        self.assertEqual(p["slot_start"], opsdb.iso(self.t))
        self.assertEqual([u["item"] for u in p["upcoming"]], ["2", "3", "drift"])
        self.assertEqual(p["next_drift_at"], opsdb.iso(self.t + timedelta(minutes=3)))
        self.assertEqual(replay.plan(self.at(0, 59))["slot"], p["slot"])         # 같은 칸 안에서는 같은 계획
        nxt = replay.plan(self.at(4))                                             # 다음 바퀴의 1일차
        self.assertEqual((nxt["item"], nxt["cycle"]), ("1", self.cycle + 1))
        self.assertEqual(nxt["offset"], ((self.cycle + 1) * 6) % 10)
        self.assertEqual(replay.plan(self.at(1))["rows"], 4)                      # 짧은 파일은 있는 만큼
        self.assertEqual(replay.plan(self.at(2))["rows"], 0)                      # 파일 없음
        d = replay.plan(self.at(3))
        self.assertEqual((d["item"], d["label"]), ("drift", "day_drift"))
        self.assertEqual(d["next_drift_at"], opsdb.iso(self.t + timedelta(minutes=7)))  # 다음 바퀴

    def test_cut_wraps_around(self):
        src, dst = self.w.dir / "data" / "day_01.csv", self.w.dir / "piece.csv"
        self.assertEqual(replay.cut(src, dst, 8, 4), 4)
        lines = dst.read_text().splitlines()
        self.assertEqual(lines[0], "block_id,seq,E1,label")
        self.assertEqual([x.split(",")[0] for x in lines[1:]], ["b1_8", "b1_9", "b1_0", "b1_1"])
        self.assertEqual(replay.cut(src, dst, 0, 50), 10)                         # 파일보다 많이 달라고 해도 한 번씩만
        with self.assertRaises(ValueError):
            replay.cut(src, dst, 0, 0)

    def test_day_slot_calls_sender_with_day(self):
        self.w.add_sender()
        out = replay.run(self.at(0))
        self.assertEqual((out["status"], out["returncode"], out["item"]), ("done", 0, "1"))
        call = self.w.sent()[0]
        argv = call["argv"]
        self.assertEqual(argv[argv.index("--day") + 1], "1")
        self.assertIn("--data-dir", argv)
        self.assertNotIn("--file", argv)
        self.assertEqual(argv[argv.index("--rate") + 1], "0.1")
        self.assertEqual(argv[argv.index("--api") + 1], cfg.S.api_url)
        self.assertEqual(argv[argv.index("--label-delay") + 1], "60")
        self.assertEqual((call["ops_db"], call["db_path"]), (str(self.w.db), str(self.w.db)))  # ② 도 같은 DB 에
        self.assertEqual(Path(call["cwd"]).resolve(), self.w.dir.resolve())
        off = (self.cycle * 6) % 10
        self.assertEqual(call["blocks"], [f"b1_{(off + i) % 10}" for i in range(6)])
        state = json.loads((self.w.dir / "reports" / "replay" / "state.json").read_text())
        self.assertEqual((state["status"], state["label"], state["rows"]), ("done", "1일차", 6))
        self.assertIn("next_drift_at", state)

    def test_drift_slot_uses_file_without_day(self):
        self.w.add_sender()
        out = replay.run(self.at(3))
        argv = self.w.sent()[0]["argv"]
        self.assertNotIn("--day", argv)
        self.assertTrue(argv[argv.index("--file") + 1].endswith("replay_drift.csv"))  # ② --file → day NULL
        self.assertEqual((out["item"], len(self.w.sent()[0]["blocks"])), ("drift", 6))

    def test_sender_failure_and_missing_pieces(self):
        with self.assertRaises(FileNotFoundError):        # ② 송신기가 붙지 않았다
            replay.run(self.at(0))
        self.w.add_sender()
        with self.assertRaises(FileNotFoundError):        # 3일차 파일 없음
            replay.run(self.at(2))
        os.environ["FAKE_SEND_EXIT"] = "1"
        out = replay.run(self.at(1))
        self.assertEqual((out["status"], out["returncode"]), ("failed", 1))
        state = json.loads((self.w.dir / "reports" / "replay" / "state.json").read_text())
        self.assertEqual(state["status"], "failed")

    def test_plan_cli_prints_json(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            self.assertEqual(replay.main(["--plan"]), 0)
        self.assertIn(json.loads(buf.getvalue())["item"], ("1", "2", "3", "drift"))


class DriftRecheckTests(Base):
    env = {"ALWAYS_ON": "1"}   # 조용해진 뒤 5분, 다시 재려면 새 판정 100건

    def trains(self) -> int:
        return len([x for x in self.w.read()["log"] if x[0] == "train"])

    def test_same_day_next_cycle_is_checked_again(self):
        self.w.write_batch_file("5")
        minute = timedelta(minutes=1)
        self.w.add_predictions(T0, 100, 2, "3", day=5, span=minute, ts_format="naive")
        self.assertEqual(jobs.drift_once(now=T0 + timedelta(minutes=10))["day"], "5")
        self.assertIsNone(jobs.drift_once(now=T0 + timedelta(minutes=10)))
        t1 = T0 + timedelta(hours=11)                                             # 다음 바퀴
        self.w.add_predictions(t1, 50, 1, "3", day=5, span=minute, ts_format="naive")
        self.assertIsNone(jobs.drift_once(now=t1 + timedelta(minutes=10)))       # 50건은 아직 적다
        self.w.add_predictions(t1 + 2 * minute, 60, 1, "3", day=5, span=minute, ts_format="naive")
        self.assertIsNone(jobs.drift_once(now=t1 + 4 * minute))                  # 아직 송신 중
        self.assertEqual(jobs.drift_once(now=t1 + timedelta(minutes=10))["day"], "5")
        self.assertIsNone(jobs.drift_once(now=t1 + timedelta(minutes=11)))
        self.assertEqual(self.trains(), 0)                                        # 정상 일차는 재학습 없음

    def test_drift_batch_every_cycle_retrains(self):
        self.w.write_batch_file("drift")
        self.w.patch(drift_share={"drift": 0.276})
        for k in range(2):                                                        # 두 바퀴
            t = T0 + timedelta(hours=11 * k)
            self.w.add_predictions(t, 150, 0, "3", day=None, span=timedelta(minutes=2), ts_format="naive")
            r = jobs.drift_once(now=t + timedelta(minutes=10))
            self.assertEqual((r["day"], r["detected"]), ("drift", True))
            self.assertIsNone(jobs.drift_once(now=t + timedelta(minutes=10)))
        self.assertEqual(self.trains(), 2)
        self.assertEqual(len(self.w.alerts("drift")), 2)


class ReviewWaitLoopTests(Base):
    """순수 Python 스케줄러: 정답이 덜 와서 미룬 재학습을 드리프트 주기마다 다시 해 보고, 너무 오래면 건너뛴다."""

    def test_retry_until_review_arrives(self):
        self.w.patch(review_missing=["5"])
        waiting = {"5": ("t", T0)}
        jobs.retry_waiting(waiting, T0 + timedelta(minutes=10))
        self.assertIn("5", waiting)                                               # 아직 대기
        self.assertEqual(self.w.train_log(), [])
        self.w.patch(review_missing=[])
        jobs.retry_waiting(waiting, T0 + timedelta(minutes=20))
        self.assertEqual(waiting, {})
        self.assertEqual(len(self.w.train_log()), 1)
        self.assertEqual(self.w.read()["champion"], "4")

    def test_gives_up_after_timeout(self):
        self.w.patch(review_missing=["5"])
        waiting = {"5": ("t", T0)}
        jobs.retry_waiting(waiting, T0 + timedelta(hours=25))
        self.assertEqual(waiting, {})
        self.assertEqual(self.w.train_log(), [])
        msgs = [a["message"] for a in self.w.alerts("pipeline")]
        self.assertEqual(len(msgs), 1)
        self.assertTrue(msgs[0].startswith("[재학습 건너뜀] 배치 5 · 24시간 기다려도 검수 정답이 덜 옴 → champion 유지"), msgs[0])


class CleanupTests(Base):
    env = {"ALWAYS_ON": "1"}

    def label_rows(self, rows):
        con = sqlite3.connect(self.w.db)
        con.executemany("INSERT INTO labels VALUES (?,?,?,?)", rows)
        con.commit()
        con.close()

    def count(self, table: str) -> int:
        con = sqlite3.connect(self.w.db)
        n = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        con.close()
        return n

    def test_keep_seven_days_mixed_formats(self):
        self.setenv(KEEP_BATCHES=0)                                                       # 배치와 상관없이 날짜만
        self.w.add_predictions(T0 - timedelta(days=10), 30, 1, "3", ts_format="naive")   # ② 형식
        self.w.add_predictions(T0 - timedelta(days=8), 10, 1, "3", ts_format="z")
        self.w.add_predictions(T0 - timedelta(days=1), 20, 1, "3", ts_format="iso")
        old = (T0 - timedelta(days=9)).strftime("%Y-%m-%d %H:%M:%S")
        new = (T0 - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
        self.label_rows([("b1", 1, 0, old), ("b2", 1, 1, old), ("b3", 2, 0, new)])
        out = jobs.prune_ops_db(T0)
        self.assertEqual(out["deleted"], {"predictions": 40, "labels": 2})
        self.assertEqual(out["kept_batches"], [])
        self.assertEqual((self.count("predictions"), self.count("labels")), (20, 1))
        self.assertEqual(jobs.prune_ops_db(T0)["deleted"], {"predictions": 0, "labels": 0})
        self.setenv(KEEP_DAYS=0)
        self.assertIn("skipped", jobs.prune_ops_db(T0))

    def test_recent_batches_kept_past_keep_days(self):
        """④ 재학습은 최근 3배치의 판정·정답을 읽는다: 배치 간격이 길어 KEEP_DAYS 보다 오래돼도 남긴다."""
        for day, age in ((1, 40), (2, 30), (3, 20), (4, 10), (5, 0.1)):              # 배치 5 는 지금 보내는 중
            self.w.add_predictions(T0 - timedelta(days=age), 10, 1, "3", day=day, ts_format="naive")
        when = lambda age: (T0 - timedelta(days=age)).strftime("%Y-%m-%d %H:%M:%S")
        self.label_rows([("b1", 1, 0, when(39)), ("b2", 2, 1, when(29)), ("b3", 3, 1, when(19)), ("bx", None, 0, when(39))])
        out = jobs.prune_ops_db(T0)
        self.assertEqual(out["kept_batches"], ["2", "3", "4", "5"])                  # 최근 3배치 + 보내는 중인 배치
        self.assertEqual(out["deleted"], {"predictions": 10, "labels": 2})          # 배치 1 과 배치 없는 옛 정답만
        con = sqlite3.connect(self.w.db)
        days = sorted({r[0] for r in con.execute("SELECT day FROM predictions")})
        con.close()
        self.assertEqual(days, [2, 3, 4, 5])
        self.setenv(KEEP_BATCHES=1)
        self.assertEqual(jobs.prune_ops_db(T0)["kept_batches"], ["4", "5"])

    def test_prune_in_chunks_and_stops_at_unreadable(self):
        self.w.add_predictions(T0 - timedelta(days=10), 23, 0, "3", ts_format="naive")
        con = sqlite3.connect(self.w.db)
        con.execute("INSERT INTO predictions VALUES ('?', 'bx', 1, 0.1, 0, '3')")     # 시각을 못 읽는 줄
        con.commit()
        con.close()
        self.w.add_predictions(T0 - timedelta(days=10), 5, 0, "3", ts_format="naive")
        with opsdb.opened(self.w.db) as con:
            self.assertEqual(opsdb.prune_before(con, "predictions", T0 - timedelta(days=7), chunk=4), 23)
        self.assertEqual(self.count("predictions"), 6)                                # 모르는 줄부터는 남긴다
        with opsdb.opened(self.w.db) as con:
            with self.assertRaises(KeyError):                                         # 정해진 표만
                opsdb.prune_before(con, "alerts", T0)

    def test_airflow_logs_by_age(self):
        root = self.w.dir / "logs"
        old = root / "dag_id=monitor_dag" / "run_id=old" / "task_id=aggregate" / "attempt=1.log"
        new = root / "dag_id=monitor_dag" / "run_id=new" / "task_id=aggregate" / "attempt=1.log"
        for path in (old, new):
            path.parent.mkdir(parents=True)
            path.write_text("log")
        week_ago = time.time() - 7 * 86400
        os.utime(old, (week_ago, week_ago))
        self.setenv(AIRFLOW_LOG_DIR=root)
        self.assertEqual(jobs.prune_airflow_logs()["deleted_files"], 1)
        self.assertFalse(old.parent.parent.exists())                                  # 빈 폴더도 지움
        self.assertTrue(new.exists() and root.exists())
        self.setenv(AIRFLOW_LOG_DIR=self.w.dir / "nope")
        self.assertIn("skipped", jobs.prune_airflow_logs())

    def fake_airflow(self, code: int) -> Path:
        exe = self.w.dir / "airflow"
        exe.write_text(f"#!/bin/sh\necho \"$@\" > {self.w.dir / 'airflow_args.txt'}\nexit {code}\n")
        exe.chmod(exe.stat().st_mode | stat.S_IXUSR)
        return exe

    @unittest.skipIf(os.name == "nt", "가짜 airflow 는 sh 스크립트")
    def test_airflow_db_clean_command(self):
        with mock.patch.object(jobs.shutil, "which", return_value=str(self.fake_airflow(0))):
            out = jobs.airflow_db_clean(T0)
        args = (self.w.dir / "airflow_args.txt").read_text().split()
        cutoff = opsdb.iso(T0 - timedelta(days=3))
        self.assertEqual(args, ["db", "clean", "--clean-before-timestamp", cutoff, "--skip-archive", "--yes"])
        self.assertEqual(out, {"before": cutoff, "ok": True})
        with mock.patch.object(jobs.shutil, "which", return_value=str(self.fake_airflow(2))):
            with self.assertRaises(RuntimeError):
                jobs.airflow_db_clean(T0)
        with mock.patch.object(jobs.shutil, "which", return_value=None):
            self.assertIn("skipped", jobs.airflow_db_clean(T0))
        self.setenv(AIRFLOW_DB_CLEAN=0)
        with mock.patch.object(jobs.shutil, "which", return_value=str(self.fake_airflow(0))):
            self.assertIn("skipped", jobs.airflow_db_clean(T0))

    def test_cleanup_runs_all_three(self):
        self.setenv(AIRFLOW_DB_CLEAN=0, AIRFLOW_LOG_DIR=self.w.dir / "nope")
        self.assertEqual(sorted(jobs.cleanup(T0)), ["airflow_db", "airflow_logs", "ops_db"])


class D1Tests(Base):
    NOW = T0 + timedelta(minutes=30)        # 05:30 UTC → 04시·05시 두 칸을 올린다

    def setUp(self):
        super().setUp()
        self.d1 = FakeD1()
        self.setenv(**self.d1.env())

    def tearDown(self):
        self.d1.close()
        super().tearDown()

    def insert(self, table: str, rows: list[tuple]):
        con = sqlite3.connect(self.w.db)
        marks = ",".join("?" * len(rows[0]))
        con.executemany(f"INSERT INTO {table} VALUES ({marks})", rows)
        con.commit()
        con.close()

    def fill(self):
        self.w.add_predictions(utc(2026, 12, 17, 2, 0), 7, 7, "2", day=9, ts_format="naive")  # 두 칸 밖
        self.w.add_predictions(utc(2026, 12, 17, 4, 10), 20, 3, "3", day=1, span=timedelta(minutes=10),
                               ts_format="naive")
        self.w.add_predictions(utc(2026, 12, 17, 5, 5), 10, 1, "3", day=2, span=timedelta(minutes=10),
                               ts_format="naive")
        self.insert("alerts", [(f"2026-12-17T04:{m:02d}:00+00:00", "anomaly", f"[이상] 시험 {m}", "slack#alerts")
                               for m in (1, 2, 3)])
        self.insert("drift", [("2026-12-17 04:30:00", "drift", 0.276, 1, "reports/drift_drift.html",
                               None, None, None)])
        state = self.w.dir / "reports" / "replay" / "state.json"
        state.parent.mkdir(parents=True, exist_ok=True)
        state.write_text(json.dumps({"label": "2일차", "status": "sending",
                                     "next_drift_at": "2026-12-17T14:00:00+00:00"}))

    def test_export_tables_and_token_only_in_header(self):
        self.fill()
        out = d1.export(self.NOW)
        self.assertEqual((out["hours"], out["alerts"], out["drift"], out["champion"], out["api_ok"]),
                         (2, 3, 1, "3", True))
        hourly = {r["hour"]: r for r in self.d1.rows("SELECT * FROM ops_hourly")}
        h4, h5 = hourly[opsdb.iso(utc(2026, 12, 17, 4))], hourly[opsdb.iso(utc(2026, 12, 17, 5))]
        self.assertEqual((h4["predictions"], h4["anomalies"], h4["anomaly_rate"]), (20, 3, 0.15))
        self.assertEqual((json.loads(h4["days"]), json.loads(h4["versions"])), (["1"], {"3": {"n": 20, "anomalies": 3}}))
        self.assertEqual((h5["predictions"], h5["anomalies"]), (10, 1))
        self.assertEqual(len(hourly), 2)
        self.assertEqual(len(self.d1.rows("SELECT * FROM ops_alerts")), 3)
        dr = self.d1.rows("SELECT * FROM ops_drift")
        self.assertEqual([(x["day"], x["drift_share"], x["detected"]) for x in dr], [("drift", 0.276, 1)])
        st = self.d1.rows("SELECT * FROM ops_status")[0]
        self.assertEqual((st["champion"], st["api_ok"], st["replay_item"], st["replay_status"]), ("3", 1, "2일차", "sending"))
        self.assertEqual(st["last_prediction"], opsdb.iso(utc(2026, 12, 17, 5, 5) + timedelta(minutes=9)))
        self.assertEqual(st["next_drift_at"], "2026-12-17T14:00:00+00:00")
        for call in self.d1.calls:
            self.assertEqual(call["auth"], f"Bearer {self.d1.token}")
            self.assertNotIn(self.d1.token, call["body"])
            self.assertLessEqual(len(json.loads(call["body"])["params"]), 100)

    def test_second_run_is_incremental_and_chunked(self):
        self.fill()
        d1.export(self.NOW)
        self.w.add_predictions(utc(2026, 12, 17, 5, 20), 5, 0, "3", day=2, ts_format="naive")
        self.insert("alerts", [(f"2026-12-17T05:{m:02d}:00+00:00", "pipeline", f"[실패] 시험 {m}", "email")
                               for m in range(45)])
        before = len(self.d1.calls)
        out = d1.export(self.NOW)
        self.assertEqual((out["alerts"], out["drift"]), (45, 0))
        new_calls = [json.loads(c["body"])["sql"] for c in self.d1.calls[before:]]
        self.assertEqual(sum(s.startswith("CREATE TABLE") for s in new_calls), 0)   # 표는 처음 한 번만
        self.assertEqual(sum(s.startswith("INSERT OR IGNORE INTO ops_alerts") for s in new_calls), 3)  # 20+20+5
        self.assertEqual(len(self.d1.rows("SELECT * FROM ops_alerts")), 48)
        hourly = self.d1.rows("SELECT predictions FROM ops_hourly WHERE hour=?", opsdb.iso(utc(2026, 12, 17, 5)))
        self.assertEqual(hourly, [{"predictions": 15}])                                  # 덮어쓰기 (중복 없음)
        saved = json.loads((self.w.dir / "db" / ".d1_export.json").read_text())
        self.assertEqual((saved["alerts"], saved["drift"], saved["schema"]), (48, 1, d1.SCHEMA_VERSION))

    def test_new_ops_db_starts_over(self):
        self.fill()
        d1.export(self.NOW)
        self.w.make_db()                                                                  # ops.db 를 새로 만들었다
        self.insert("alerts", [("2026-12-17T06:00:00+00:00", "rollback", "[롤백] 시험", "slack#pipeline")])
        self.assertEqual(d1.export(self.NOW)["alerts"], 1)
        self.assertEqual(len(self.d1.rows("SELECT * FROM ops_alerts WHERE kind='rollback'")), 1)

    def test_api_down_still_exports(self):
        self.w.patch(api_down=True)
        out = d1.export(self.NOW)
        self.assertEqual((out["champion"], out["api_ok"]), (None, False))
        self.assertEqual(self.d1.rows("SELECT api_ok FROM ops_status"), [{"api_ok": 0}])

    def test_errors_hide_token(self):
        self.d1.fail = (403, f"token {self.d1.token} is not allowed")                    # 토큰을 되돌려 주는 서버
        with self.assertRaises(d1.D1Error) as ctx:
            d1.export(self.NOW)
        self.assertIn("403", str(ctx.exception))
        self.assertNotIn(self.d1.token, str(ctx.exception))
        self.assertIn("***", str(ctx.exception))
        self.setenv(CF_API_TOKEN="wrong-token")
        with self.assertRaises(d1.D1Error):
            d1.export(self.NOW)
        self.setenv(CF_API_TOKEN=self.d1.token, CF_API_BASE="http://127.0.0.1:9/client/v4")
        with self.assertRaises(d1.D1Error) as ctx:
            d1.export(self.NOW)
        self.assertIn("닿지 못함", str(ctx.exception))

    def test_not_configured_is_skipped(self):
        os.environ.pop("CF_API_TOKEN")
        cfg.reload()
        self.assertIn("skipped", jobs.export_d1(self.NOW))
        self.assertEqual(self.d1.calls, [])
        with self.assertRaises(d1.D1Error):
            d1.D1()


class HubPushTests(Base):
    def setUp(self):
        super().setUp()
        self.hub = FakeHub()
        self.setenv(**self.hub.env())
        self.reports = self.w.dir / "reports"

    def tearDown(self):
        self.hub.close()
        super().tearDown()

    def insert(self, table: str, rows: list[tuple]):
        con = sqlite3.connect(self.w.db)
        marks = ",".join("?" * len(rows[0]))
        con.executemany(f"INSERT INTO {table} VALUES ({marks})", rows)
        con.commit()
        con.close()

    def fill(self):
        self.w.add_predictions(utc(2026, 12, 17, 4, 10), 20, 3, "3", day=1)
        self.insert("alerts", [(f"2026-12-17T04:{m:02d}:00+00:00", "anomaly", f"[이상] 시험 {m}", "slack#alerts")
                               for m in (1, 2)])
        self.insert("drift", [("2026-12-17 04:30:00", "drift", 0.276, 1, "reports/drift_drift.html", None, None, None)])
        (self.reports / "replay").mkdir(parents=True, exist_ok=True)
        (self.reports / "replay" / "state.json").write_text(json.dumps({
            "label": "2일차", "status": "sending", "slot_start": "2026-12-17T05:00:00+00:00",
            "slot_end": "2026-12-17T06:00:00+00:00", "rows": 648, "next_drift_at": "2026-12-17T14:00:00+00:00",
            "upcoming": ["3일차", "4일차"], "rate": 0.2}), encoding="utf-8")
        for name in ("drift_1.html", "drift_drift.html", "notes.html", "drift_bad name.html"):
            (self.reports / name).write_text(f"<html>{name}</html>", encoding="utf-8")

    def test_first_push_sends_all_and_key_only_in_header(self):
        self.fill()
        out = hubpush.push()
        self.assertEqual(out["db"]["rows"], {"predictions": 20, "labels": 0, "alerts": 2, "drift": 1})
        self.assertEqual(self.hub.rows_in_db(), out["db"]["rows"])
        self.assertEqual(self.hub.replay, {"label": "2일차", "status": "sending", "slot_start": "2026-12-17T05:00:00+00:00",
                                           "slot_end": "2026-12-17T06:00:00+00:00", "rows": 648,
                                           "next_drift_at": "2026-12-17T14:00:00+00:00"})   # 대시보드가 읽는 열쇠만
        self.assertEqual(sorted(self.hub.reports), ["drift_1.html", "drift_drift.html"])   # 이름 규칙에 맞는 것만
        self.assertEqual(sorted(out["reports"]["sent"]), ["drift_1.html", "drift_drift.html"])
        db_put = self.hub.puts("/api/dash/local/db")[0]
        self.assertEqual(db_put["headers"]["Content-Type"], "application/gzip")
        self.assertEqual(self.hub.db[18:20], b"\x01\x01")                 # WAL 이 아니라 한 파일(DELETE 저널)
        for call in self.hub.calls:
            self.assertEqual(call["headers"]["X-Dash-Key"], self.hub.key)
            self.assertNotIn(self.hub.key.encode(), call["body"])
            self.assertNotIn(self.hub.key, call["path"])
        self.assertNotIn(self.hub.key, json.dumps(out, ensure_ascii=False) + hubpush.describe(out))
        self.assertIn("운영 DB predictions 20", hubpush.describe(out))
        self.assertTrue((self.w.dir / "db" / ".hub_push.json").exists())
        self.assertNotIn(self.hub.key, (self.w.dir / "db" / ".hub_push.json").read_text())

    def test_only_changes_are_sent_again(self):
        self.fill()
        hubpush.push()
        before = len(self.hub.calls)
        out = hubpush.push()
        self.assertEqual(out["db"], {"skipped": "바뀐 기록 없음"})
        self.assertEqual((out["reports"]["sent"], out["reports"]["same"]), ([], 2))
        self.assertEqual([c["method"] + " " + c["path"] for c in self.hub.calls[before:]],
                         ["PUT /api/dash/local/replay", "GET /api/dash/local/reports"])   # DB·리포트는 안 보냄
        (self.reports / "drift_1.html").write_text("<html>바뀜</html>", encoding="utf-8")
        self.w.add_predictions(utc(2026, 12, 17, 5, 0), 5, 0, "3", day=2)
        out = hubpush.push()
        self.assertEqual((out["db"]["rows"]["predictions"], out["reports"]["sent"]), (25, ["drift_1.html"]))
        self.assertEqual(self.hub.reports["drift_1.html"].decode(), "<html>바뀜</html>")
        self.assertIn("rows", hubpush.push(force=True)["db"])                # --force 면 그대로여도 보냄
        self.setenv(HUB_URL=self.hub.url + "/")                             # 같은 허브 (끝의 / 는 같은 주소)
        self.assertEqual(hubpush.push()["db"], {"skipped": "바뀐 기록 없음"})

    def test_consistent_copy_while_db_is_being_written(self):
        self.fill()
        writer = sqlite3.connect(self.w.db)
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("INSERT INTO alerts VALUES ('2026-12-17T05:00:00+00:00', 'pipeline', '[실패] 시험', 'email')")
        writer.commit()                                   # WAL 에만 있고 본 파일엔 아직 안 들어간 줄
        writer.execute("BEGIN")
        writer.execute("INSERT INTO alerts VALUES ('2026-12-17T05:01:00+00:00', 'pipeline', '[실패] 쓰는 중', 'email')")
        try:
            out = hubpush.push()                          # 쓰는 중이어도 막히지 않고, 커밋된 것까지만
        finally:
            writer.rollback()
            writer.close()
        self.assertEqual(out["db"]["rows"]["alerts"], 3)
        self.assertEqual(self.hub.rows_in_db()["alerts"], 3)
        self.assertEqual(self.hub.db[18:20], b"\x01\x01")

    def test_wrong_key_stops_and_hides_key(self):
        self.fill()
        wrong = "vhd_WRONG-KEY-456"
        self.setenv(HUB_DASH_KEY=wrong)
        self.hub.echo_key = True                           # 열쇠를 되돌려 주는 서버
        with self.assertRaises(hubpush.HubError) as ctx:
            hubpush.push()
        self.assertEqual(ctx.exception.status, 401)
        self.assertNotIn(wrong, str(ctx.exception))
        self.assertIn("***", str(ctx.exception))
        self.assertIn("전송 열쇠를 확인", str(ctx.exception))
        self.assertEqual(len(self.hub.calls), 1)          # 401 이면 나머지는 보내지 않는다
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(jobs.main(["hub-push"]), 1)    # 명령줄: 코드 줄 없이 한 줄, 열쇠 가림
        self.assertIn("허브로 보내지 못함: 허브 401", err.getvalue())
        self.assertNotIn("Traceback", err.getvalue())
        self.assertNotIn(wrong, err.getvalue())
        self.setenv(HUB_DASH_KEY=self.hub.key)
        self.assertIn("rows", hubpush.push()["db"])         # 실패한 것은 '보냄' 으로 적지 않는다 → 다음에 보냄

    def test_one_part_failing_still_sends_the_rest(self):
        self.fill()
        (self.reports / "replay" / "state.json").write_text("{깨진", encoding="utf-8")
        with self.assertRaises(hubpush.HubError) as ctx:
            hubpush.push()
        self.assertIn("재생 상태", str(ctx.exception))
        self.assertIsNotNone(self.hub.db)
        self.assertEqual(len(self.hub.reports), 2)
        (self.reports / "replay" / "state.json").write_text(json.dumps({"label": "x", "status": "done"}), encoding="utf-8")
        with self.assertRaises(hubpush.HubError) as ctx:   # 허브가 거절한 형식 (400) 도 알림으로
            hubpush.push()
        self.assertEqual(ctx.exception.status, 400)

    def test_hub_down_and_nothing_to_send(self):
        self.setenv(HUB_URL="http://127.0.0.1:9")
        with self.assertRaises(hubpush.HubError) as ctx:
            hubpush.push()
        self.assertIn("닿지 못함", str(ctx.exception))
        self.setenv(HUB_URL=self.hub.url)
        self.hub.fail = (503, "점검 중")
        with self.assertRaises(hubpush.HubError) as ctx:
            hubpush.push()
        self.assertEqual(ctx.exception.status, 503)
        self.hub.fail = None
        self.w.db.unlink()                                  # DB·재생 상태·리포트 폴더가 아직 없어도 오류가 아니다
        out = hubpush.push()
        self.assertEqual((out["db"], out["replay"], out["reports"]["sent"]),
                         ({"skipped": "운영 DB 없음"}, {"skipped": "재생 상태 없음"}, []))

    def test_not_configured_is_skipped(self):
        os.environ.pop("HUB_DASH_KEY")
        cfg.reload()
        self.assertIn("skipped", jobs.push_hub())
        self.assertEqual(self.hub.calls, [])
        with self.assertRaises(hubpush.HubError):
            hubpush.Hub()

    def test_cli_and_loop(self):
        self.fill()
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            self.assertEqual(jobs.main(["hub-push"]), 0)
        printed = json.loads(buf.getvalue())
        self.assertEqual(printed["db"]["rows"]["predictions"], 20)
        self.assertNotIn(self.hub.key, buf.getvalue())
        self.hub.calls.clear()
        with mock.patch.object(jobs, "monitor_once", return_value={}), \
                mock.patch.object(jobs, "drift_once", return_value={}):
            jobs.loop(stop_after=1)                          # 순수 Python 스케줄러도 설정이 있으면 보낸다
        self.assertTrue(any(c["path"] == "/api/dash/local/replay" for c in self.hub.calls))


if __name__ == "__main__":
    unittest.main()
