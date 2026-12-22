"""③ 자동화 시험 (Airflow 없이). 실행: python -m unittest discover -s tests -p "test_automation*.py" -v

WBS 완료 기준과 맞춘 시험
- 3.2 시험 메시지가 Slack·메일 두 곳에 도착            → NotifyTests.test_send_test_reaches_both
- 3.3 5일차 송신 중 알림 도착                          → MonitorTests.test_day5_rate_sends_one_alert
- 3.4 API 를 멈추면 실패 알림 1건                      → MonitorTests.test_api_down_one_failure_alert
- 3.5 나쁜 모델 투입 후 2주기 안에 롤백, 이전 버전으로 판정 → MonitorTests.test_bad_model_rolls_back_in_two_cycles
- 평가 2-4 알림의 판정 창·첫 이상·조건 충족·발송 시각 기록 → MonitorTests.test_alert_records_window_timing,
  CheckTests.test_window_timing_*, MonitorTests.test_latency_report_csv
- 평가 3-1 건너뛴(반복 억제) 알림도 기록                → DemoMonitorTests.test_demo_cooldown_suppressed_alert_recorded
- 기획서 7-6 변형 배치 → 드리프트 감지 → 재학습 → 승격/거부 알림 → DriftTests
- 명세서 16장 #16 누적 재학습: ③ 이 학습할 마지막 일차를 넘김 (training_funcs v2) → CheckTests.test_until_day,
  TrainTests.test_until_day_*, DriftTests.test_drift_batch_triggers_retrain, DriftTests.test_numeric_day_drift_trains_until_that_day
- 팀 공통 명세서 8-1 DB 연결 · 12장 DB 경로 변수 · 15장 CLI JSON → test_connect_pragmas, test_db_path_order,
  test_send_test_reaches_both
- 실제 메일함으로 보내기 (SMTP 로그인·STARTTLS·SSL, 비밀번호는 어디에도 안 남김) → MailTests, test_mail_security_and_sender
- 멈춘 작업도 실패 알림 (태스크 시간 제한) → test_task_timeouts, NotifyTests.test_on_failure_timeout_reason
  (실제 Airflow 로는 test_automation_airflow.test_hung_train_times_out_then_one_alert)
"""
from __future__ import annotations

import contextlib
import email
import email.policy
import io
import json
import os
import sqlite3
import ssl
import sys
import unittest
import csv
from datetime import timedelta
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))
sys.path.insert(0, str(ROOT / "tests"))

from automation_fakes import World, utc  # noqa: E402

from common import api, checks, jobs, notify, opsdb  # noqa: E402
from common import settings as cfg  # noqa: E402

T0 = utc(2026, 12, 17, 5, 0)  # 14:00 KST
FIVE = timedelta(minutes=5)


class Base(unittest.TestCase):
    demo = False
    env: dict = {}

    def setUp(self):
        self.w = World(demo=self.demo)
        self._extra = {k: os.environ.get(k) for k in self.env}
        os.environ.update(self.env)
        cfg.reload()

    def tearDown(self):
        for k, v in self._extra.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        self.w.close()
        cfg.reload()


class SettingsTests(unittest.TestCase):
    def tearDown(self):
        for k in ("DEMO_MODE", "ALERT_RATE", "ROLLBACK_RATE", "SLACK_WEBHOOK_URL", "SLACK_WEBHOOK_ALERTS",
                  "SLACK_WEBHOOK_PIPELINE", "NODAY_AS", "ALWAYS_ON", "SMTP_PORT", "SMTP_SECURITY", "SMTP_USER",
                  "SMTP_PASSWORD", "ALERT_EMAIL_FROM", "MONITOR_TIMEOUT_SEC", "TASK_TIMEOUT_SEC"):
            os.environ.pop(k, None)
        cfg.reload()

    def test_plan_defaults(self):
        os.environ["DEMO_MODE"] = "0"
        s = cfg.reload()
        self.assertEqual(s.schedule, "*/5 * * * *")
        self.assertEqual((s.alert_rate, s.alert_min, s.rollback_rate, s.rollback_cycles), (0.04, 10, 0.15, 2))
        self.assertEqual((s.retries, s.retry_delay.seconds, s.retry_max_delay.seconds), (3, 30, 120))
        self.assertEqual(s.alert_cooldown, timedelta(0))  # 평소에는 "같은 실행에 한 번"만
        self.assertEqual((s.noday_as, s.noday_min), ("drift", 100))  # ② 변형 배치는 day 없이 저장된다
        os.environ["NODAY_AS"] = "off"
        self.assertEqual(cfg.reload().noday_as, "")

    def test_demo_mode(self):
        os.environ["DEMO_MODE"] = "1"
        s = cfg.reload()
        self.assertEqual(s.schedule, timedelta(seconds=30))
        self.assertEqual((s.retries, s.retry_delay.seconds), (1, 10))
        self.assertGreater(s.alert_cooldown, timedelta(0))
        # API 를 멈춘 뒤 실패 알림까지 최악의 경우: 다음 주기 + 응답 대기 2번 + 재시도 간격 < 1분
        worst = s.monitor_every.seconds + 2 * s.http_timeout + s.retry_delay.seconds
        self.assertLess(worst, 60)

    def test_bad_values_rejected(self):
        os.environ["ALERT_RATE"] = "4"
        with self.assertRaises(ValueError):
            cfg.reload()
        os.environ["ALERT_RATE"] = "0.2"
        with self.assertRaises(ValueError):  # 롤백 기준이 알림 기준보다 낮으면 안 된다
            cfg.reload()

    def test_db_path_order(self):
        """명세서 16장 #7: OPS_DB(③) → DB_PATH(②) → db/ops.db. 상대 경로는 저장소 루트 기준."""
        keys = ("PROJECT_DIR", "OPS_DB", "DB_PATH")
        old = {k: os.environ.get(k) for k in keys}
        root = Path("/srv/hdfs-ops")
        try:
            os.environ["PROJECT_DIR"] = str(root)
            os.environ.pop("OPS_DB", None)
            os.environ.pop("DB_PATH", None)
            self.assertEqual(cfg.reload().ops_db, root / "db" / "ops.db")
            os.environ["DB_PATH"] = "db/ops.db"  # ② 기본값 그대로 → Airflow 작업 폴더가 아니라 저장소 기준
            self.assertEqual(cfg.reload().ops_db, root / "db" / "ops.db")
            os.environ["DB_PATH"] = "/data/shared.db"
            self.assertEqual(cfg.reload().ops_db, Path("/data/shared.db"))
            os.environ["OPS_DB"] = "/data/ops.db"  # 둘 다 있으면 ③ 이름이 먼저
            self.assertEqual(cfg.reload().ops_db, Path("/data/ops.db"))
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    def test_shared_webhook_and_secret_not_in_summary(self):
        os.environ["SLACK_WEBHOOK_URL"] = "https://hooks.slack.test/T000/SECRET"
        s = cfg.reload()
        self.assertEqual(s.slack_alerts, s.slack_pipeline)
        self.assertNotIn("SECRET", s.summary())

    def test_mail_security_and_sender(self):
        """실제 메일함: 465 → ssl, 587 → starttls, MailHog 1025 → none. 보내는 사람은 안 정하면 로그인 계정."""
        for port, want in (("465", "ssl"), ("587", "starttls"), ("1025", "none")):
            os.environ["SMTP_PORT"] = port
            self.assertEqual(cfg.reload().smtp_security, want, port)
        os.environ.update({"SMTP_PORT": "587", "SMTP_SECURITY": "none"})  # 직접 정하면 그대로
        self.assertEqual(cfg.reload().smtp_security, "none")
        os.environ["SMTP_SECURITY"] = "tls"
        with self.assertRaises(ValueError):
            cfg.reload()
        del os.environ["SMTP_SECURITY"]
        self.assertEqual(cfg.reload().mail_from, "airflow@hdfs-ops.local")  # MailHog 그대로
        os.environ.update({"SMTP_USER": "ops.bot@example.test", "SMTP_PASSWORD": "app-pass-SECRET"})
        s = cfg.reload()
        self.assertEqual(s.mail_from, "ops.bot@example.test")
        self.assertIn("(starttls, 로그인)", s.summary())
        for text in (s.summary(), repr(s)):  # 비밀번호는 요약·repr 어디에도 없다
            self.assertNotIn("SECRET", text)
        self.assertNotIn("ops.bot", s.summary())  # 계정도 요약에는 안 쓴다
        os.environ["ALERT_EMAIL_FROM"] = "alerts@example.test"
        self.assertEqual(cfg.reload().mail_from, "alerts@example.test")
        del os.environ["SMTP_USER"]
        with self.assertRaises(ValueError):  # 비밀번호만 있고 계정이 없으면
            cfg.reload()

    def test_task_timeouts(self):
        """멈춘 작업도 실패로 바꾸는 시간 제한: 감시는 주기에 맞춰 짧게, 나머지 DAG 는 30분. 0 이면 없음."""
        os.environ["DEMO_MODE"] = "0"
        s = cfg.reload()
        self.assertEqual((s.monitor_timeout, s.task_timeout), (timedelta(seconds=300), timedelta(seconds=1800)))
        os.environ["DEMO_MODE"] = "1"
        s = cfg.reload()
        self.assertEqual(s.monitor_timeout, timedelta(seconds=60))
        self.assertGreater(s.monitor_timeout.seconds, 2 * s.http_timeout)  # 느린 응답 대기로는 안 걸린다
        os.environ.update({"DEMO_MODE": "0", "ALWAYS_ON": "1"})
        self.assertEqual(cfg.reload().monitor_timeout, timedelta(seconds=120))
        os.environ.update({"MONITOR_TIMEOUT_SEC": "0", "TASK_TIMEOUT_SEC": "0"})
        s = cfg.reload()
        self.assertEqual((s.monitor_timeout, s.task_timeout), (None, None))
        self.assertIn("시간 제한 감시 없음·그 밖 없음", s.summary())
        os.environ["TASK_TIMEOUT_SEC"] = "2"   # 응답 대기(5초)보다 짧으면 정상 작업도 끊긴다
        with self.assertRaises(ValueError):
            cfg.reload()


class OpsDbTests(Base):
    def test_parse_formats(self):
        for text in ("2026-12-17T05:00:00+00:00", "2026-12-17T05:00:00Z", "2026-12-17 05:00:00",
                     "2026-12-17T14:00:00+09:00", str(T0.timestamp()), T0.timestamp()):
            self.assertEqual(opsdb.parse_ts(text), T0, text)
        self.assertIsNone(opsdb.parse_ts("어제"))
        self.assertEqual([opsdb.as_bool(x) for x in (1, "0", "true", "Anomaly", "Fail", "normal", "?", None)],
                         [True, False, True, True, True, False, None, None])

    def test_connect_pragmas(self):
        """명세서 8-1: 모든 연결은 WAL · busy_timeout=5000."""
        with opsdb.opened(self.w.db) as con:
            self.assertEqual(con.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            self.assertEqual(con.execute("PRAGMA busy_timeout").fetchone()[0], 5000)

    def test_buckets_mixed_timestamps_and_versions(self):
        self.w.add_predictions(T0 - FIVE, 100, 2, "3", ts_format="z")
        self.w.add_predictions(T0, 50, 10, "3", ts_format="naive")
        self.w.add_predictions(T0, 50, 40, "4", ts_format="epoch")
        with opsdb.opened(self.w.db) as con:
            prev, cur = opsdb.buckets(con, [(T0 - FIVE, T0), (T0, T0 + FIVE)])
        self.assertEqual((prev.total, prev.anomalies), (100, 2))
        self.assertEqual((cur.total, cur.anomalies), (100, 50))
        self.assertEqual(cur.version("4"), (50, 40))
        self.assertEqual(cur.version("3"), (50, 10))
        self.assertEqual(len(cur.examples(3)), 3)
        self.assertEqual(cur.days, {"5"})

    def test_window_rows_in_order_without_unknown(self):
        self.w.add_predictions(T0 - FIVE, 10, 0, "3")                      # 창 앞
        self.w.add_predictions(T0, 20, 2, "3", ts_format="naive")          # 창 안 (② 시각 형식)
        self.w.add_predictions(T0 + FIVE, 5, 5, "3")                       # 창 뒤
        with opsdb.opened(self.w.db) as con:
            con.execute("INSERT INTO predictions VALUES ('2026-12-17 05:01:00','blk_x',5,0.5,'maybe','3')")
            con.commit()
            rows = opsdb.window_rows(con, T0, T0 + FIVE)
        self.assertEqual(len(rows), 20)                                    # 이상 여부를 모르는 줄은 뺀다
        self.assertEqual(rows[0], (T0, "blk_3_0", True, "3"))
        self.assertEqual([r[0] for r in rows], sorted(r[0] for r in rows))
        self.assertEqual(sum(r[2] for r in rows), 2)

    def test_no_tables_yet(self):
        self.w.db.unlink()
        with opsdb.opened(self.w.db) as con:
            (b,) = opsdb.buckets(con, [(T0, T0 + FIVE)])
            self.assertEqual(b.total, 0)
            self.assertEqual(opsdb.day_activity(con), [])


class CheckTests(Base):
    def bucket(self, n, k, ver="3"):
        b = opsdb.Bucket(T0, T0 + FIVE)
        for i in range(n):
            b.add(f"blk_{i}", 0.9 if i < k else 0.1, i < k, ver, 5)
        return b

    def test_alert_threshold_4pct_and_10(self):
        self.assertTrue(checks.decide_alert(self.bucket(2000, 106)))   # 5일차 5.31%
        self.assertFalse(checks.decide_alert(self.bucket(2000, 79)))   # 1일차 3.97%
        self.assertFalse(checks.decide_alert(self.bucket(18, 9)))      # 50% 지만 이상 9건
        self.assertFalse(checks.decide_alert(self.bucket(0, 0)))

    def rows(self, flags, step=timedelta(seconds=1)):
        return [(T0 + step * i, f"blk_{i}", flag, "3") for i, flag in enumerate(flags)]

    def test_window_timing_first_anomaly_and_rule_met(self):
        flags = [False] * 3 + [True] + [False] * 16 + [True] * 9   # 4번째 줄이 첫 이상, 29번째 줄에 10건째(34%)
        self.assertEqual(checks.window_timing(self.rows(flags)), {
            "first_anomaly_ts": opsdb.iso(T0 + timedelta(seconds=3)), "first_anomaly_block": "blk_3",
            "rule_met_ts": opsdb.iso(T0 + timedelta(seconds=28))})

    def test_window_timing_waits_for_rate(self):
        # 30건마다 이상 1건(3.3%): 10건째(271번째 줄)는 4% 미만 → 바로 다음 이상에서 4.04% 로 충족
        flags = [i % 30 == 0 for i in range(271)] + [True, True]
        t = checks.window_timing(self.rows(flags))
        self.assertEqual(t["first_anomaly_ts"], opsdb.iso(T0))
        self.assertEqual(t["rule_met_ts"], opsdb.iso(T0 + timedelta(seconds=271)))
        self.assertIsNone(checks.window_timing(self.rows([i % 30 == 0 for i in range(600)]))["rule_met_ts"])
        self.assertEqual(set(checks.window_timing([]).values()), {None})

    def test_latency_seconds(self):
        t = {"window_end": opsdb.iso(T0 + FIVE), "first_anomaly_ts": opsdb.iso(T0 + timedelta(seconds=3)),
             "rule_met_ts": opsdb.iso(T0 + timedelta(seconds=28)),
             "decided_at": opsdb.iso(T0 + FIVE + timedelta(seconds=2)),
             "sent_at": opsdb.iso(T0 + FIVE + timedelta(seconds=3))}
        self.assertEqual(checks.latency(t), {"first_to_sent": 300.0, "rule_to_sent": 275.0,
                                             "end_to_sent": 3.0, "decided_to_sent": 1.0})
        self.assertEqual(set(checks.latency({**t, "sent_at": None}).values()), {None})   # 건너뛴 알림

    def test_alert_message_format(self):
        msg = checks.alert_message(self.bucket(2000, 112), "3")
        self.assertTrue(msg.startswith("[이상] 최근 5분 2,000건 중 112건(5.6%) · 모델 v3 · 감시 주기 5분 · 예: blk_"), msg)
        self.assertIn("구간 12-17 14:00~14:05 KST", checks.kst_range(T0, T0 + FIVE))

    def test_spike_two_cycles_champion_only(self):
        good, bad = self.bucket(500, 15, "4"), self.bucket(500, 500, "4")
        self.assertTrue(checks.check_spike([bad, bad], "4"))
        self.assertFalse(checks.check_spike([good, bad], "4"))      # 1주기만 급증
        self.assertFalse(checks.check_spike([bad, bad], "3"))       # 지금 champion(v3) 판정은 정상
        self.assertFalse(checks.check_spike([bad], "4"))
        self.assertIn("[롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v4 → v3",
                      checks.rollback_message([bad, bad], "4", "3"))

    def test_until_day(self):
        q = timedelta(minutes=5)
        activity = [("3", T0 - timedelta(hours=2)), ("4", T0 - timedelta(hours=1)),
                    ("drift", T0 - timedelta(minutes=30)), ("5", T0 - timedelta(minutes=1))]   # 5일차는 송신 중
        self.assertEqual(checks.until_day("5", activity, T0, q), 5)        # 검사한 일차 그대로
        self.assertEqual(checks.until_day("05", activity, T0, q), 5)
        self.assertEqual(checks.until_day(7, activity, T0, q), 7)
        self.assertEqual(checks.until_day("drift", activity, T0, q), 4)    # 변형 배치 → 앞 숫자 일차
        self.assertEqual(checks.until_day("", activity, T0, q), 4)         # 비면 송신이 끝난 마지막 일차
        self.assertEqual(checks.until_day(None, activity, T0 + timedelta(minutes=10), q), 5)   # 5일차도 끝남
        self.assertIsNone(checks.until_day(None, [("drift", T0 - timedelta(hours=1))], T0, q))  # 숫자 일차 없음
        self.assertIsNone(checks.until_day(None, [], T0, q))
        self.assertEqual(checks.until_text(None), "재학습 폴더 없음 (최초 학습과 같은 데이터)")
        self.assertEqual(checks.until_text(5, "data/retrain/batch_05"), "배치 5 재학습 폴더 data/retrain/batch_05")

    def test_gate_choice(self):
        self.assertEqual(checks.gate_choice("promote"), "promote")
        self.assertEqual(checks.gate_choice(("reject", "F1 낮음")), "reject")
        self.assertEqual(checks.gate_choice(True), "promote")
        with self.assertRaises(ValueError):
            checks.gate_choice("maybe")

    def test_batch_files_and_next_drift_day(self):
        """드리프트 검사는 ④ 배치 파일 data/batches/batch_NN.csv 를 본다 (블록 단위 운영)."""
        data = self.w.dir / "data"
        self.assertEqual(checks.batch_file(data, "5"), data / "batches" / "batch_05.csv")
        self.assertEqual(checks.batch_file(data, "drift"), data / "batches" / "batch_drift.csv")
        self.assertEqual(checks.day_file(data, "5").name, "day_05.csv")    # ② 24시간 재생용은 그대로
        self.w.write_day_file("4")                                          # 옛 일차 파일만 있으면 검사하지 않는다
        self.w.write_batch_file("5")
        self.w.write_batch_file("drift")
        quiet = timedelta(seconds=20)
        act = [("4", T0), ("5", T0), ("drift", T0 + timedelta(seconds=50))]
        now = T0 + timedelta(minutes=1)
        self.assertEqual(checks.next_drift_day(act, set(), data, now, quiet)[0], "5")       # 4일차는 파일 없음
        self.assertIsNone(checks.next_drift_day(act, {"5"}, data, now, quiet))              # drift 는 아직 송신 중
        self.assertEqual(checks.next_drift_day(act, {"5"}, data, now + quiet, quiet)[0], "drift")


class NotifyTests(Base):
    def deliveries(self):
        with opsdb.opened(self.w.db) as con:
            return opsdb.deliveries(con)

    def test_delivery_recorded_per_channel(self):
        """피드백 2: 채널마다 결과와 응답 시각을 alert_delivery 에 남긴다."""
        out = notify.notify("anomaly", "[이상] 시험")
        rows = self.deliveries()
        self.assertEqual([(r["channel"], r["status"]) for r in rows], [("slack#alerts", "delivered"), ("email", "delivered")])
        self.assertTrue(all(r["at"] and r["alert_ts"] == out["ts"] and r["elapsed_ms"] >= 0 for r in rows), rows)
        self.assertEqual([d["status"] for d in out["delivery"]], ["delivered", "delivered"])

    def test_delivery_recorded_without_destination(self):
        """발송처가 하나도 없어도 alerts 와 alert_delivery 에 '안 보냄' 이 남는다."""
        os.environ.update({"SLACK_WEBHOOK_ALERTS": "", "SLACK_WEBHOOK_PIPELINE": "", "SMTP_HOST": "-"})   # - = 메일 끔
        cfg.reload()
        try:
            out = notify.notify("rollback", "[롤백] 시험")
        finally:
            os.environ.update({k: self.w.env[k] for k in ("SLACK_WEBHOOK_ALERTS", "SLACK_WEBHOOK_PIPELINE", "SMTP_HOST")})
            cfg.reload()
        self.assertEqual(out["sent_to"], "-")
        self.assertEqual(self.w.alerts("rollback")[0]["sent_to"], "-")
        rows = self.deliveries()
        self.assertEqual([(r["channel"], r["status"], r["at"]) for r in rows],
                         [("slack#alerts", "not_configured", None), ("slack#pipeline", "not_configured", None),
                          ("email", "not_configured", None)])

    def test_delivery_failure_recorded(self):
        os.environ["SLACK_WEBHOOK_ALERTS"] = "http://127.0.0.1:9/alerts"   # 아무도 안 받는 곳
        cfg.reload()
        try:
            notify.notify("drift", "[드리프트] 시험")
        finally:
            os.environ["SLACK_WEBHOOK_ALERTS"] = self.w.env["SLACK_WEBHOOK_ALERTS"]
            cfg.reload()
        row = self.deliveries()[0]
        self.assertEqual((row["channel"], row["status"]), ("slack#alerts", "failed"))
        self.assertTrue(row["detail"])

    def test_routes_by_kind(self):
        expect = {"anomaly": "slack#alerts,email", "pipeline": "slack#pipeline,email",
                  "rollback": "slack#alerts,slack#pipeline,email", "model": "slack#pipeline", "drift": "slack#alerts"}
        for kind, sent in expect.items():
            self.assertEqual(notify.notify(kind, f"[{kind}] 시험")["sent_to"], sent, kind)
        self.assertEqual(len(self.w.alerts()), 5)
        self.assertEqual(len(self.w.slack.texts("alerts")), 3)
        self.assertEqual(len(self.w.slack.texts("pipeline")), 3)
        self.assertEqual(len(self.w.smtp.mails), 3)
        subject = email.message_from_string(self.w.smtp.mails[0], policy=email.policy.default)["Subject"]
        self.assertEqual(subject, "[HDFS 운영] [anomaly] 시험")  # 한글 제목이 깨지지 않는다

    def test_send_test_reaches_both(self):
        r = notify.send_test()
        self.assertEqual(r["sent_to"], "slack#pipeline,email")
        self.assertIn("[시험] 알림 연결 확인", self.w.slack.texts("pipeline")[0])
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            self.assertEqual(notify.main(["--test"]), 0)
        out = json.loads(buf.getvalue())  # 명세서 15장: CLI 결과는 JSON
        self.assertEqual((out["sent_to"], out["ok"]), ("slack#pipeline,email", True))
        self.assertNotIn(self.w.slack.url, buf.getvalue())  # 웹훅 주소는 출력에도 없다

    def test_same_run_only_once(self):
        a = notify.notify("anomaly", "[이상] 첫 번째", tag="구간 A")
        b = notify.notify("anomaly", "[이상] 다시 보냄", tag="구간 A")
        c = notify.notify("anomaly", "[이상] 다른 구간", tag="구간 B")
        self.assertEqual((a["skipped"], b["skipped"], c["skipped"]), ("", "같은 실행", ""))
        self.assertEqual(len(self.w.alerts("anomaly")), 2)
        self.assertEqual([a["ts"], c["ts"]], [r["ts"] for r in self.w.alerts("anomaly")])   # 돌려준 ts = alerts.ts
        self.assertTrue(self.w.alerts("anomaly")[0]["message"].endswith("· 구간 A"))

    def test_cooldown(self):
        cd = timedelta(minutes=3)
        notify.notify("pipeline", "[실패] monitor_dag.check_api_health · 원인 1", cooldown=cd)
        r = notify.notify("pipeline", "[실패] monitor_dag.check_api_health · 원인 2", cooldown=cd)
        self.assertEqual(r["skipped"], "쿨다운")
        r = notify.notify("pipeline", "[실패] train_dag.train · 원인", cooldown=cd)
        self.assertEqual(r["skipped"], "")

    def test_records_even_when_nothing_reachable(self):
        os.environ.update({"SLACK_WEBHOOK_ALERTS": "http://127.0.0.1:9/x", "SMTP_PORT": "9"})
        cfg.reload()
        r = notify.notify("anomaly", "[이상] 갈 곳 없음")
        self.assertEqual(r["sent_to"], "-")
        self.assertEqual(len(self.w.alerts()), 1)
        with self.assertRaises(ValueError):
            notify.notify("weird", "x")

    def test_on_failure_once_per_run(self):
        class TI:
            dag_id, task_id, run_id, max_tries = "monitor_dag", "check_api_health", "scheduled__1", 3
            log_url = "http://localhost:8080/log?x=1"

        ctx = {"task_instance": TI(), "exception": api.ApiError("GET /health 연결 실패")}
        notify.on_failure(ctx)
        notify.on_failure(ctx)  # 같은 실행에서 다른 태스크가 또 실패해도 1번
        rows = self.w.alerts("pipeline")
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]["message"].startswith(
            "[실패] monitor_dag.check_api_health · 3회 재시도 후 실패 · ApiError: GET /health 연결 실패 · 로그 http"))
        self.assertIn("실행 monitor_dag/scheduled__1", rows[0]["message"])

    def test_webhook_url_never_stored(self):
        notify.notify("rollback", "[롤백] 시험")
        for row in self.w.alerts():
            self.assertNotIn(self.w.slack.url, row["message"] + row["sent_to"])

    def test_on_failure_timeout_reason(self):
        """멈춘 작업(Airflow execution_timeout)은 원인을 '시간 제한 N초 초과' 로 알린다."""
        AirflowTaskTimeout = type("AirflowTaskTimeout", (Exception,), {})

        class TI:
            dag_id, task_id, run_id, max_tries = "train_dag", "train", "manual__1", 1
            task = type("Task", (), {"execution_timeout": timedelta(seconds=1800)})()

        notify.on_failure({"task_instance": TI(), "exception": AirflowTaskTimeout("Timeout, PID: 123")})
        rows = self.w.alerts("pipeline")
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0]["message"].startswith("[실패] train_dag.train · 1회 재시도 후 실패 · 시간 제한 1800초 초과"),
                        rows[0]["message"])


class MailTests(Base):
    """실제 메일함으로 보내기: SMTP 로그인·STARTTLS·SSL. 가짜 SMTP 서버와 smtplib 바꿔 끼우기로 시험한다."""

    def setUp(self):
        super().setUp()
        self._saved: dict = {}

    def tearDown(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        super().tearDown()

    def use(self, **env) -> cfg.Settings:
        for k, v in env.items():
            self._saved.setdefault(k, os.environ.get(k))
            os.environ[k] = v
        return cfg.reload()

    def test_login_with_account(self):
        self.use(SMTP_USER="ops.bot@example.test", SMTP_PASSWORD="app-pass-1234")
        self.w.smtp.password = "app-pass-1234"
        r = notify.notify("anomaly", "[이상] 실제 메일함 시험")
        self.assertEqual(r["sent_to"], "slack#alerts,email")
        self.assertEqual(self.w.smtp.logins, [("ops.bot@example.test", "app-pass-1234")])
        mail = email.message_from_string(self.w.smtp.mails[0], policy=email.policy.default)
        self.assertEqual(mail["From"], "ops.bot@example.test")  # ALERT_EMAIL_FROM 을 안 정하면 로그인 계정
        self.assertEqual(mail["To"], "team@example.test")

    def test_mailhog_no_login(self):
        notify.notify("anomaly", "[이상] MailHog")
        self.assertEqual((len(self.w.smtp.mails), self.w.smtp.logins), (1, []))  # 계정이 없으면 로그인하지 않는다

    def test_wrong_password_logged_without_secret(self):
        self.use(SMTP_USER="ops.bot@example.test", SMTP_PASSWORD="wrong-SECRET")
        self.w.smtp.password = "right"
        with self.assertLogs("hdfs.notify", "WARNING") as logs:
            r = notify.notify("anomaly", "[이상] 비밀번호 틀림")
        self.assertEqual(r["sent_to"], "slack#alerts")  # 메일만 빠지고 Slack·기록은 그대로
        self.assertEqual((self.w.smtp.mails, len(self.w.alerts())), ([], 1))
        text = "\n".join(logs.output)
        self.assertIn("메일 로그인 실패", text)
        self.assertIn("535", text)
        self.assertNotIn("SECRET", text)

    def test_starttls_and_ssl(self):
        """587 → 평문 연결 뒤 STARTTLS 후 로그인, 465 → 처음부터 SSL. 둘 다 인증서를 확인한다."""
        for port, name in (("587", "SMTP"), ("465", "SMTP_SSL")):
            s = self.use(SMTP_HOST="smtp.example.test", SMTP_PORT=port, SMTP_USER="ops.bot@example.test",
                         SMTP_PASSWORD="app-pass")
            with mock.patch.object(notify.smtplib, name) as cls:
                self.assertTrue(notify.send_email("[HDFS 운영] 시험", "본문", s), port)
            smtp = cls.return_value
            self.assertEqual(cls.call_args.args, ("smtp.example.test", int(port)))
            if name == "SMTP":
                smtp.starttls.assert_called_once()
                context = smtp.starttls.call_args.kwargs["context"]
            else:
                smtp.starttls.assert_not_called()
                context = cls.call_args.kwargs["context"]
            self.assertIsInstance(context, ssl.SSLContext)
            self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
            smtp.login.assert_called_once_with("ops.bot@example.test", "app-pass")
            smtp.send_message.assert_called_once()

    def test_starttls_refused_fails_softly(self):
        self.use(SMTP_SECURITY="starttls")  # 가짜 서버는 STARTTLS 를 내세우지 않는다
        with self.assertLogs("hdfs.notify", "WARNING") as logs:
            r = notify.notify("pipeline", "[실패] 암호화 안 되는 서버")
        self.assertEqual(r["sent_to"], "slack#pipeline")
        self.assertIn("starttls", "\n".join(logs.output))
        self.assertEqual(self.w.smtp.mails, [])


class MonitorTests(Base):
    def test_day5_rate_sends_one_alert(self):
        self.w.add_predictions(T0, 2000, 106, "3")  # 5일차 2,000건, 5.3%
        out = jobs.monitor_once(now=T0 + FIVE + timedelta(seconds=3))
        self.assertTrue(out["alert"]["sent_to"].startswith("slack#alerts"))
        self.assertIsNone(out["rollback"])
        msg = self.w.alerts("anomaly")[0]["message"]
        self.assertTrue(msg.startswith("[이상] 최근 5분 2,000건 중 106건(5.3%) · 모델 v3 · 감시 주기 5분 · 예: blk_3_0"), msg)
        jobs.monitor_once(now=T0 + FIVE + timedelta(seconds=40))  # 같은 구간을 다시 돌려도
        self.assertEqual(len(self.w.alerts("anomaly")), 1)       # 알림은 1번 (멱등)
        self.assertEqual(len(self.w.smtp.mails), 1)

    def test_normal_day_no_alert(self):
        self.w.add_predictions(T0, 2000, 79, "3")  # 1일차 3.97%
        out = jobs.monitor_once(now=T0 + FIVE)
        self.assertIsNone(out["alert"])
        self.assertEqual(self.w.alerts(), [])
        self.assertEqual(self.w.timings(), [])     # 알림을 정하지 않은 창은 기록하지 않는다

    def test_alert_records_window_timing(self):
        self.w.add_predictions(T0, 2000, 106, "3", ts_format="naive")   # 5일차 5.3%, ② 시각 형식
        out = jobs.monitor_once(now=T0 + FIVE + timedelta(seconds=3))
        alert = self.w.alerts("anomaly")[0]
        rows = self.w.timings()
        self.assertEqual(len(rows), 1)
        t = rows[0]
        self.assertEqual((t["kind"], t["window_start"], t["window_end"], t["total"], t["anomalies"]),
                         ("anomaly", opsdb.iso(T0), opsdb.iso(T0 + FIVE), 2000, 106))
        # 첫 이상은 창 첫 줄, 10건째(1.35초 → 초 단위 1초)에 조건 충족
        self.assertEqual((t["first_anomaly_ts"], t["first_anomaly_block"], t["rule_met_ts"]),
                         (opsdb.iso(T0), "blk_3_0", opsdb.iso(T0 + timedelta(seconds=1))))
        self.assertEqual((t["sent_at"], t["sent_to"], t["skipped"], t["model_version"]),
                         (alert["ts"], alert["sent_to"], "", "3"))
        self.assertLessEqual(opsdb.parse_ts(t["decided_at"]), opsdb.parse_ts(t["sent_at"]))
        self.assertIn("구간 12-17 14:00~14:05 KST", alert["message"])      # 알림 문구의 창과 같은 창
        timing = out["alert"]["timing"]
        self.assertEqual(timing["first_anomaly_block"], "blk_3_0")
        self.assertIsNotNone(timing["decided_to_sent"])
        jobs.monitor_once(now=T0 + FIVE + timedelta(seconds=40))   # 같은 구간을 다시 돌리면
        self.assertEqual(len(self.w.alerts("anomaly")), 1)          # 알림은 1번, 건너뛴 기록이 남는다
        self.assertEqual([(r["skipped"], r["sent_at"]) for r in self.w.timings()],
                         [("", alert["ts"]), ("같은 실행", None)])
        with opsdb.opened(self.w.db) as con:                        # alerts 표의 열은 계약(ops_db) 그대로
            self.assertEqual([r[1] for r in con.execute("PRAGMA table_info(alerts)")],
                             ["ts", "kind", "message", "sent_to"])

    def test_timing_failure_does_not_block_alert(self):
        self.w.add_predictions(T0, 2000, 106, "3")
        boom = mock.Mock(side_effect=opsdb.sqlite3.OperationalError("database is locked"))
        with mock.patch.object(jobs, "log_alert_timing", boom), self.assertLogs("hdfs.jobs", "WARNING") as logs:
            out = jobs.monitor_once(now=T0 + FIVE + timedelta(seconds=3))
        self.assertTrue(out["alert"]["sent_to"].startswith("slack#alerts"))   # 알림은 그대로 간다
        self.assertNotIn("timing", out["alert"])
        self.assertEqual(len(self.w.alerts("anomaly")), 1)
        self.assertIn("alert_timing", logs.output[0])

    def test_latency_report_csv(self):
        with opsdb.opened(self.w.db) as con:
            opsdb.log_alert_timing(con, {
                "kind": "anomaly", "window_start": opsdb.iso(T0), "window_end": opsdb.iso(T0 + FIVE),
                "total": 2000, "anomalies": 106, "first_anomaly_ts": opsdb.iso(T0 + timedelta(seconds=3)),
                "first_anomaly_block": "blk_1", "rule_met_ts": opsdb.iso(T0 + timedelta(seconds=28)),
                "decided_at": opsdb.iso(T0 + FIVE + timedelta(seconds=2)),
                "sent_at": opsdb.iso(T0 + FIVE + timedelta(seconds=3)), "sent_to": "slack#alerts,email",
                "model_version": "3"})
        path = self.w.dir / "evidence" / "alert_latency.csv"
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            jobs.main(["latency", "--csv", str(path)])
        out = json.loads(buf.getvalue())
        self.assertEqual(len(out), 1)
        self.assertEqual((out[0]["window_kst"], out[0]["first_to_sent"], out[0]["rule_to_sent"], out[0]["end_to_sent"]),
                         ("구간 12-17 14:00~14:05 KST", 300.0, 275.0, 3.0))
        with path.open(encoding="utf-8-sig", newline="") as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(list(rows[0]), list(jobs.LATENCY_COLUMNS))
        self.assertEqual((rows[0]["first_anomaly_block"], rows[0]["skipped"], rows[0]["decided_to_sent"]),
                         ("blk_1", "", "1.0"))

    def test_bad_model_rolls_back_in_two_cycles(self):
        jobs.bad_model()                              # 시연 6단계: v4 강제 투입 + /reload
        self.assertEqual(self.w.read()["served"], "4")
        self.w.add_predictions(T0, 300, 300, "4")     # 1주기: 전부 이상
        first = jobs.monitor_once(now=T0 + FIVE)
        self.assertIsNone(first["rollback"])          # 1주기만으로는 롤백하지 않는다
        self.w.add_predictions(T0 + FIVE, 300, 300, "4")
        second = jobs.monitor_once(now=T0 + 2 * FIVE)  # 2주기 연속 → 롤백
        self.assertEqual(second["rollback"]["sent_to"], "slack#alerts,slack#pipeline,email")
        st = self.w.read()
        self.assertEqual((st["champion"], st["served"]), ("3", "3"))  # API 가 이전 버전으로 판정을 이어 간다
        self.assertIn("champion v4 → v3", self.w.alerts("rollback")[0]["message"])
        self.w.add_predictions(T0 + 2 * FIVE, 300, 9, "3")  # 롤백 뒤 v3 정상, 앞 주기의 v4 판정이 남아 있어도
        third = jobs.monitor_once(now=T0 + 3 * FIVE)
        self.assertIsNone(third["rollback"])                # 다시 롤백하지 않는다
        self.assertEqual(len(self.w.alerts("rollback")), 1)
        self.assertEqual([x[0] for x in st["log"]], ["bad", "rollback"])

    def test_api_down_one_failure_alert(self):
        os.environ.update({"TASK_RETRIES": "1", "TASK_RETRY_DELAY_SEC": "0"})
        cfg.reload()
        try:
            self.w.patch(api_down=True)
            with self.assertRaises(api.ApiError):
                jobs.check_api_health()
            jobs._with_retries("monitor_dag.check_api_health", jobs.monitor_once)
            rows = self.w.alerts("pipeline")
            self.assertEqual(len(rows), 1)
            self.assertIn("[실패] monitor_dag.check_api_health · 1회 재시도 후 실패", rows[0]["message"])
            self.w.patch(api_down=False)  # 재시작 후 정상
            self.assertEqual(jobs.check_api_health()["version"], "3")
        finally:
            for k in ("TASK_RETRIES", "TASK_RETRY_DELAY_SEC"):
                os.environ.pop(k, None)

    def test_api_unreachable_is_api_error(self):
        os.environ["API_URL"] = "http://127.0.0.1:9"
        cfg.reload()
        with self.assertRaises(api.ApiError) as e:
            api.health()
        self.assertIn("연결 실패", str(e.exception))
        self.assertIsNone(api.served_version())


class GroupAlertTests(Base):
    """피드백 1: 같은 장애가 이어지는 동안 묶음 알림 (24시간 모드 기본값과 같은 설정)."""
    env = {"MONITOR_EVERY_SEC": "60", "ALERT_WINDOW_SEC": "3000", "ALERT_GROUP_GAP_SEC": "1800",
           "ALERT_REMIND_SEC": "14400", "ALERT_COOLDOWN_SEC": "0"}   # 쿨다운은 실제 시계로 재서 시험 시간에선 끔

    def test_incident_states(self):
        s = cfg.S
        m = lambda k: T0 + timedelta(minutes=k)  # noqa: E731
        self.assertEqual(checks.incident([], m(0), s)["state"], "new")
        self.assertEqual(checks.incident([(m(0), m(0))], m(31), s)["state"], "new")        # 31분 조용 → 새 장애
        inc = checks.incident([(m(0), m(0)), (m(1), None), (m(20), None)], m(21), s)
        self.assertEqual((inc["state"], inc["since"], inc["checks"]), ("ongoing", m(0), 4))
        inc = checks.incident([(m(k), m(0) if k == 0 else None) for k in range(240)], m(240), s)
        self.assertEqual((inc["state"], inc["checks"]), ("remind", 241))                   # 4시간 → 지속 알림
        self.assertEqual(checks.incident([(m(0), None)], m(0), s)["state"], "new")         # 같은 창은 앞선 것이 아님
        inc = checks.incident([(m(0), None), (m(1), None)], m(2), s)                      # 첫 알림이 쿨다운에 막혔으면
        self.assertEqual((inc["state"], inc["since"]), ("new", m(0)))                     # 지속이 아니라 다시 [이상]

    def test_group_off_by_default(self):
        os.environ.pop("ALERT_GROUP_GAP_SEC")
        os.environ.pop("ALERT_REMIND_SEC")
        s = cfg.reload()
        self.assertEqual((s.alert_group_gap, s.alert_remind), (timedelta(0), timedelta(0)))
        self.assertEqual(checks.incident([(T0, T0)], T0 + timedelta(minutes=1), s)["state"], "new")

    def test_long_incident_alerts_grouped(self):
        """0.2건/초(1분 12건)에 이상 8% 가 6시간 이어지고 80분 조용한 뒤 다시 30분: 알림 3건.
        50분 창이라 이상이 멈춘 뒤에도 창 안 이상이 24건(4%) 아래로 내려갈 때까지는 조건이 이어진다."""
        minute = timedelta(minutes=1)
        plan = [1] * 360 + [0] * 80 + [1] * 30   # 분마다 이상 건수
        outs = []
        for k, bad in enumerate(plan):
            self.w.add_predictions(T0 + minute * k, 12, bad, "3", span=minute)
            outs.append(jobs.monitor_once(now=T0 + minute * (k + 1) + timedelta(seconds=2)))
        sent = [(i, o["alert"]["incident"]["state"]) for i, o in enumerate(outs)
                if o["alert"] and not o["alert"]["skipped"]]
        self.assertEqual([s for _, s in sent], ["new", "remind", "new"], sent)
        first, remind, again = (i for i, _ in sent)
        self.assertEqual(first, 9)                    # 10분째(이상 10건 · 8.3%)에 첫 알림
        self.assertEqual(remind - first, 240)         # 4시간 뒤 지속 알림 1건
        self.assertEqual(again, 440 + 23)             # 50분 창이 꽉 차 있어 600건 중 24건(4%)째에 다시 채움 → 새 장애
        msgs = [r["message"] for r in self.w.alerts("anomaly")]
        self.assertTrue(msgs[0].startswith("[이상] 최근 50분 120건 중 10건(8.3%) · 모델 v3 · 감시 주기 1분"), msgs[0])
        self.assertTrue(msgs[1].startswith("[이상 지속] 12-17 14:10 KST 부터 4시간 계속 · 조건 충족 241번"
                                           " · 다음 지속 알림 4시간 뒤 · 최근 50분 600건 중 50건(8.3%)"), msgs[1])
        rows = self.w.timings()
        self.assertEqual(sum(1 for r in rows if r["skipped"].startswith("묶음")), len(rows) - 3)
        self.assertEqual(len(self.w.smtp.mails), 3)


class AlertSimTests(unittest.TestCase):
    """alertsim: 운영과 같은 판단 코드로 일차 파일의 알림 수를 모의 계산 (피드백 1 표)."""

    def test_day5_like_file(self):
        from common import alertsim
        flags = ([True] + [False] * 19) * 1200 + [False] * 4000 + ([True] * 3 + [False] * 27) * 200
        rows = {r["key"]: r for r in alertsim.report(flags, 0.2, ["now", "50m", "24h"])}
        self.assertEqual(rows["now"]["alerts"], 0)                   # 1분 창은 12블록이라 못 채움
        self.assertEqual(rows["50m"]["alerts"], 40 + 10)             # 600블록 창마다 알림 (억제 없음)
        r = rows["24h"]        # 장애 두 번(33시간·8시간) → 새 장애 2 + 4시간마다 지속 8 + 2
        self.assertEqual((r["new"], r["remind"], r["incidents"], r["caught"]), (2, 10, 2, 2))
        self.assertLess(r["longest_silent_h"], 8)                    # 지속 4시간 + 장애 사이 조용한 구간
        self.assertLessEqual(r["first_delay_min"], 1.0)
        self.assertLessEqual(r["per24"], 12)


class DemoMonitorTests(Base):
    demo = True

    def test_demo_cooldown_keeps_failure_alert_single(self):
        class TI:
            dag_id, task_id, max_tries, log_url = "monitor_dag", "check_api_health", 1, ""

        for i in range(4):  # 30초마다 실패해도 쿨다운(3분) 동안 1건
            ti = TI()
            ti.run_id = f"scheduled__{i}"
            notify.on_failure({"task_instance": ti, "exception": api.ApiError("down")})
        self.assertEqual(len(self.w.alerts("pipeline")), 1)
        self.assertTrue(self.w.slack.texts("pipeline")[0].startswith("(시연) [실패]"))

    def test_demo_cooldown_suppressed_alert_recorded(self):
        half = timedelta(seconds=30)                                   # 시연 감시 주기
        self.w.add_predictions(T0, 600, 60, "3", span=half)            # 10% · 60건
        jobs.monitor_once(now=T0 + half + timedelta(seconds=1))
        self.w.add_predictions(T0 + half, 600, 60, "3", span=half)     # 다음 창도 10%
        second = jobs.monitor_once(now=T0 + 2 * half + timedelta(seconds=1))
        self.assertEqual(second["alert"]["skipped"], "쿨다운")          # 3분 쿨다운 → 보내지 않음
        self.assertEqual(len(self.w.alerts("anomaly")), 1)
        rows = self.w.timings()
        self.assertEqual([(r["window_start"], r["skipped"]) for r in rows],
                         [(opsdb.iso(T0), ""), (opsdb.iso(T0 + half), "쿨다운")])
        self.assertIsNone(rows[1]["sent_at"])
        self.assertIsNone(second["alert"]["timing"]["first_to_sent"])


class TrainTests(Base):
    def test_promote_and_reload(self):
        r = jobs.train_flow(tag="실행 train_dag/manual__1")
        st = self.w.read()
        self.assertEqual((st["champion"], st["previous"], st["served"]), ("4", "3", "4"))
        self.assertEqual(r["sent_to"], "slack#pipeline")
        self.assertTrue(self.w.alerts("model")[0]["message"].startswith("[승격] v3 → v4 champion"))

    def test_flow_linked_by_run_id(self):
        """피드백 4: 정답 대기 → 후보 평가 → 승격 → API 버전 확인이 실행 ID 하나로 retrain_runs 에 남는다."""
        r = jobs.train_flow(day="5", tag="실행 train_dag/drift__scheduled__1")
        self.assertIn("API v4 확인", self.w.alerts("model")[0]["message"])
        with opsdb.opened(self.w.db) as con:
            rows = opsdb.retrain_runs(con)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((row["run_id"], row["batch"], row["candidate"], row["decision"], row["champion"],
                          row["api_version"], row["api_ok"]),
                         ("실행 train_dag/drift__scheduled__1", 5, "4", "promote", "4", "4", 1))
        self.assertTrue(row["folder"].endswith("batch_05"))
        self.assertEqual(r["check"]["decision"], "promote")

    def test_check_api_mismatch_is_error(self):
        """API 가 champion 과 다른 버전을 쓰고 있으면 오류 (→ Airflow 재시도 → [실패] 알림). 기록은 api_ok=0 으로 남긴다."""
        self.w.patch(served="2")   # 가짜 API 가 champion(v3) 과 다른 버전을 쓰고 있다
        with self.assertRaises(api.ApiError):
            jobs.check_api("train_dag/manual__9", "4", {"batch": 1}, {"reason": "manual"})
        with opsdb.opened(self.w.db) as con:
            row = opsdb.retrain_runs(con)[-1]
        self.assertEqual((row["decision"], row["champion"], row["api_version"], row["api_ok"]), ("reject", "3", "2", 0))

    def test_reject_keeps_champion(self):
        self.w.patch(gate_result="reject")
        jobs.train_flow()
        st = self.w.read()
        self.assertEqual((st["champion"], st["served"]), ("3", "3"))
        self.assertTrue(self.w.alerts("model")[0]["message"].startswith("[거부] v4 · "))

    def train_log(self):
        return self.w.train_log()

    def retrain_dir(self, batch: int) -> str:
        return str(self.w.dir / "data" / "retrain" / f"batch_{batch:02d}")

    def test_until_day_given(self):
        """② 재학습 순서: ④ build → save 로 폴더 → ① run(retrain_dir=폴더) → ④ 기록·기준 → ① gate → promote."""
        jobs.train_flow(day="6")
        folder = self.retrain_dir(6)
        self.assertEqual(self.train_log()[-1][2:], ["auto", "-", folder])   # 기본 auto (LR·RF 비교), until_day 는 같이 넘기지 않는다
        steps = [x[0] for x in self.w.read()["log"] if x[0] in ("retrain_build", "retrain_save", "train", "record",
                                                                  "baseline", "promote")]
        self.assertEqual(steps, ["retrain_build", "retrain_save", "train", "record", "baseline", "promote"])   # 심사 전에 기록
        log = self.w.read()["log"]
        self.assertIn(["record", "4", folder], log)
        self.assertIn(["baseline", "4", folder], log)
        self.assertEqual(self.w.read()["champion"], "4")

    def test_until_day_from_finished_days(self):
        self.w.add_predictions(T0 - timedelta(hours=1), 100, 3, "3", day=4, ts_format="naive")
        self.w.add_predictions(T0 - timedelta(minutes=30), 100, 3, "3", day=5, ts_format="naive")
        self.w.add_predictions(T0, 100, 3, "3", day=6, span=timedelta(minutes=1), ts_format="naive")   # 송신 중
        jobs.train_flow(now=T0 + timedelta(minutes=2))
        self.assertEqual(self.train_log()[-1][4], self.retrain_dir(5))     # 아직 보내는 6배치는 넣지 않는다

    def test_until_day_none_calls_like_v1(self):
        jobs.train_flow()                                                   # 판정이 하나도 없으면
        self.assertEqual(self.train_log()[-1][3:], ["-", None])            # run(model_type) 그대로 (최초 학습 데이터)
        self.assertNotIn("record", [x[0] for x in self.w.read()["log"]])    # 재학습 폴더가 없으면 ④ 기록도 없음

    def test_train_cli_day(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            jobs.main(["train", "--model-type", "logistic_regression", "--day", "3"])
        self.assertEqual(self.train_log()[-1][2:], ["logistic_regression", "-", self.retrain_dir(3)])

    def test_review_not_ready_waits_then_retries(self):
        """③ 정답 기다리기: ④ ReviewNotReady 면 실패가 아니라 대기 → 정답이 오면 다시 해서 재학습."""
        self.w.patch(review_missing=["5"])
        r = jobs.train_flow(day="5", tag="t1")
        self.assertEqual(r["waiting"], 5)
        self.assertEqual(self.train_log(), [])                               # 학습하지 않음
        msgs = [a["message"] for a in self.w.alerts("pipeline")]
        self.assertEqual(len(msgs), 1)
        self.assertTrue(msgs[0].startswith("[재학습 대기] 배치 5 · 검수 정답이 덜 옴"), msgs[0])
        self.assertIsNone(jobs.wait_review("5", tag="정답 대기 t1"))          # 아직이면 알림은 다시 안 보냄
        self.assertEqual(len(self.w.alerts("pipeline")), 1)
        self.w.patch(review_missing=[])
        plan = jobs.wait_review("5", tag="정답 대기 t1")
        self.assertEqual(plan, {"batch": 5, "folder": self.retrain_dir(5)})
        jobs.train_flow(day="5")
        self.assertEqual(self.train_log()[-1][4], self.retrain_dir(5))
        self.assertEqual(self.w.read()["champion"], "4")

    def test_reload_mismatch_is_error(self):
        self.w.patch(api_down=False)
        info = jobs.promote(jobs.train())
        self.w.patch(champion="9")  # API 가 다른 버전을 올리면 승격 알림 대신 오류 → 재시도
        with self.assertRaises(api.ApiError):
            jobs.reload_api(info)
        self.assertEqual(self.w.alerts("model"), [])


class DriftTests(Base):
    def test_finished_day_checked_once(self):
        self.w.write_batch_file("5")
        self.w.add_predictions(T0, 100, 5, "3", day=5, span=timedelta(minutes=1))
        sending = T0 + timedelta(seconds=70)             # 마지막 판정 10초 뒤: 아직 송신 중으로 본다
        self.assertIsNone(jobs.drift_once(now=sending))
        done = T0 + timedelta(minutes=10)
        self.assertIsNotNone(jobs.drift_once(now=done))  # 송신이 끝난 5일차 검사, 감지 안 됨
        self.assertIsNone(jobs.drift_once(now=done))     # 이미 잰 일차는 다시 재지 않는다
        self.assertEqual(self.w.alerts(), [])
        self.assertEqual([x for x in self.w.read()["log"] if x[0] == "train"], [])

    def test_drift_batch_triggers_retrain(self):
        self.w.write_batch_file("drift")
        self.w.patch(drift_share={"drift": 0.276})
        self.w.add_predictions(T0 - timedelta(hours=1), 100, 3, "3", day=5, ts_format="naive")   # 앞서 보낸 5일차
        r = jobs.drift_once({"day": "drift"}, now=T0)
        self.assertTrue(r["detected"])
        self.assertEqual(r["drift_share"], 0.276)
        msg = self.w.alerts("drift")[0]["message"]           # ④ 가 drift_items 를 안 남기면 비율만
        self.assertTrue(msg.startswith("[드리프트] day_drift · 넘은 항목 비율 0.28 → 재학습 시작"), msg)
        self.assertEqual(r["judged"], [])
        self.assertEqual(self.w.read()["champion"], "4")  # 재학습 → 게이트 통과 → 승격
        self.assertEqual(len(self.w.alerts("model")), 1)
        train = self.w.train_log()
        self.assertEqual(train[-1][4], str(self.w.dir / "data" / "retrain" / "batch_05"))   # 변형 배치 앞 숫자 배치(5)로 재학습 폴더

    def test_drift_items_named_in_alert(self):
        """④ 가 drift_items 에 항목별 결과를 남기면 알림에 '주요 항목 n/4 넘음 (이름)' 으로 적는다.
        임계값 없이 거리만 기록한 항목(exceeded NULL)은 판정 항목이 아니라 세지 않는다."""
        self.w.write_batch_file("5")
        items = [["쓰기 멈춤", 1], ["복제·여분 삭제", 0], ["삭제 오류", 1], ["삭제 뒤 저장", 0], ["흐름 전체", None]]
        self.w.patch(drift_share={"5": 0.5}, drift_items={"5": items})
        r = jobs.drift_once({"day": "5"}, now=T0)
        self.assertTrue(r["detected"])
        self.assertEqual(r["judged"], [["쓰기 멈춤", True], ["복제·여분 삭제", False], ["삭제 오류", True],
                                       ["삭제 뒤 저장", False]])
        msg = self.w.alerts("drift")[0]["message"]
        self.assertTrue(msg.startswith("[드리프트] 5일차 · 주요 항목 2/4 넘음 (쓰기 멈춤, 삭제 오류) → 재학습 시작"), msg)

    def test_drift_items_of_older_check_not_mixed(self):
        """같은 일차를 다시 재면 가장 최근 검사(같은 ts)의 항목만 읽는다."""
        self.w.write_batch_file("5")
        con = sqlite3.connect(self.w.db)
        con.execute("INSERT INTO drift (ts, day, drift_share, detected, report_path) VALUES "
                    "('2026-12-17 01:00:00', '5', 0.25, 0, 'r.html')")
        con.commit()
        con.close()
        with opsdb.opened(self.w.db) as con:
            self.assertEqual(opsdb.drift_judged(con, "5", "2026-12-17 01:00:00"), [])   # drift_items 표 없음
        self.w.patch(drift_share={"5": 0.75}, drift_items={"5": [["쓰기 멈춤", 1], ["삭제 오류", 1], ["삭제 뒤 저장", 1],
                                                                ["복제·여분 삭제", 0]]})
        r = jobs.drift_once({"day": "5"}, now=T0)
        self.assertEqual(sum(over for _, over in r["judged"]), 3)
        with opsdb.opened(self.w.db) as con:
            self.assertEqual(opsdb.drift_judged(con, "5", "2026-12-17 01:00:00"), [])   # 예전 검사 ts 에는 항목 없음
            self.assertEqual(opsdb.drift_judged(con, "5", None), [])

    def test_numeric_day_drift_trains_until_that_day(self):
        self.w.write_batch_file("7")
        self.w.patch(drift_share={"7": 0.31})
        jobs.drift_once({"day": "7"})
        train = self.w.train_log()
        self.assertEqual(train[-1][4], str(self.w.dir / "data" / "retrain" / "batch_07"))   # drift_dag 가 검사한 배치 그대로

    def test_manual_missing_file(self):
        with self.assertRaises(FileNotFoundError):
            jobs.pick_day({"day": "7"})

    def test_noday_batch_is_drift_batch(self):
        """② 송신기 --file data/day_drift.csv 는 day 없이(NULL) 저장한다 (part2-api 1차 구현).
        시각도 ② 형식("YYYY-MM-DD HH:MM:SS", UTC) 그대로 넣는다."""
        self.w.write_batch_file("drift")
        self.w.write_batch_file("5")
        self.w.patch(drift_share={"drift": 0.276})
        self.w.add_predictions(T0 - timedelta(minutes=30), 200, 9, "3", day=5, ts_format="naive")
        self.w.add_predictions(T0, 150, 0, "3", day=None, span=timedelta(minutes=1), ts_format="naive")
        done = T0 + timedelta(minutes=10)
        first = jobs.drift_once(now=done)                 # 먼저 들어온 5일차부터 (감지 안 됨)
        self.assertEqual((first["day"], first["detected"]), ("5", False))
        r = jobs.drift_once(now=done)                     # day 없는 150건 → "drift" 일차로 검사
        self.assertEqual((r["day"], r["detected"]), ("drift", True))
        self.assertTrue(r["path"].endswith("batch_drift.csv"), r["path"])
        self.assertEqual(self.w.read()["champion"], "4")  # 재학습 → 승격
        self.assertIsNone(jobs.drift_once(now=done))      # 한 번만

    def test_few_noday_rows_ignored(self):
        """Swagger 로 몇 건 시험한 판정(day 없음)은 변형 배치로 보지 않는다."""
        self.w.write_batch_file("drift")
        self.w.add_predictions(T0, 3, 0, "3", day=None, ts_format="naive")
        self.assertIsNone(jobs.drift_once(now=T0 + timedelta(minutes=10)))


class ExportTests(Base):
    """⑤ 대시보드(part5-dashboard)의 '알림 이력'·'DAG 실행 상태' 등록 형식."""

    def read_csv(self, path):
        import csv

        with open(path, encoding="utf-8-sig") as f:
            return list(csv.DictReader(f))

    def failure(self):
        class TI:
            dag_id, task_id, run_id, max_tries, log_url = "monitor_dag", "check_api_health", "scheduled__9", 3, ""

        notify.on_failure({"task_instance": TI(), "exception": api.ApiError("down")})

    def test_without_airflow_uses_failure_alerts(self):
        from common import export

        self.failure()
        notify.notify("anomaly", "[이상] 시험", tag="구간 A")
        out = self.w.dir / "reports" / "automation"
        r = export.export(out, airflow_url="http://127.0.0.1:9")
        self.assertEqual((r["alerts"], r["dag_runs"]), (2, 1))
        self.assertIn("연결 실패", r["dag_runs_source"])
        alerts = self.read_csv(out / "alerts.csv")
        self.assertEqual(list(alerts[0]), ["ts", "kind", "message", "sent_to"])
        runs = self.read_csv(out / "dag_runs.csv")
        self.assertEqual(list(runs[0]), ["dag_id", "state", "run_id", "ts", "try_number", "reason"])
        self.assertEqual((runs[0]["dag_id"], runs[0]["state"], runs[0]["run_id"]),
                         ("monitor_dag", "failed", "scheduled__9"))
        self.assertTrue(runs[0]["reason"].startswith("check_api_health: 3회 재시도 후 실패"))

    def test_with_airflow_rest_api(self):
        import base64
        import json as _json
        from http.server import BaseHTTPRequestHandler

        from automation_fakes import _Server

        from common import export

        seen = []

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                seen.append((self.path, self.headers.get("Authorization")))
                dag = self.path.split("/")[4]
                body = {"dag_runs": [{"dag_run_id": f"scheduled__{dag}", "state": "success", "run_type": "scheduled",
                                      "end_date": "2026-12-17T05:05:03+00:00", "conf": {}}]}
                raw = _json.dumps(body).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *a):
                pass

        srv = _Server(H)
        try:
            r = export.export(self.w.dir / "out", srv.url, "airflow", "pw")
        finally:
            srv.close()
        self.assertEqual((r["dag_runs"], r["dag_runs_source"]), (3, "Airflow REST API"))
        self.assertTrue(seen[0][0].startswith("/api/v1/dags/monitor_dag/dagRuns?"))
        self.assertEqual(seen[0][1], "Basic " + base64.b64encode(b"airflow:pw").decode())
        runs = self.read_csv(self.w.dir / "out" / "dag_runs.csv")
        self.assertEqual([x["dag_id"] for x in runs], ["monitor_dag", "train_dag", "drift_dag"])


if __name__ == "__main__":
    unittest.main()
