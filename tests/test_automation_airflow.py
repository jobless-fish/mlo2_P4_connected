"""③ DAG 6개를 실제 Airflow 로 한 번씩 돌려 보는 시험 (dag.test). Airflow 가 없으면 건너뛴다.

    pip install "apache-airflow==2.10.5" --constraint \
      https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt
    python -m unittest discover -s tests -p "test_automation_airflow.py" -v

임시 폴더에 Airflow 메타DB(SQLite)를 새로 만들고, ①②④ 는 가짜(tests/automation_fakes.py)를 쓴다.
"""
from __future__ import annotations

import importlib.util
import logging
import os
import sys
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HAS_AIRFLOW = importlib.util.find_spec("airflow") is not None

if HAS_AIRFLOW:  # airflow 를 import 하기 전에 설정을 정해야 한다
    _HOME = tempfile.TemporaryDirectory()
    os.environ.update({
        "AIRFLOW_HOME": _HOME.name,
        "AIRFLOW__CORE__DAGS_FOLDER": str(ROOT / "dags"),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{_HOME.name}/airflow.db",
        "AIRFLOW__CORE__UNIT_TEST_MODE": "False",
    })
    sys.path.insert(0, str(ROOT / "dags"))
    sys.path.insert(0, str(ROOT / "tests"))

T0_ARGS = (2026, 12, 17, 5, 0)


@unittest.skipUnless(HAS_AIRFLOW, "Airflow 가 설치되어 있지 않음")
class AirflowDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from automation_fakes import World

        from common import settings as cfg

        cls.w = World(demo=False)
        os.environ.update({"TASK_RETRIES": "1", "TASK_RETRY_DELAY_SEC": "1", "TASK_RETRY_MAX_DELAY_SEC": "1",
                           "TASK_TIMEOUT_SEC": "5",   # 멈춘 학습 시험용 (monitor_dag 는 평소 기본 300초)
                           "REVIEW_WAIT_SEC": "10",   # 정답 기다리기 시험용 (평소 600초)
                           "AIRFLOW_DB_CLEAN": "0", "AIRFLOW_LOG_DIR": str(cls.w.dir / "airflow-logs")})
        cfg.reload()
        logging.getLogger("airflow").setLevel(logging.WARNING)
        from airflow.models import DagBag
        from airflow.utils import db

        db.resetdb()
        cls.bag = DagBag(include_examples=False)
        cls.bag.sync_to_db()

    @classmethod
    def tearDownClass(cls):
        cls.w.close()
        for k in ("REVIEW_WAIT_SEC", "TASK_RETRIES", "TASK_RETRY_DELAY_SEC", "TASK_RETRY_MAX_DELAY_SEC", "TASK_TIMEOUT_SEC",
                  "AIRFLOW_DB_CLEAN", "AIRFLOW_LOG_DIR"):
            os.environ.pop(k, None)

    def setUp(self):
        self.w.reset()
        self.w.make_db()
        self.w.slack.got.clear()
        self.w.smtp.mails.clear()

    def states(self, dr) -> dict:
        return {ti.task_id: ti.state for ti in dr.get_task_instances()}

    def test_six_dags_load_without_errors(self):
        self.assertEqual(self.bag.import_errors, {})
        self.assertEqual(sorted(self.bag.dag_ids),
                         ["cleanup_dag", "drift_dag", "export_dag", "hubpush_dag", "monitor_dag", "train_dag"])
        for dag_id in ("cleanup_dag", "export_dag", "hubpush_dag"):   # 24시간 운영·D1·허브 설정이 없으면 손 실행만
            self.assertEqual(type(self.bag.get_dag(dag_id).timetable).__name__, "NullTimetable", dag_id)
        monitor = self.bag.get_dag("monitor_dag")
        self.assertEqual(monitor.timetable.summary, "*/5 * * * *")
        self.assertFalse(monitor.catchup)
        self.assertTrue(all(t.retry_exponential_backoff for t in monitor.tasks))
        self.assertEqual(type(self.bag.get_dag("train_dag").timetable).__name__, "NullTimetable")  # 수동·트리거만

    def test_monitor_alert_then_rollback(self):
        import pendulum

        t0 = pendulum.datetime(*T0_ARGS, tz="UTC")
        self.w.patch(champion="4", previous="3", served="4")  # 나쁜 모델 v4 가 돌고 있다
        # 손 실행은 실행 시각 바로 앞 5분이 집계 구간이다 → 앞 주기 [t0-10, t0-5), 이번 주기 [t0-5, t0)
        self.w.add_predictions(t0 - timedelta(minutes=10), 300, 300, "4")
        self.w.add_predictions(t0 - timedelta(minutes=5), 300, 300, "4")
        dr = self.bag.get_dag("monitor_dag").test(execution_date=t0)
        st = self.states(dr)
        self.assertEqual((st["send_alert"], st["rollback"]), ("success", "success"), st)
        self.assertEqual((self.w.read()["champion"], self.w.read()["served"]), ("3", "3"))
        self.assertIn("champion v4 → v3", self.w.alerts("rollback")[0]["message"])
        self.assertTrue(self.w.alerts("anomaly")[0]["message"].startswith("[이상] 최근 5분 300건 중 300건(100.0%)"))

    def test_monitor_quiet_day_skips_branches(self):
        import pendulum

        t0 = pendulum.datetime(*T0_ARGS, tz="UTC").add(hours=1)
        self.w.add_predictions(t0 - timedelta(minutes=5), 2000, 60, "3")  # 3% → 알림 없음
        dr = self.bag.get_dag("monitor_dag").test(execution_date=t0)
        st = self.states(dr)
        self.assertEqual((st["aggregate"], st["send_alert"], st["rollback"]), ("success", "skipped", "skipped"), st)
        self.assertEqual(dr.get_task_instance("aggregate").xcom_pull(task_ids="aggregate")["total"], 2000)
        self.assertEqual(self.w.alerts(), [])

    def test_monitor_api_down_retries_then_one_alert(self):
        import pendulum

        t0 = pendulum.datetime(*T0_ARGS, tz="UTC").add(hours=2)
        self.w.patch(api_down=True)
        dr = self.bag.get_dag("monitor_dag").test(execution_date=t0)
        st = self.states(dr)
        self.assertEqual(st["check_api_health"], "failed", st)
        self.assertEqual(st["aggregate"], "upstream_failed", st)
        ti = dr.get_task_instance("check_api_health")
        self.assertEqual(ti.try_number, 2)  # 처음 + 재시도 1번
        rows = self.w.alerts("pipeline")
        self.assertEqual(len(rows), 1, [r["message"] for r in rows])
        self.assertIn("[실패] monitor_dag.check_api_health · 1회 재시도 후 실패", rows[0]["message"])

    def test_every_task_has_time_limit(self):
        """멈춘 작업도 실패로 바뀌어 재시도·실패 알림이 가도록 모든 태스크에 execution_timeout."""
        for dag_id in self.bag.dag_ids:
            want = timedelta(seconds=300 if dag_id == "monitor_dag" else 5)
            for t in self.bag.get_dag(dag_id).tasks:
                self.assertEqual(t.execution_timeout, want, f"{dag_id}.{t.task_id}")

    def test_hung_train_times_out_then_one_alert(self):
        """멈춘 학습 → 5초 시간 제한 → 재시도가 남았으면 재시도 대기(알림 없음), 마지막 시도면 실패 알림 1건.

        시간 초과(AirflowTaskTimeout)는 BaseException 이다. Airflow 는 실패 처리(재시도 대기 또는 실패 + 콜백)를
        먼저 하고 다시 던지는데, 운영에서는 태스크 프로세스가 받지만 dag.test 는 Exception 만 잡아서 여기까지 올라온다.
        그래서 던져진 것을 받고 태스크 상태를 DB 에서 읽는다.
        """
        import pendulum
        from airflow.exceptions import AirflowTaskTimeout
        from airflow.models import DagRun

        dag = self.bag.get_dag("train_dag")
        train = dag.get_task("train")
        self.w.patch(train_sleep=60)
        t0 = pendulum.datetime(*T0_ARGS, tz="UTC").add(hours=3)

        def run(when):
            with self.assertRaises(AirflowTaskTimeout):
                dag.test(execution_date=when)
            return DagRun.find(dag_id="train_dag", execution_date=when)[0].get_task_instance("train")

        ti = run(t0)   # 재시도 1번 남음
        self.assertEqual((ti.state, ti.try_number), ("up_for_retry", 1))
        self.assertEqual(self.w.alerts("pipeline"), [])
        old = train.retries
        train.retries = 0   # 마지막 시도인 경우
        try:
            ti = run(t0.add(minutes=1))
        finally:
            train.retries = old
        self.assertEqual(ti.state, "failed")
        rows = self.w.alerts("pipeline")
        self.assertEqual(len(rows), 1, [r["message"] for r in rows])
        self.assertIn("[실패] train_dag.train · 0회 재시도 후 실패 · 시간 제한 5초 초과", rows[0]["message"])
        self.assertEqual(rows[0]["sent_to"], "slack#pipeline,email")

    def test_train_promote_and_reject(self):
        dag = self.bag.get_dag("train_dag")
        dr = dag.test(run_conf={"model_type": "random_forest"})
        st = self.states(dr)
        self.assertEqual((st["promote"], st["reload_api"], st["reject"]), ("success", "success", "skipped"), st)
        self.assertEqual(self.w.read()["served"], "4")
        self.w.patch(gate_result="reject")
        dr = dag.test(execution_date=dr.execution_date + timedelta(minutes=1))
        st = self.states(dr)
        self.assertEqual((st["promote"], st["reload_api"], st["reject"]), ("skipped", "skipped", "success"), st)
        self.assertEqual(st["check_api"], "success", st)                   # 거부해도 마지막에 API 버전 확인
        self.assertEqual(self.w.read()["champion"], "4")
        kinds = [r["message"][:4] for r in self.w.alerts("model")]
        self.assertEqual(kinds, ["[승격]", "[거부]"])

    def test_train_waits_for_review_then_retrains(self):
        """③ 정답 기다리기: ④ ReviewNotReady 면 wait_review 센서가 실패 대신 다시 해 보고, 정답이 오면 재학습한다."""
        import threading

        dag = self.bag.get_dag("train_dag")
        sensor = dag.get_task("wait_review")
        self.assertEqual((sensor.mode, sensor.soft_fail), ("reschedule", True))
        self.w.patch(review_missing=["5"])

        def arrive():   # 첫 확인 뒤 정답이 들어온다
            import time
            for _ in range(200):
                if any(x[0] == "retrain_build" for x in self.w.read()["log"]):
                    break
                time.sleep(0.05)
            self.w.patch(review_missing=[])

        threading.Thread(target=arrive, daemon=True).start()
        dr = dag.test(run_conf={"day": "5"})   # model_type 을 안 주면 auto
        st = self.states(dr)
        self.assertEqual((st["wait_review"], st["train"], st["record"], st["promote"]),
                         ("success", "success", "success", "success"), st)
        builds = [x for x in self.w.read()["log"] if x[0] == "retrain_build"]
        self.assertGreaterEqual(len(builds), 2)                                     # 한 번은 기다림
        folder = str(self.w.dir / "data" / "retrain" / "batch_05")
        self.assertEqual(self.w.train_log()[-1][2:], ["auto", "-", folder])
        self.assertIn(["record", "4", folder], self.w.read()["log"])
        self.assertEqual(st["check_api"], "success", st)
        from common import opsdb
        with opsdb.opened(self.w.db) as con:
            row = opsdb.retrain_runs(con)[-1]
        self.assertEqual((row["run_id"], row["decision"], row["champion"], row["api_version"], row["api_ok"]),
                         (f"train_dag/{dr.run_id}", "promote", "4", "4", 1))
        waits = [r["message"] for r in self.w.alerts("pipeline")]
        self.assertEqual(len(waits), 1, waits)
        self.assertTrue(waits[0].startswith("[재학습 대기] 배치 5"), waits[0])

    def test_review_timeout_skips_with_alert(self):
        """정답을 REVIEW_TIMEOUT_SEC 넘게 못 받으면 실패가 아니라 건너뜀 + "[재학습 건너뜀]". 학습·승격은 없다."""
        dag = self.bag.get_dag("train_dag")
        sensor = dag.get_task("wait_review")
        self.w.patch(review_missing=["5"])
        old = sensor.timeout
        sensor.timeout = 5
        try:
            dr = dag.test(run_conf={"day": "5"})
        finally:
            sensor.timeout = old
        st = self.states(dr)
        self.assertEqual((st["wait_review"], st["train"], st["promote"], st["reject"]),
                         ("skipped", "skipped", "skipped", "skipped"), st)
        self.assertEqual(self.w.train_log(), [])
        msgs = [r["message"] for r in self.w.alerts("pipeline")]
        self.assertEqual(len(msgs), 2, msgs)
        self.assertTrue(msgs[0].startswith("[재학습 대기] 배치 5"), msgs[0])
        self.assertTrue(msgs[1].startswith("[재학습 건너뜀] 배치 5 · 24시간 기다려도"), msgs[1])

    def test_review_stuck_is_failure_not_skip(self):
        """정답 확인이 작업 시간 제한(TASK_TIMEOUT_SEC)에 걸리면 soft_fail 로 묻히지 않고 실패 → [실패] 알림."""
        dag = self.bag.get_dag("train_dag")
        sensor = dag.get_task("wait_review")
        self.w.patch(build_sleep=60)
        old = sensor.retries
        sensor.retries = 0
        try:
            dr = dag.test(run_conf={"day": "5"})
        finally:
            sensor.retries = old
        st = self.states(dr)
        self.assertEqual((st["wait_review"], st["train"]), ("failed", "upstream_failed"), st)
        rows = self.w.alerts("pipeline")
        self.assertEqual(len(rows), 1, [r["message"] for r in rows])
        self.assertIn("[실패] train_dag.wait_review", rows[0]["message"])

    def test_drift_detected_triggers_train_dag(self):
        from airflow.models import DagRun

        self.w.write_batch_file("drift")
        self.w.patch(drift_share={"drift": 0.276})
        dr = self.bag.get_dag("drift_dag").test(run_conf={"day": "drift"})
        st = self.states(dr)
        self.assertEqual((st["notify_drift"], st["trigger_train"]), ("success", "success"), st)
        runs = DagRun.find(dag_id="train_dag")
        self.assertTrue(any((r.conf or {}).get("reason") == "drift" and r.conf.get("day") == "drift" for r in runs))
        # 피드백 4: train_dag 실행 ID 가 drift__<drift_dag 실행 ID> 이고 conf 에 drift_run 이 있다
        linked = [r for r in runs if r.run_id == f"drift__{dr.run_id}"]
        self.assertEqual(len(linked), 1, [r.run_id for r in runs])
        self.assertEqual(linked[0].conf.get("drift_run"), dr.run_id)
        self.assertTrue(self.w.alerts("drift")[0]["message"].startswith("[드리프트] day_drift"))

    def test_drift_nothing_to_check_short_circuits(self):
        dr = self.bag.get_dag("drift_dag").test()
        st = self.states(dr)
        self.assertEqual((st["pick_day"], st["run_drift"], st["trigger_train"]), ("success", "skipped", "skipped"), st)

    def test_cleanup_dag_prunes_old_rows(self):
        import pendulum

        t0 = pendulum.datetime(*T0_ARGS, tz="UTC").add(days=20)
        self.w.add_predictions(t0 - timedelta(days=10), 30, 0, "3", day=1, ts_format="naive")
        self.w.add_predictions(t0 - timedelta(days=1), 5, 0, "3", day=6, ts_format="naive")   # 최근 배치(3~6)만 남김
        dr = self.bag.get_dag("cleanup_dag").test(execution_date=t0)
        st = self.states(dr)
        self.assertEqual(set(st.values()), {"success"}, st)
        out = dr.get_task_instance("prune_ops_db").xcom_pull(task_ids="prune_ops_db")
        self.assertEqual(out["deleted"]["predictions"], 30)
        self.assertIn("skipped", dr.get_task_instance("airflow_db_clean").xcom_pull(task_ids="airflow_db_clean"))

    def test_export_dag_without_d1_skips(self):
        dr = self.bag.get_dag("export_dag").test()
        self.assertEqual(self.states(dr), {"export_d1": "success"})
        self.assertIn("skipped", dr.get_task_instance("export_d1").xcom_pull(task_ids="export_d1"))

    def test_hubpush_dag_without_hub_skips(self):
        dr = self.bag.get_dag("hubpush_dag").test()
        self.assertEqual(self.states(dr), {"push_hub": "success"})
        self.assertIn("skipped", dr.get_task_instance("push_hub").xcom_pull(task_ids="push_hub"))


if __name__ == "__main__":
    unittest.main()
