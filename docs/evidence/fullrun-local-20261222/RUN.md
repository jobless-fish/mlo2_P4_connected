# Airflow 전체 흐름 실행 기록 — 로컬, 고치지 않은 main (클라우드 세션, 실제 HDFS 데이터)

- 커밋 `d45b449` · 시작 2026-12-22T01:09:58.962+00:00 · 끝 2026-12-22T01:42:43.215+00:00 (UTC)
- 커밋 안 한 변경: 없음
- 설정: 모드=시연 · 감시 30초마다 · 알림 4% 이상·이상 10건 이상(최근 30초) · 같은 알림 180초에 한 번 · 재시도 1회 10초부터(최대 10초) · 시간 제한 감시 60초·그 밖 1800초 · 롤백 2주기 연속 15% 이상 · API http://127.0.0.1:8000 · DB /tmp/claude-0/s/505666629832/scratchpad/run/db/ops.db · Slack #alerts 켜짐 · Slack #pipeline 켜짐 · 메일 127.0.0.1:11025 · D1 꺼짐 · 허브 사본 꺼짐 · 정답 대기 30초마다·최대 86400초

## 단계

| 시각(KST) | 단계 | 내용 |
|---|---|---|
| 10:10:04 | start | 커밋 d45b449 · Airflow http://127.0.0.1:8080 · API http://127.0.0.1:8000 |
| 10:10:04 | initial | train_dag fullrun__initial__20261222T010958 실행 (최초 모델, auto) |
| 10:10:40 | initial | train_dag fullrun__initial__20261222T010958 → success |
| 10:10:43 | initial | -c import sys; from monitoring import record; record.log_initial(sys.argv[1]) 1… → 종료 코드 0 |
| 10:10:58 | initial | -m monitoring.baseline --model-version… → 종료 코드 0 |
| 10:10:59 | batch1 | monitor_dag·drift_dag·train_dag 켬 |
| 10:10:59 | send | 배치 1 송신 시작 (전부건, 초당 300, 정답 60초 늦게) |
| 10:29:54 | send | 배치 1 송신 끝 (종료 코드 0) |
| 10:30:25 | batch1 | 드리프트로 시작한 train_dag drift__scheduled__2026-12-22T01:29:00+00:00 |
| 10:31:42 | batch1 | train_dag drift__scheduled__2026-12-22T01:29:00+00:00 → success |
| 10:31:42 | rollback | drift_dag 멈춤 (배치 2 는 일부만 보냄) |
| 10:31:49 | rollback | dags/common/jobs.py bad-model… → 종료 코드 0 |
| 10:31:49 | rollback | 나쁜 모델 투입: API v2 → v3 |
| 10:31:49 | send | 배치 2 송신 시작 (20000건, 초당 300, 정답 0초 늦게) |
| 10:42:39 | rollback | 롤백 알림 있음 · API 버전 2 (원래 v2) |
| 10:42:43 | end | DAG 켜짐·꺼짐을 실행 전으로 되돌림: monitor_dag 멈춤, drift_dag 멈춤, train_dag 멈춤 |

## DAG 실행 (Run ID)

| DAG | Run ID | 상태 | 시작(KST) | 끝(KST) | 태스크 |
|---|---|---|---|---|---|
| monitor_dag | `scheduled__2026-12-22T01:15:30+00:00` | success | 10:16:00 | 10:16:04 | check_api_health=success, aggregate=success, rollback=skipped, check_spike=success, decide_alert=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-22T01:16:00+00:00` | success | 10:16:30 | 10:16:35 | check_api_health=success, aggregate=success, decide_alert=success, check_spike=success, rollback=skipped, send_alert=success |
| monitor_dag | `scheduled__2026-12-22T01:16:30+00:00` | success | 10:17:00 | 10:17:04 | check_api_health=success, aggregate=success, check_spike=success, rollback=skipped, decide_alert=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-22T01:17:30+00:00` | success | 10:18:00 | 10:18:04 | rollback=skipped, aggregate=success, check_api_health=success, check_spike=success, decide_alert=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-22T01:18:00+00:00` | success | 10:18:30 | 10:18:35 | check_api_health=success, aggregate=success, decide_alert=success, check_spike=success, send_alert=success, rollback=skipped |
| monitor_dag | `scheduled__2026-12-22T01:18:30+00:00` | success | 10:19:00 | 10:19:04 | aggregate=success, check_api_health=success, send_alert=success, rollback=skipped, decide_alert=success, check_spike=success |
| monitor_dag | `scheduled__2026-12-22T01:24:00+00:00` | success | 10:24:30 | 10:24:35 | check_api_health=success, aggregate=success, send_alert=success, rollback=skipped, check_spike=success, decide_alert=success |
| monitor_dag | `scheduled__2026-12-22T01:24:30+00:00` | success | 10:25:00 | 10:25:05 | rollback=skipped, aggregate=success, check_api_health=success, check_spike=success, send_alert=success, decide_alert=success |
| monitor_dag | `scheduled__2026-12-22T01:25:00+00:00` | success | 10:25:30 | 10:25:34 | check_api_health=success, aggregate=success, decide_alert=success, rollback=skipped, check_spike=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-22T01:31:30+00:00` | success | 10:32:00 | 10:32:04 | check_spike=success, aggregate=success, rollback=skipped, decide_alert=success, send_alert=success, check_api_health=success |
| monitor_dag | `scheduled__2026-12-22T01:32:00+00:00` | success | 10:32:30 | 10:32:37 | decide_alert=success, check_api_health=success, aggregate=success, check_spike=success, rollback=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-22T01:32:30+00:00` | success | 10:33:00 | 10:33:05 | check_api_health=success, aggregate=success, rollback=skipped, decide_alert=success, check_spike=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-22T01:35:30+00:00` | success | 10:36:00 | 10:36:05 | check_api_health=success, send_alert=success, aggregate=success, rollback=skipped, check_spike=success, decide_alert=success |
| monitor_dag | `scheduled__2026-12-22T01:41:30+00:00` | success | 10:42:00 | 10:42:05 | check_api_health=success, aggregate=success, check_spike=success, decide_alert=success, rollback=skipped, send_alert=success |
| drift_dag | `scheduled__2026-12-22T01:09:00+00:00` | success | 10:10:59 | 10:11:00 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:10:00+00:00` | success | 10:11:00 | 10:11:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:11:00+00:00` | success | 10:12:00 | 10:12:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:12:00+00:00` | success | 10:13:01 | 10:13:02 | pick_day=success, trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-22T01:13:00+00:00` | success | 10:14:00 | 10:14:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:14:00+00:00` | success | 10:15:00 | 10:15:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:15:00+00:00` | success | 10:16:00 | 10:16:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:16:00+00:00` | success | 10:17:00 | 10:17:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:17:00+00:00` | success | 10:18:00 | 10:18:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:18:00+00:00` | success | 10:19:00 | 10:19:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:19:00+00:00` | success | 10:20:00 | 10:20:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:20:00+00:00` | success | 10:21:00 | 10:21:01 | pick_day=success, trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-22T01:21:00+00:00` | success | 10:22:00 | 10:22:01 | run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success, trigger_train=skipped |
| drift_dag | `scheduled__2026-12-22T01:22:00+00:00` | success | 10:23:00 | 10:23:02 | pick_day=success, trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-22T01:23:00+00:00` | success | 10:24:00 | 10:24:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:24:00+00:00` | success | 10:25:00 | 10:25:02 | pick_day=success, trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-22T01:25:00+00:00` | success | 10:26:00 | 10:26:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, pick_day=success, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-22T01:26:00+00:00` | success | 10:27:00 | 10:27:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:27:00+00:00` | success | 10:28:00 | 10:28:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:28:00+00:00` | success | 10:29:00 | 10:29:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| drift_dag | `scheduled__2026-12-22T01:29:00+00:00` | success | 10:30:00 | 10:30:23 | pick_day=success, notify_drift=success, trigger_train=success, run_drift=success, decide=success |
| drift_dag | `scheduled__2026-12-22T01:30:00+00:00` | success | 10:31:00 | 10:31:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_day=success |
| train_dag | `fullrun__initial__20261222T010958` | success | 10:10:05 | 10:10:37 | reject=skipped, wait_review=success, record=success, promote=success, gate=success, train=success, check_api=success, reload_api=success |
| train_dag | `drift__scheduled__2026-12-22T01:29:00+00:00` | success | 10:30:23 | 10:31:41 | wait_review=success, train=success, record=success, reject=skipped, gate=success, promote=success, reload_api=success, check_api=success |

monitor_dag 는 모두 65번 돌았다 (알림·롤백이 없던 주기는 표에서 뺌).

## 재학습 흐름 (retrain_runs: 드리프트 감지 → 라벨 대기 → 후보 평가 → 승격/거부 → API 확인)

| train_dag Run ID | 부른 drift_dag | 배치 | 후보 | 결정 | champion | API 버전 | 일치 | 확인(KST) |
|---|---|---|---|---|---|---|---|---|
| `train_dag/fullrun__initial__20261222T010958` | `-` | None | v1 | promote | v1 | v1 | ✅ | 10:10:36 |
| `train_dag/drift__scheduled__2026-12-22T01:29:00+00:00` | `scheduled__2026-12-22T01:29:00+00:00` | 1 | v2 | promote | v2 | v2 | ✅ | 10:31:41 |

## 알림과 도착 (alerts · alert_delivery)

| 보낸 시각(KST) | 종류 | 문구 | 채널 | 결과 | 응답 시각(KST) | ms |
|---|---|---|---|---|---|---|
| 10:10:34 | model | [승격] v1 champion · F1 0.970 · API v1 확인 · 실행 train_dag/fullrun__initial__20261222T010958 | slack#pipeline | delivered | 10:10:34 | 1 |
| 10:16:04 | anomaly | [이상] 최근 30초 3,451건 중 154건(4.5%) · 모델 v1 · 감시 주기 30초 · 예: blk_9107906013425720603, blk_8469140280429317759, blk | slack#alerts | delivered | 10:16:04 | 3 |
|  |  | ″ | email | delivered | 10:16:04 | 6 |
| 10:24:34 | anomaly | [이상] 최근 30초 2,656건 중 680건(25.6%) · 모델 v1 · 감시 주기 30초 · 예: blk_8793215512798899364, blk_7909998063853409666, bl | slack#alerts | delivered | 10:24:34 | 3 |
|  |  | ″ | email | delivered | 10:24:34 | 6 |
| 10:30:21 | drift | [드리프트] 1일차 · 주요 항목 3/4 넘음 (쓰기 멈춤, 삭제 오류, 삭제 뒤 저장) → 재학습 시작 · 실행 drift_dag/scheduled__2026-12-22T01:29:00+00:00 | slack#alerts | delivered | 10:30:21 | 4 |
| 10:31:39 | model | [승격] v1 → v2 champion · F1 0.993 · API v2 확인 · 실행 train_dag/drift__scheduled__2026-12-22T01:29:00+00:00 | slack#pipeline | delivered | 10:31:39 | 2 |
| 10:31:48 | model | [강제 투입] v3 champion · 시연용 나쁜 모델 (게이트 건너뜀) | slack#pipeline | delivered | 10:31:48 | 1 |
| 10:32:03 | anomaly | [이상] 최근 30초 145건 중 145건(100.0%) · 모델 v3 · 감시 주기 30초 · 예: blk_9055169951804696048, blk_8607570141249326904, blk | slack#alerts | delivered | 10:32:03 | 3 |
|  |  | ″ | email | delivered | 10:32:03 | 6 |
| 10:32:36 | rollback | [롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v3 → v2 · API v2 확인 · 구간 12-22 10:32:00~10:32:30 KST · 실행 monitor_dag/s | slack#alerts | delivered | 10:32:36 | 1 |
|  |  | ″ | slack#pipeline | delivered | 10:32:36 | 1 |
|  |  | ″ | email | delivered | 10:32:36 | 4 |
| 10:36:04 | anomaly | [이상] 최근 30초 433건 중 23건(5.3%) · 모델 v2 · 감시 주기 30초 · 예: blk_9078256672028374355, blk_8653585768954461739, blk_85 | slack#alerts | delivered | 10:36:04 | 2 |
|  |  | ″ | email | delivered | 10:36:04 | 4 |
| 10:42:04 | anomaly | [이상] 최근 30초 451건 중 20건(4.4%) · 모델 v2 · 감시 주기 30초 · 예: blk_8991556480343053777, blk_8240042894352190894, blk_75 | slack#alerts | delivered | 10:42:04 | 3 |
|  |  | ″ | email | delivered | 10:42:04 | 5 |

## 받는 쪽에 도착한 기록

| 받은 시각(KST) | 채널 | 내용 |
|---|---|---|
| 10:10:34 | slack#pipeline | (시연) [승격] v1 champion · F1 0.970 · API v1 확인 · 실행 train_dag/fullrun__initial__20261222T010958 |
| 10:16:04 | slack#alerts | (시연) [이상] 최근 30초 3,451건 중 154건(4.5%) · 모델 v1 · 감시 주기 30초 · 예: blk_9107906013425720603, blk_8469140280429317759 |
| 10:16:04 | email | [HDFS 운영] [이상] 최근 30초 3,451건 중 154건(4.5%) |
| 10:24:34 | slack#alerts | (시연) [이상] 최근 30초 2,656건 중 680건(25.6%) · 모델 v1 · 감시 주기 30초 · 예: blk_8793215512798899364, blk_790999806385340966 |
| 10:24:34 | email | [HDFS 운영] [이상] 최근 30초 2,656건 중 680건(25.6%) |
| 10:30:21 | slack#alerts | (시연) [드리프트] 1일차 · 주요 항목 3/4 넘음 (쓰기 멈춤, 삭제 오류, 삭제 뒤 저장) → 재학습 시작 · 실행 drift_dag/scheduled__2026-12-22T01:29:00+ |
| 10:31:39 | slack#pipeline | (시연) [승격] v1 → v2 champion · F1 0.993 · API v2 확인 · 실행 train_dag/drift__scheduled__2026-12-22T01:29:00+00:00 |
| 10:31:48 | slack#pipeline | (시연) [강제 투입] v3 champion · 시연용 나쁜 모델 (게이트 건너뜀) |
| 10:32:03 | slack#alerts | (시연) [이상] 최근 30초 145건 중 145건(100.0%) · 모델 v3 · 감시 주기 30초 · 예: blk_9055169951804696048, blk_8607570141249326904 |
| 10:32:03 | email | [HDFS 운영] [이상] 최근 30초 145건중 145건(100.0%) |
| 10:32:36 | slack#alerts | (시연) [롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v3 → v2 · API v2 확인 · 구간 12-22 10:32:00~10:32:30 KST · 실행 monitor_ |
| 10:32:36 | slack#pipeline | (시연) [롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v3 → v2 · API v2 확인 · 구간 12-22 10:32:00~10:32:30 KST · 실행 monitor_ |
| 10:32:36 | email | [HDFS 운영] [롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v3 → v2 |
| 10:36:04 | slack#alerts | (시연) [이상] 최근 30초 433건 중 23건(5.3%) · 모델 v2 · 감시 주기 30초 · 예: blk_9078256672028374355, blk_8653585768954461739, b |
| 10:36:04 | email | [HDFS 운영] [이상] 최근 30초 433건중 23건(5.3%) |
| 10:42:04 | slack#alerts | (시연) [이상] 최근 30초 451건 중 20건(4.4%) · 모델 v2 · 감시 주기 30초 · 예: blk_8991556480343053777, blk_8240042894352190894, b |
| 10:42:04 | email | [HDFS 운영] [이상] 최근 30초 451건중 20건(4.4%) |

## API 모델 버전 변화 (2초마다 /model)

| 시각(KST) | 버전 |
|---|---|
| 10:10:04 | None |
| 10:10:34 | 1 |
| 10:31:38 | 2 |
| 10:31:48 | 3 |
| 10:32:37 | 2 |

## 결과

- initial: {"run_id": "fullrun__initial__20261222T010958", "version": "1"}
- batch1: {"send": {"day": 1, "started": "2026-12-22T01:10:59.037+00:00", "ended": "2026-12-22T01:29:54.619+00:00", "output": ["2026-12-22 01:28:39,399 INFO 진행: 118500건 (이상 3922, 보류 0, 거절 0, 실패 0)", "2026-12-22 01:28:44,174 INFO 진행: 119000건 (이상 3933, 보류 0, 거절 0, 실패 0)", "2026-12-22 01:28:49,095 INFO 진행: 119500건 (이상 3955, 보류 0, 거절 0, 실패 0)", "2026-12-22 01:28:54,477 INFO 진행: 120000건 (이상 3970, 보류 0, 거절 0, 실패 
- rollback: {"good": "2", "bad": "3", "alert": {"ts": "2026-12-22T01:32:36+00:00", "message": "[롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v3 → v2 · API v2 확인 · 구간 12-22 10:32:00~10:32:30 KST · 실행 monitor_dag/scheduled__2026-12-22T01:32:00+00:00"}, "api_back": true, "started": "2026-12-22T01:31:42.391+00:00"}
