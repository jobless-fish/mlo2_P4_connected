# Airflow 전체 흐름 실행 기록 — 로컬 (클라우드 세션, 실제 HDFS 데이터)

- 커밋 `4682705` · 시작 2026-12-21T08:52:32.087+00:00 · 끝 2026-12-21T09:18:40.606+00:00 (UTC)
- 커밋 안 한 변경: monitoring/concept.py
- 설정: 모드=시연 · 감시 30초마다 · 알림 4% 이상·이상 10건 이상(최근 30초) · 같은 알림 180초에 한 번 · 재시도 1회 10초부터(최대 10초) · 시간 제한 감시 60초·그 밖 1800초 · 롤백 2주기 연속 15% 이상 · API http://127.0.0.1:8000 · DB <실행폴더>/db/ops.db · Slack #alerts 켜짐 · Slack #pipeline 켜짐 · 메일 127.0.0.1:11025 · D1 꺼짐 · 허브 사본 꺼짐 · 정답 대기 30초마다·최대 86400초

## 단계

| 시각(KST) | 단계 | 내용 |
|---|---|---|
| 17:52:37 | start | 커밋 4682705 + 커밋 안 한 변경 monitoring/concept.py · Airflow http://127.0.0.1:8080 · API http://127.0.0.1:8000 |
| 17:52:37 | initial | train_dag fullrun__initial__20261221T085232 실행 (최초 모델, auto) |
| 17:53:07 | initial | train_dag fullrun__initial__20261221T085232 → success |
| 17:53:10 | initial | -c import sys; from monitoring import record; record.log_initial(sys.argv[1]) 1… → 종료 코드 0 |
| 17:53:21 | initial | -m monitoring.baseline --model-version… → 종료 코드 0 |
| 17:53:21 | batch1 | monitor_dag·drift_dag·train_dag 켬 |
| 17:53:21 | send | 배치 1 송신 시작 (전부건, 초당 300, 정답 60초 늦게) |
| 18:06:30 | send | 배치 1 송신 끝 (종료 코드 0) |
| 18:06:30 | batch1 | 드리프트로 시작한 train_dag drift__scheduled__2026-12-21T09:05:00+00:00 |
| 18:07:51 | batch1 | train_dag drift__scheduled__2026-12-21T09:05:00+00:00 → success |
| 18:07:51 | rollback | drift_dag 멈춤 (배치 2 는 일부만 보냄) |
| 18:07:56 | rollback | dags/common/jobs.py bad-model… → 종료 코드 0 |
| 18:07:56 | rollback | 나쁜 모델 투입: API v2 → v3 |
| 18:07:56 | send | 배치 2 송신 시작 (20000건, 초당 300, 정답 0초 늦게) |
| 18:18:36 | rollback | 롤백 알림 있음 · API 버전 2 (원래 v2) |

## DAG 실행 (Run ID)

| DAG | Run ID | 상태 | 시작(KST) | 끝(KST) | 태스크 |
|---|---|---|---|---|---|
| monitor_dag | `scheduled__2026-12-21T08:56:30+00:00` | success | 17:57:00 | 17:57:04 | check_api_health=success, aggregate=success, rollback=skipped, decide_alert=success, check_spike=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-21T08:57:00+00:00` | success | 17:57:30 | 17:57:34 | rollback=skipped, send_alert=success, check_api_health=success, aggregate=success, decide_alert=success, check_spike=success |
| monitor_dag | `scheduled__2026-12-21T08:57:30+00:00` | success | 17:58:00 | 17:58:04 | check_spike=success, aggregate=success, check_api_health=success, rollback=skipped, decide_alert=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-21T08:58:00+00:00` | success | 17:58:30 | 17:58:35 | check_spike=success, decide_alert=success, check_api_health=success, aggregate=success, rollback=skipped, send_alert=success |
| monitor_dag | `scheduled__2026-12-21T08:58:30+00:00` | success | 17:59:00 | 17:59:04 | send_alert=success, check_api_health=success, aggregate=success, rollback=skipped, check_spike=success, decide_alert=success |
| monitor_dag | `scheduled__2026-12-21T09:02:30+00:00` | success | 18:03:00 | 18:03:04 | check_api_health=success, rollback=skipped, aggregate=success, check_spike=success, decide_alert=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-21T09:03:00+00:00` | success | 18:03:30 | 18:03:33 | send_alert=success, check_api_health=success, aggregate=success, rollback=skipped, decide_alert=success, check_spike=success |
| monitor_dag | `scheduled__2026-12-21T09:07:30+00:00` | success | 18:08:00 | 18:08:04 | check_api_health=success, aggregate=success, rollback=skipped, decide_alert=success, check_spike=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-21T09:08:00+00:00` | success | 18:08:30 | 18:08:36 | check_api_health=success, aggregate=success, decide_alert=success, check_spike=success, send_alert=success, rollback=success |
| monitor_dag | `scheduled__2026-12-21T09:08:30+00:00` | success | 18:09:00 | 18:09:04 | aggregate=success, check_api_health=success, decide_alert=success, rollback=skipped, check_spike=success, send_alert=success |
| monitor_dag | `scheduled__2026-12-21T09:11:00+00:00` | success | 18:11:30 | 18:11:34 | rollback=skipped, check_api_health=success, aggregate=success, send_alert=success, check_spike=success, decide_alert=success |
| monitor_dag | `scheduled__2026-12-21T09:15:30+00:00` | success | 18:16:00 | 18:16:04 | rollback=skipped, aggregate=success, check_api_health=success, check_spike=success, decide_alert=success, send_alert=success |
| drift_dag | `scheduled__2026-12-21T08:52:00+00:00` | success | 17:53:21 | 17:53:22 | pick_batch=success, trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-21T08:53:00+00:00` | success | 17:54:00 | 17:54:02 | trigger_train=skipped, run_drift=skipped, decide=skipped, pick_batch=success, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-21T08:54:00+00:00` | success | 17:55:00 | 17:55:01 | pick_batch=success, trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-21T08:55:00+00:00` | success | 17:56:00 | 17:56:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_batch=success |
| drift_dag | `scheduled__2026-12-21T08:56:00+00:00` | success | 17:57:00 | 17:57:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_batch=success |
| drift_dag | `scheduled__2026-12-21T08:57:00+00:00` | success | 17:58:00 | 17:58:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, pick_batch=success, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-21T08:58:00+00:00` | success | 17:59:00 | 17:59:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_batch=success |
| drift_dag | `scheduled__2026-12-21T08:59:00+00:00` | success | 18:00:00 | 18:00:01 | pick_batch=success, trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-21T09:00:00+00:00` | success | 18:01:00 | 18:01:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_batch=success |
| drift_dag | `scheduled__2026-12-21T09:01:00+00:00` | success | 18:02:01 | 18:02:02 | trigger_train=skipped, pick_batch=success, run_drift=skipped, decide=skipped, notify_drift=skipped |
| drift_dag | `scheduled__2026-12-21T09:02:00+00:00` | success | 18:03:00 | 18:03:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_batch=success |
| drift_dag | `scheduled__2026-12-21T09:03:00+00:00` | success | 18:04:00 | 18:04:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_batch=success |
| drift_dag | `scheduled__2026-12-21T09:04:00+00:00` | success | 18:05:00 | 18:05:01 | trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped, pick_batch=success |
| drift_dag | `scheduled__2026-12-21T09:05:00+00:00` | success | 18:06:00 | 18:06:18 | pick_batch=success, run_drift=success, notify_drift=success, trigger_train=success, decide=success |
| drift_dag | `scheduled__2026-12-21T09:06:00+00:00` | success | 18:07:00 | 18:07:02 | pick_batch=success, trigger_train=skipped, run_drift=skipped, decide=skipped, notify_drift=skipped |
| train_dag | `fullrun__initial__20261221T085232` | success | 17:52:37 | 17:53:05 | wait_review=success, train=success, promote=success, record=success, reject=skipped, gate=success, reload_api=success, check_api=success |
| train_dag | `drift__scheduled__2026-12-21T09:05:00+00:00` | success | 18:06:18 | 18:07:49 | wait_review=success, train=success, record=success, reject=skipped, gate=success, reload_api=success, check_api=success, promote=success |

monitor_dag 는 모두 52번 돌았다 (알림·롤백이 없던 주기는 표에서 뺌).

## 재학습 흐름 (retrain_runs: 드리프트 감지 → 라벨 대기 → 후보 평가 → 승격/거부 → API 확인)

| train_dag Run ID | 부른 drift_dag | 배치 | 후보 | 결정 | champion | API 버전 | 일치 | 확인(KST) |
|---|---|---|---|---|---|---|---|---|
| `train_dag/fullrun__initial__20261221T085232` | `-` | None | v1 | promote | v1 | v1 | ✅ | 17:53:04 |
| `train_dag/drift__scheduled__2026-12-21T09:05:00+00:00` | `scheduled__2026-12-21T09:05:00+00:00` | 1 | v2 | promote | v2 | v2 | ✅ | 18:07:48 |

## 알림과 도착 (alerts · alert_delivery)

| 보낸 시각(KST) | 종류 | 문구 | 채널 | 결과 | 응답 시각(KST) | ms |
|---|---|---|---|---|---|---|
| 17:53:02 | model | [승격] v1 champion · F1 0.970 · API v1 확인 · 실행 train_dag/fullrun__initial__20261221T085232 | slack#pipeline | delivered | 17:53:02 | 1 |
| 17:57:03 | anomaly | [이상] 최근 30초 4,487건 중 193건(4.3%) · 모델 v1 · 감시 주기 30초 · 예: blk_9107906013425720603, blk_8261243647449972922, blk | slack#alerts | delivered | 17:57:03 | 2 |
|  |  | ″ | email | delivered | 17:57:03 | 3 |
| 18:03:04 | anomaly | [이상] 최근 30초 5,143건 중 700건(13.6%) · 모델 v1 · 감시 주기 30초 · 예: blk_8793215512798899364, blk_7909998063853409666, bl | slack#alerts | delivered | 18:03:04 | 4 |
|  |  | ″ | email | delivered | 18:03:04 | 3 |
| 18:06:17 | drift | [드리프트] 배치 1 · 주요 항목 3/4 넘음 (쓰기 멈춤, 삭제 오류, 삭제 뒤 저장) → 재학습 시작 · 실행 drift_dag/scheduled__2026-12-21T09:05:00+00:00 | slack#alerts | delivered | 18:06:17 | 2 |
| 18:06:24 | pipeline | [재학습 대기] 배치 1 · 검수 정답이 덜 옴 → 30초마다 다시 확인 (24시간 넘으면 이번 재학습은 건너뜀) · test1 의 val 블록 48,000개 중 검수 정답이 아직 없는 블록이 1, | slack#pipeline | delivered | 18:06:24 | 2 |
|  |  | ″ | email | delivered | 18:06:24 | 3 |
| 18:07:46 | model | [승격] v1 → v2 champion · F1 0.993 · API v2 확인 · 실행 train_dag/drift__scheduled__2026-12-21T09:05:00+00:00 | slack#pipeline | delivered | 18:07:46 | 1 |
| 18:07:56 | model | [강제 투입] v3 champion · 시연용 나쁜 모델 (게이트 건너뜀) | slack#pipeline | delivered | 18:07:56 | 1 |
| 18:08:03 | anomaly | [이상] 최근 30초 48건 중 48건(100.0%) · 모델 v3 · 감시 주기 30초 · 예: blk_9055169951804696048, blk_915002492848646111, blk_81 | slack#alerts | delivered | 18:08:03 | 3 |
|  |  | ″ | email | delivered | 18:08:03 | 4 |
| 18:08:35 | rollback | [롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v3 → v2 · API v2 확인 · 구간 12-21 18:08:00~18:08:30 KST · 실행 monitor_dag/s | slack#alerts | delivered | 18:08:35 | 1 |
|  |  | ″ | slack#pipeline | delivered | 18:08:35 | 0 |
|  |  | ″ | email | delivered | 18:08:35 | 2 |
| 18:11:33 | anomaly | [이상] 최근 30초 493건 중 22건(4.5%) · 모델 v2 · 감시 주기 30초 · 예: blk_9078256672028374355, blk_8653585768954461739, blk_85 | slack#alerts | delivered | 18:11:33 | 3 |
|  |  | ″ | email | delivered | 18:11:33 | 4 |
| 18:16:03 | anomaly | [이상] 최근 30초 585건 중 25건(4.3%) · 모델 v2 · 감시 주기 30초 · 예: blk_8799427167471793213, blk_8628742091277941522, blk_84 | slack#alerts | delivered | 18:16:03 | 2 |
|  |  | ″ | email | delivered | 18:16:03 | 3 |

## 받는 쪽에 도착한 기록

| 받은 시각(KST) | 채널 | 내용 |
|---|---|---|
| 17:53:02 | slack#pipeline | (시연) [승격] v1 champion · F1 0.970 · API v1 확인 · 실행 train_dag/fullrun__initial__20261221T085232 |
| 17:57:03 | slack#alerts | (시연) [이상] 최근 30초 4,487건 중 193건(4.3%) · 모델 v1 · 감시 주기 30초 · 예: blk_9107906013425720603, blk_8261243647449972922 |
| 17:57:03 | email | [HDFS 운영] [이상] 최근 30초 4,487건 중 193건(4.3%) |
| 18:03:04 | slack#alerts | (시연) [이상] 최근 30초 5,143건 중 700건(13.6%) · 모델 v1 · 감시 주기 30초 · 예: blk_8793215512798899364, blk_790999806385340966 |
| 18:03:04 | email | [HDFS 운영] [이상] 최근 30초 5,143건 중 700건(13.6%) |
| 18:06:17 | slack#alerts | (시연) [드리프트] 배치 1 · 주요 항목 3/4 넘음 (쓰기 멈춤, 삭제 오류, 삭제 뒤 저장) → 재학습 시작 · 실행 drift_dag/scheduled__2026-12-21T09:05:00+ |
| 18:06:24 | slack#pipeline | (시연) [재학습 대기] 배치 1 · 검수 정답이 덜 옴 → 30초마다 다시 확인 (24시간 넘으면 이번 재학습은 건너뜀) · test1 의 val 블록 48,000개 중 검수 정답이 아직 없는 블 |
| 18:06:24 | email | [HDFS 운영] [재학습 대기] 배치 1 |
| 18:07:46 | slack#pipeline | (시연) [승격] v1 → v2 champion · F1 0.993 · API v2 확인 · 실행 train_dag/drift__scheduled__2026-12-21T09:05:00+00:00 |
| 18:07:56 | slack#pipeline | (시연) [강제 투입] v3 champion · 시연용 나쁜 모델 (게이트 건너뜀) |
| 18:08:03 | slack#alerts | (시연) [이상] 최근 30초 48건 중 48건(100.0%) · 모델 v3 · 감시 주기 30초 · 예: blk_9055169951804696048, blk_915002492848646111, b |
| 18:08:03 | email | [HDFS 운영] [이상] 최근 30초 48건 중 48건(100.0%) |
| 18:08:35 | slack#alerts | (시연) [롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v3 → v2 · API v2 확인 · 구간 12-21 18:08:00~18:08:30 KST · 실행 monitor_ |
| 18:08:35 | slack#pipeline | (시연) [롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v3 → v2 · API v2 확인 · 구간 12-21 18:08:00~18:08:30 KST · 실행 monitor_ |
| 18:08:35 | email | [HDFS 운영] [롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v3 → v2 |
| 18:11:33 | slack#alerts | (시연) [이상] 최근 30초 493건 중 22건(4.5%) · 모델 v2 · 감시 주기 30초 · 예: blk_9078256672028374355, blk_8653585768954461739, b |
| 18:11:33 | email | [HDFS 운영] [이상] 최근 30초 493건중 22건(4.5%) |
| 18:16:03 | slack#alerts | (시연) [이상] 최근 30초 585건 중 25건(4.3%) · 모델 v2 · 감시 주기 30초 · 예: blk_8799427167471793213, blk_8628742091277941522, b |
| 18:16:03 | email | [HDFS 운영] [이상] 최근 30초 585건중 25건(4.3%) |

## API 모델 버전 변화 (2초마다 /model)

| 시각(KST) | 버전 |
|---|---|
| 17:52:37 | None |
| 17:53:03 | 1 |
| 18:07:46 | 2 |
| 18:07:56 | 3 |
| 18:08:36 | 2 |

## 결과

- initial: {"run_id": "fullrun__initial__20261221T085232", "version": "1"}
- batch1: {"send": {"batch": 1, "started": "2026-12-21T08:53:21.389+00:00", "ended": "2026-12-21T09:06:30.306+00:00", "output": ["2026-12-21 09:05:21,258 INFO 진행: 118500건 (이상 3922, 보류 0, 거절 0, 실패 0)", "2026-12-21 09:05:24,103 INFO 진행: 119000건 (이상 3933, 보류 0, 거절 0, 실패 0)", "2026-12-21 09:05:27,191 INFO 진행: 119500건 (이상 3955, 보류 0, 거절 0, 실패 0)", "2026-12-21 09:05:30,218 INFO 진행: 120000건 (이상 3970, 보류 0, 거절 0, 실패 
- rollback: {"good": "2", "bad": "3", "alert": {"ts": "2026-12-21T09:08:35+00:00", "message": "[롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v3 → v2 · API v2 확인 · 구간 12-21 18:08:00~18:08:30 KST · 실행 monitor_dag/scheduled__2026-12-21T09:08:00+00:00"}, "api_back": true, "started": "2026-12-21T09:07:51.955+00:00"}
