# Airflow 전체 흐름 한 번 실행 — 로컬, 실제 HDFS 데이터 (피드백 1차 최우선)

- 실행: ③ 이어진, 2026-12-21 17:52~18:18 KST
- 도구: `dags/common/fullrun.py`. 서버에서는 `bash dags/fullrun_server.sh` 로 같은 기록을 남긴다.
- 전체 기록: [RUN.md](RUN.md). 원자료는 같은 폴더의 json 이다.
  - `airflow_runs.json`: Airflow REST 의 DAG 실행·태스크 상태
  - ops.db 의 `alerts`·`alert_delivery`·`alert_timing`·`retrain_runs`·`drift`
  - `received.json`: 받는 쪽에 도착한 시각
  - `api_versions.jsonl`: 2초마다 읽은 API `/model`

- 2026-12-22 정리: 저장소의 이름을 배치 구조로 통일하면서 이 기록의 칸 이름·문구만 `batch`·`pick_batch`·`배치 1` 로 바꿨다. 숫자와 시각은 실행 당시 그대로다.

## 환경

| 항목 | 내용 |
| --- | --- |
| 코드 | `part3-automation` 커밋 `4682705` + **커밋하지 않은 ④ 수정 1곳** (아래 '알아 둘 것' 1) |
| Airflow | 2.10.5, LocalExecutor + PostgreSQL 16, `DEMO_MODE=1` (감시 30초) |
| 데이터 | HDFS_v1 원본(zenodo) → ① 분할 → ④ 배치 1~4 → ② 송신기 |
| 순서 | 배치 1 전부(120,000블록, 정답 60초 늦게) → 배치 2 앞부분(나쁜 모델) |
| ② API | 로컬 uvicorn |
| MLflow | 로컬 서버 |
| 알림 받는 곳 | 로컬 Slack 웹훅 수신기 · SMTP 수신기. 받은 시각을 받는 쪽에서 남긴다 |

## 같은 실행 기록으로 확인한 것

| 피드백 | 결과 | RUN.md 에서 |
| --- | --- | --- |
| 최우선: 최신 커밋으로 Airflow 전체 흐름 | DAG 3개가 Run ID 로 이어져 끝까지 돌았다. 모두 success | 'DAG 실행 (Run ID)' |
| 최우선: 알림 수신 | 알림 11건, 채널별 19번 보냄. 모두 `delivered`. 받는 쪽 도착 시각도 19건 | '알림과 도착', '받는 쪽에 도착한 기록' |
| 최우선: API 버전 복귀 | 17:53:03 v1 → 18:07:46 v2(재학습 승격) → 18:07:56 v3(나쁜 모델) → **18:08:36 v2(롤백)**. 롤백 소요 시간 40.1초 (API 에 v3 가 처음 보인 때 → v2 로 돌아온 것이 처음 보인 때) | 'API 모델 버전 변화' |
| 2 최종 모델 버전·감시 주기 | 모든 `[이상]` 에 `모델 vN · 감시 주기 30초`. `[승격]`·`[롤백]` 에 `API vN 확인` | '알림과 도착' |
| 2 메일·Slack 실제 도착 시간 | 채널마다 결과(`delivered`·`failed`·`not_configured`)와 응답 시각(ms)을 `alert_delivery` 에 남김 | '알림과 도착' |
| 2 발송처가 없을 때도 기록 | `not_configured` 로 남긴다 (`SMTP_HOST=-`, 웹훅 없음). 시험: `test_delivery_recorded_without_destination` | — |
| 4 드리프트 → 라벨 대기 → 후보 평가 → 승격/거부 → API 확인을 Run ID 로 | 아래 흐름 | '재학습 흐름' |
| 4 롤백 | `[롤백] … champion v3 → v2 · API v2 확인 · 실행 monitor_dag/scheduled__2026-12-21T09:08:00+00:00` | '알림과 도착' |

이번 실행의 재학습 흐름은 하나의 Run ID 사슬로 이어진다.

```
drift_dag   scheduled__2026-12-21T09:05:00+00:00   [드리프트] 배치 1 · 주요 항목 3/4 넘음 → 재학습 시작   18:06:17
  └ train_dag  drift__scheduled__2026-12-21T09:05:00+00:00   (conf.drift_run = 위 Run ID)
      wait_review  [재학습 대기] 검수 정답 1,763블록이 아직 없음 → 30초마다 다시   18:06:24
      train → record → gate → promote   [승격] v1 → v2 · F1 0.993                18:07:46
      reload_api → check_api            retrain_runs: 결정 promote · champion v2 · API v2 · 일치 ✅   18:07:48
monitor_dag scheduled__2026-12-21T09:08:00+00:00   [롤백] v3 → v2 · API v2 확인   18:08:35
```

## 알아 둘 것

### 1. ④ `monitoring/concept.py` 를 로컬에서만 고쳐서 돌렸다 (커밋하지 않음, ④ 확인 필요)

- 고치지 않은 코드로 돌린 두 번째 실행에서는 `drift_dag.run_drift` 가 배치 1(120,000블록)에서 **28분 넘게 끝나지 않았다.** CPU 100% 였다.
  - 태스크 시간 제한 30분에 걸리는 상황이다.
  - 그래서 ③ 은 드리프트 감지를 기다리다 `train_dag` 를 손으로 실행했고(`manual__batch1__…`), 드리프트 연결이 끊겼다.
- 원인은 `concept_metrics` 의 SQL 이다.
  - `p`·`l` CTE 가 펼쳐져, 판정 한 줄마다 labels 하위 질의를 다시 돈다.
  - 그래서 블록 수의 제곱에 가깝게 느려진다.
- 두 CTE 에 `MATERIALIZED` 만 붙이면 같은 결과가 0.5초에 나온다(SQLite 3.35 이상).
  - 이 실행은 그 상태로 돌렸다. 드리프트 검사는 18초 걸렸다.
  - 서버에서도 같은 일이 생기므로 **④ 가 반영해야** 배치 단위 운영에서 드리프트 → 재학습이 이어진다.

```diff
-    WITH p AS (SELECT block_id, is_anomaly FROM predictions
+    WITH p AS MATERIALIZED (SELECT block_id, is_anomaly FROM predictions
 ...
-         l AS (SELECT block_id, label FROM labels
+         l AS MATERIALIZED (SELECT block_id, label FROM labels
```

### 2. 앞선 시도 두 번

| 시도 | 결과 | 원인 |
| --- | --- | --- |
| 1번째 | 배치 1 송신 중 Airflow 가 멈춤 | 클라우드 세션의 임시 폴더 권한이 바뀌어 PostgreSQL 이 데이터 폴더를 못 읽음. 실행 환경 문제라 PostgreSQL 을 다른 곳으로 옮김 |
| 2번째 | 드리프트 감지가 끝나지 않아 손 실행으로 넘어감, 롤백 단계 중 실행 시간 제한으로 끊김 | 위 1 (④ SQL) |
| 3번째 (이 기록) | 끝까지 성공 | — |

### 3. 최초 모델 v1 의 오경보

- 18:03:04 `[이상]` 은 30초 창에서 13.6% (5,143건 중 700건)였다.
  - 같은 블록의 정답 이상은 **80건(1.6%)** 이라 620건이 오경보다.
  - v1 은 배치 1 전체에서 정밀도 0.84 다.
- 배치 1 드리프트로 재학습한 v2 는 배치 2 에서 판정 366건 중 365건이 정답과 맞았다(정밀도 0.997).
- 롤백 기준에서 '모델 오경보' 를 가르는 예로 [part3_rollback_criteria.md](../part3_rollback_criteria.md) 에 썼다.

### 4. Slack 도착 시각

- 이번 기록의 Slack 은 로컬 수신기가 받은 시각이다.
- 실제 Slack 에서는 웹훅 응답(HTTP 200) 시각을 `alert_delivery.at` 에 남긴다. 채널에 보인 시각은 Slack 앱에서 확인한다.
- 메일은 서버의 MailHog·Mailpit 이 받은 시각을 `fullrun_server.sh` 가 함께 읽는다.
