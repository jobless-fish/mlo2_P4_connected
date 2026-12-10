# ③ 자동화 (Airflow) — 이어진

Airflow DAG 3개로 운영을 자동화한다. 5분마다 판정 결과를 점검해 알림을 보내고, 작업이 실패하면 재시도한 뒤 알리고,
경보가 폭증하면 이전 모델로 되돌린다. 재학습은 버튼이나 드리프트 신호로 시작된다. (기획서 5장, WBS 3.1~3.7)

## 파일

| 파일 | 하는 일 |
|---|---|
| `dags/monitor_dag.py` | 5분마다: API 상태 확인 → 집계 → 알림 → 경보 급증 시 롤백 |
| `dags/train_dag.py` | 수동·트리거: 학습 → 게이트 → 승격/거부 → API 다시 로드 → 결과 알림 |
| `dags/drift_dag.py` | ④와 함께: 드리프트 검사 → 감지되면 알림 + train_dag 실행 |
| `dags/common/notify.py` | `send_slack()` `send_email()` `log_alert()` `on_failure()` · 시험 명령 |
| `dags/common/settings.py` | 기준값·시연 모드 한곳 (모두 `.env` 로 바꿀 수 있음) |
| `dags/common/jobs.py` | DAG 태스크의 실제 일. Airflow 없이도 실행 (`loop` 은 순수 Python 스케줄러) |
| `dags/common/checks.py` | 알림·롤백 판단과 알림 문구 (입출력 없음) |
| `dags/common/opsdb.py` · `api.py` | ops.db 읽고 쓰기 · ② API 호출 |
| `dags/common/export.py` | ⑤ 대시보드에 올릴 `alerts.csv` · `dag_runs.csv` 만들기 |
| `compose.airflow.yml` | 공식 compose 기반 Airflow 2.10.5 (LocalExecutor + PostgreSQL) + MailHog |
| `dags/automation.env.example` | `.env` 에 붙여 넣을 ③ 설정 |
| `tests/test_automation.py` · `test_automation_airflow.py` | 시험 (가짜 ①②④·Slack·메일로 흐름 전체) |

## 1. Airflow 띄우기 (WBS 3.1)

저장소 루트에서 (Windows 는 PowerShell, Docker Desktop + WSL2):

```powershell
if (-not (Test-Path -LiteralPath .env)) { New-Item .env -ItemType File }
Get-Content dags/automation.env.example | Add-Content .env      # 처음 한 번, 그 뒤 .env 에서 값 고치기
docker compose -f compose.airflow.yml up airflow-init           # 메타DB·관리자 계정 (처음 한 번)
docker compose -f compose.airflow.yml up -d
```

- Airflow UI: http://localhost:8080 (계정 `airflow` / `airflow`, `.env` 의 AIRFLOW_ADMIN_* 로 바꿈)
- MailHog 메일함: http://localhost:8025
- DAG 은 멈춘 상태로 올라온다. UI 에서 monitor_dag · drift_dag 의 토글을 켠다.
- 예제 DAG 로 먼저 확인하려면 `.env` 에 `AIRFLOW_LOAD_EXAMPLES=true` 로 띄운다.
- Linux 에서는 `.env` 에 `AIRFLOW_UID=$(id -u)` 값을 넣는다 (db/·reports/ 에 쓰기 위해).
- ①④ 코드가 쓰는 패키지(mlflow, scikit-learn, evidently 등)는 개발 중에는 `.env` 의 `AIRFLOW_PIP_EXTRA` 에 적으면 컨테이너가 뜰 때 설치된다. 정식으로는 ⑤ 의 requirements.txt 로 이미지를 만든다.
- ② API 를 같은 compose 에 두지 않고 내 PC 에서 띄웠다면 `API_URL=http://host.docker.internal:8000`.

Airflow 가 안 뜨면 (기획서 8-3 대응) 같은 일을 순수 Python 으로 돌린다:

```powershell
python dags/common/jobs.py loop          # 감시 주기마다 감시, 드리프트 주기마다 드리프트 검사
python dags/common/jobs.py monitor       # 감시 한 번
python dags/common/jobs.py drift --day drift
python dags/common/jobs.py train
```

## 2. 알림 시험 (WBS 3.2)

```powershell
docker compose -f compose.airflow.yml exec airflow-scheduler python /opt/project/dags/common/notify.py --test
```

결과는 JSON 으로 나온다(팀 공통 명세서 15장). `"sent_to": "slack#pipeline,email"`, `"ok": true` 면 Slack #pipeline 과
MailHog 두 곳에 도착한 것이다. 빠진 곳이 있으면 `"hint"` 대로 `.env` 의
`SLACK_WEBHOOK_PIPELINE`(또는 `SLACK_WEBHOOK_URL`)·`SMTP_HOST` 를 확인한다. 모든 알림은 `db/ops.db` 의 `alerts` 표에도 남는다.

| 종류(kind) | 보낼 곳 | 문구 예 |
|---|---|---|
| anomaly | #alerts + 메일 | `[이상] 최근 5분 2,000건 중 106건(5.3%) · 모델 v3 · 예: blk_… · 구간 12-17 14:00~14:05 KST` |
| pipeline | #pipeline + 메일 | `[실패] monitor_dag.check_api_health · 3회 재시도 후 실패 · ApiError: … · 로그 http://… · 실행 monitor_dag/…` |
| rollback | #alerts + #pipeline + 메일 | `[롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v4 → v3` |
| model | #pipeline | `[승격] v3 → v4 champion · F1 0.912` / `[거부] v6 · 사유` / `[강제 투입] v7 champion · 시연용 나쁜 모델` |
| drift | #alerts | `[드리프트] day_drift · 드리프트 열 비율 0.276 ≥ 0.25 → 재학습 시작` |

## 3. 기준값과 시연 모드 (WBS 3.4)

| 항목 | 평소 | `DEMO_MODE=1` | `.env` 키 |
|---|---|---|---|
| 감시 주기 | 5분 (`*/5 * * * *`) | 30초 | MONITOR_EVERY_SEC |
| 알림 | 이상 비율 ≥ 4% 그리고 이상 ≥ 10건 | 같음 | ALERT_RATE, ALERT_MIN_ANOMALIES |
| 롤백 | 지금 champion 의 경보 비율 ≥ 15% 가 2주기 연속 | 같음 | ROLLBACK_RATE, ROLLBACK_CYCLES |
| 재시도 | 3회, 30 → 60 → 120초 | 1회, 10초 | TASK_RETRIES, TASK_RETRY_DELAY_SEC |
| 같은 알림 반복 | 같은 실행·같은 종류는 1번 | + 같은 제목은 3분에 1번 | ALERT_COOLDOWN_SEC |
| 드리프트 검사 | 10분마다, 송신이 5분 멈춘 일차 | 1분마다, 20초 멈춘 일차 | DRIFT_EVERY_SEC, DRIFT_QUIET_SEC |
| day 없는 판정 묶음 | 100건 이상이면 `drift` 일차로 검사 | 같음 | NODAY_AS (`off` 면 끔), NODAY_MIN_ROWS |
| 운영 DB | `OPS_DB` → ② 의 `DB_PATH` → `db/ops.db` (상대 경로는 저장소 기준). Airflow 컨테이너 안은 항상 `/opt/project/db/ops.db` | 같음 | OPS_DB, DB_PATH |

- 알림 기준은 WBS 수정안대로 4% 다 (기획서 처음 값 5%). 5일차(5.31%)는 넘고 1일차(3.97%)는 넘지 않는다. Day 4 에 실제 결과를 보고 `.env` 만 고친다.
- 집계 구간은 실행 구간(5분)에 고정한다. 같은 실행을 다시 돌려도 결과와 알림이 같다 (멱등성).
- 롤백 판단은 **지금 champion 버전의 판정만** 센다. 롤백하면 champion 이 바뀌므로 앞 주기에 남은 나쁜 판정으로 또 롤백하지 않는다.
- 시연 모드에서 API 를 멈추면: 다음 주기까지 ≤30초 + 응답 대기 + 재시도 10초 → 1분 안에 실패 알림 1건, 그 뒤 3분 동안 같은 알림은 다시 보내지 않는다.
- ② 송신기는 `--file data/day_drift.csv` 로 보낸 변형 배치를 `day` 없이(NULL) 저장한다. ③ 은 day 없는 판정이 100건 이상 모이면 그 묶음을 `drift` 일차로 보고 `data/day_drift.csv` 를 검사한다. Swagger 로 몇 건 시험한 판정은 100건에 못 미쳐 검사 대상이 아니다.

## 4. 시연 단계별 확인 (기획서 8-2, 7-6 체크리스트)

| 단계 | 하는 일 | ③ 에서 확인할 것 |
|---|---|---|
| 3 준실시간 운영 | `python streamer/send.py --day 5 --rate 20 --limit 2000` | 다음 감시 주기에 Slack #alerts·MailHog 에 `[이상]` 알림 |
| 4 실패와 재시도 | `docker compose stop api` → 재시작 | Airflow 에서 check_api_health 노란색(재시도) → 빨간색, `[실패]` 알림 1건 → 재시작 뒤 다음 주기 정상 |
| 5 드리프트와 재학습 | 변형 배치 송신 (`python streamer/send.py --file data/day_drift.csv --rate 20`), 또는 drift_dag 를 conf `{"day": "drift"}` 로 실행 | `[드리프트]` 알림 → train_dag 자동 실행 → `[승격]` 또는 `[거부]` |
| 6 나쁜 모델과 롤백 | `python dags/common/jobs.py bad-model` (① make_bad_model + /reload) 뒤 송신 계속 | 2주기 안에 `[롤백] … champion v7 → v6`, API 가 이전 버전으로 판정 |

## 5. 다른 파트와 맞출 것 (계약 확인)

③ 은 아래 모양을 기대한다. 시험(`tests/automation_fakes.py`)의 가짜가 이 모양을 그대로 흉내 낸다.

- **① training**
  - `train.run(model_type)` 은 새 버전 번호를 돌려준다. `registry.gate(ver)` 는 `"promote"` 또는 `"reject"` 를 돌려주고 사유는 버전 태그 `gate_reason` 에 남긴다 (③ 이 읽어 `[거부]` 알림에 넣는다). `rollback()` 은 되돌린 버전을 돌려준다.
  - `make_bad_model()` 은 나쁜 버전을 champion 으로 지정하기 **전에 지금 champion 을 previous 로 옮긴다** (이슈 #1 요청 → 팀 공통 명세서 5-6 에 반영). 그래야 롤백하면 원래 champion(v6)으로 돌아간다.
  - 승격 알림의 F1 은 학습 run 지표 `f1` 을 읽는다 (명세서 5-3. ① 이 지금 쓰는 `valid_f1` 은 `f1` 으로 바꾸기로 함).
- **② API** (part2-api 1차 구현 06e9cc9 과 맞춰 봄)
  - `GET /health` 는 정상이면 200, 모델이 없으면 503. `POST /reload` 응답에 `{"model_version": "4", "changed": true, …}`, `GET /model` 응답에 `version`. ③ 은 /reload 뒤 버전이 맞는지 확인하고, 다르면 오류로 재시도한다. /reload 가 실패하면 ② 는 503 을 돌려주고 이전 모델을 계속 쓰며, ③ 은 재시도한다.
  - `predictions.ts` 는 UTC `YYYY-MM-DD HH:MM:SS` (시간대 표시 없음). ③ 은 시간대가 없으면 UTC 로 읽는다.
  - `predictions.model_version` 은 행마다 판정에 쓴 버전이다. 롤백 판단은 이 값으로 지금 champion 의 판정만 센다.
  - `day` 는 일차 번호(int, 1 이상)이고 `--file` 로 보낸 변형 배치는 비어 있다 → 위 3절대로 ③ 이 `drift` 일차로 본다.
- **④ monitoring**
  - `drift.run_drift(day, current_path)` 는 감지 여부(bool)를 돌려주고 `drift` 표에 같은 `day` 값으로 한 줄 남긴다. ③ 은 그 줄의 `drift_share` 를 알림에 쓴다. 일차는 숫자면 int(5), 변형 배치는 `"drift"` 로 넘긴다.
- **⑤ 통합·대시보드**
  - `compose.airflow.yml` 의 서비스를 전체 docker-compose.yml 로 옮긴다. 저장소는 컨테이너의 `/opt/project` 로 마운트하고 `AIRFLOW__CORE__DAGS_FOLDER=/opt/project/dags`, `PYTHONPATH=/opt/project`.
  - `alerts` 표 열: `ts, kind, message, sent_to` (③ 은 표가 없으면 같은 열로 만든다).
  - DAG 상태: Airflow 2.x REST API `/api/v1/dags/{id}/dagRuns` (basic auth). 지금 대시보드처럼 파일로 올릴 때는
    `python dags/common/export.py --out reports/automation` → `alerts.csv`·`dag_runs.csv` (대시보드의 '알림 이력'·'DAG 실행 상태' 형식).

### 팀 공통 명세서 v1.0 과 맞춤 (12.10)

① 이 정리한 팀 공통 명세서(기준 part3-automation@9b70307)와 대조했다. 확정 항목은 맞췄고, '합의 필요'(16장)는 고치지 않았다.

| 명세서 | 맞춘 내용 |
|---|---|
| 8-1 DB 연결 | `PRAGMA journal_mode=WAL`, `busy_timeout=5000`, `timeout=5` (전에는 30초). 잠기면 태스크 재시도가 맡는다 |
| 12장 환경 변수 | `MLFLOW_DISABLE_AGENT_HINT=1` (compose·`.env` 예시, `jobs.py` 직접 실행 때도 기본 1) |
| 15장 로그·CLI | 로그 형식 `%(asctime)s %(levelname)s %(message)s`, `notify.py` 결과도 JSON |
| 16장 #7 DB 경로 | 통일 전까지 `OPS_DB` 와 ② 의 `DB_PATH` 둘 다 받는다 (위 3절) |
| compose | `.env` 의 `NODAY_AS`·`NODAY_MIN_ROWS` 가 컨테이너까지 전달되도록 추가 |

명세서에 보탤 것(이슈 #1 댓글): 드리프트 배치는 `predictions.day` 가 NULL 로 들어오고(② `--file`, day 열은 INTEGER),
③ 이 이를 `"drift"` 일차로 묶는다(위 3절). '합의 필요' 중 ③ 이 걸린 것은 #8 시각 형식뿐이다: 합의되면 alerts.ts 쓰는 곳만
바꾸면 되고, 읽을 때는 이미 두 형식을 다 읽는다.

## 6. 시험

```powershell
python -m unittest discover -s tests -p "test_automation*.py" -v
```

- `test_automation.py`: Airflow 없이 판단·알림·롤백·드리프트·재학습·내보내기 (가짜 API·Slack·SMTP·①·④).
- `test_automation_airflow.py`: Airflow 2.10.5 가 깔려 있으면 DAG 3개를 `dag.test()` 로 실제로 돌린다 (없으면 건너뜀).
  - 설치: `pip install "apache-airflow==2.10.5" --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt`

### ② 실제 코드와 연동 점검 (12.10, WBS 3.6 미리 보기)

②(part2-api 06e9cc9)의 API·송신기를 MLflow 3.18.1 서버 위에 그대로 띄우고, ③ 을 시연 모드(`jobs.py loop`)로 붙여 시연 단계를 순서대로 돌렸다. ①④ 는 아직 코드가 없어 대역(①: 기획서 p.8 뼈대 + make_bad_model 수정 요청 반영, ④: drift 표에 한 줄 쓰는 가짜), Slack·메일은 가짜 서버, 데이터는 합성(5일차 이상 7%).

| 단계 | 결과 |
|---|---|
| 3 준실시간 운영 | 송신 시작 32초 뒤 `[이상] 최근 30초 416건 중 24건(5.8%) · 모델 v1` → #alerts·메일 |
| 6 나쁜 모델과 롤백 | `[강제 투입] v2` 뒤 **50초** 만에 `[롤백] … champion v2 → v1`, ② `/model` 이 v1 로 돌아옴 (WBS 3.5: 약 2분 안) |
| 4 실패와 재시도 | API 중지 **28초** 뒤 `[실패] … 1회 재시도 후 실패` 1건 → 75초 멈춰 있어도 1건 (WBS 3.4: 1분 안 1건) |
| 5 드리프트와 재학습 | `--file data/day_drift.csv` (day 없음 600건) → `drift` 일차로 검사 → `[드리프트] … 0.276 ≥ 0.25` → 재학습 → `[승격] v1 → v3` → ② `/model` v3 |

- `predictions.ts`(시간대 없는 UTC)·`model_version`·`/reload`·`/health` 503 모두 ③ 과 맞았다.
- mlflow 3.18.1·scikit-learn 1.9.1·pandas 를 Airflow 2.10.5(Python 3.11)에 넣어도 Airflow 핵심 패키지(SQLAlchemy 1.4 등)는 그대로이고, 위 시험 42개가 그대로 통과했다.
- ①④ 의 실제 코드가 나오면 같은 순서로 다시 확인한다 (WBS 3.6, 12.18).
