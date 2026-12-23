# ③ 자동화 (Airflow) — 이어진

Airflow DAG 3개로 운영을 자동화한다. 5분마다 판정 결과를 점검해 알림을 보내고, 작업이 실패하면 재시도한 뒤 알리고,
경보가 폭증하면 이전 모델로 되돌린다. 재학습은 버튼이나 드리프트 신호로 시작된다. (기획서 5장, WBS 3.1~3.7)
24시간 운영(`ALWAYS_ON=1`, 아래 7절)에서는 정리·D1 요약 DAG 2개와 재생 스크립트가 더해진다.
허브 전송 열쇠를 넣으면 hubpush_dag 가 운영 기록을 뷰엉이 허브로 보내, PC 가 꺼져도 허브에서 ⑤ 대시보드가 보인다 (아래 8절).

## 파일

| 파일 | 하는 일 |
|---|---|
| `dags/monitor_dag.py` | 5분마다: API 상태 확인 → 집계 → 알림 → 경보 급증 시 롤백 |
| `dags/train_dag.py` | 수동·트리거: 학습 → 게이트 → 승격/거부 → API 다시 로드 → 결과 알림 |
| `dags/drift_dag.py` | ④와 함께: 드리프트 검사 → 감지되면 알림 + train_dag 실행 |
| `dags/cleanup_dag.py` | 24시간: 매일 오래된 판정·정답(7일)·Airflow 로그와 실행 기록(3일) 정리 |
| `dags/export_dag.py` | 24시간(선택): 10분마다 운영 요약을 Cloudflare D1 에 올림 |
| `dags/hubpush_dag.py` | 선택: 10분마다 운영 DB·재생 상태·드리프트 리포트를 뷰엉이 허브로 (PC 가 꺼져도 허브에서 대시보드가 보이게) |
| `dags/common/replay.py` | 24시간: 지금 시각의 재생 칸(배치 1~4)을 골라 ② 송신기로 보냄 (k3s CronJob 이 매시 실행) |
| `dags/common/d1.py` | D1 HTTP API 로 요약 4표(ops_hourly·ops_alerts·ops_drift·ops_status) 올리기 |
| `dags/common/hubpush.py` | 허브 서버 사본 보내기: 쓰는 중인 ops.db 의 일관된 사본(바뀌었을 때만)·재생 상태·바뀐 리포트만 |
| `dags/common/notify.py` | `send_slack()` `send_email()` `log_alert()` `on_failure()` · 시험 명령 |
| `dags/common/settings.py` | 기준값·시연 모드 한곳 (모두 `.env` 로 바꿀 수 있음) |
| `dags/common/jobs.py` | DAG 태스크의 실제 일. Airflow 없이도 실행 (`loop` 은 순수 Python 스케줄러) |
| `dags/common/checks.py` | 알림·롤백 판단과 알림 문구 (입출력 없음) |
| `dags/common/opsdb.py` · `api.py` | ops.db 읽고 쓰기 · ② API 호출 |
| `dags/common/export.py` | `alerts.csv` · `dag_runs.csv` 만들기 (표를 파일로 뽑아 볼 때. 대시보드는 운영 DB 를 직접 읽는다) |
| `dags/common/fullrun.py` · `dags/fullrun_server.sh` | 전체 흐름 한 번 실행 기록: 배치 1 → 드리프트 → 재학습 → 나쁜 모델 → 롤백 → API 복귀 (아래 9장) |
| `dags/common/alertsim.py` | 배치 정답 파일로 [이상] 알림 수·첫 알림 지연 모의 계산 (운영과 같은 판단 코드) |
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
python dags/common/jobs.py drift --batch 1
python dags/common/jobs.py train         # 송신이 끝난 마지막 배치로 재학습
python dags/common/jobs.py train --batch 1 # ④ 배치 1 재학습 폴더(data/retrain/batch_01) → ① run(retrain_dir=…)
```

## 2. 알림 시험 (WBS 3.2)

```powershell
docker compose -f compose.airflow.yml exec airflow-scheduler python /opt/project/dags/common/notify.py --test
```

결과는 JSON 으로 나온다(팀 공통 명세서 15장). `"sent_to": "slack#pipeline,email"`, `"ok": true` 면 Slack #pipeline 과
MailHog 두 곳에 도착한 것이다. 빠진 곳이 있으면 `"hint"` 대로 `.env` 의
`SLACK_WEBHOOK_PIPELINE`(또는 `SLACK_WEBHOOK_URL`)·`SMTP_HOST` 를 확인한다. 모든 알림은 `db/ops.db` 의 `alerts` 표에도 남는다.

### 받은 알림에 적힌 수신 환경

보내는 글 끝줄에 어떤 환경에서 나간 알림인지 적힌다. 받는 곳은 웹훅·메일 서버 주소로 가리고, 주소 자체는 적지 않는다.

```
(시연) [이상] 최근 30초 145건 중 145건(100.0%) · 모델 v3 · 감시 주기 30초 · …
수신 환경: 시연 모드 · 감시 30초마다 · 판정 창 30초 · 받는 곳 실제 Slack · 보낸 시각 12-22 10:32:03 KST
```

| 모드 | 감시 주기 | 판정 창 |
|---|---|---|
| 시연 모드 (`DEMO_MODE=1`) | 30초 | 30초 |
| 평소 운영 | 5분 | 5분 |
| 24시간 운영 (`ALWAYS_ON=1`) | 1분 | 최근 50분 |

- 받는 곳: `실제 Slack` · `로컬 수신기` · `실제 메일 서버` · `시험 메일함`(MailHog 등) · `Slack 이 아닌 주소`. `alert_delivery.detail` 끝에도 남는다 (예: `HTTP 200 · 실제 Slack`).
- `alerts` 표의 문구는 바뀌지 않는다.
- 지금까지 어떤 알림을 어디서 받았는지: [알림을 받은 환경](../docs/evidence/fullrun-local-20261222/README.md#알림을-받은-환경-피드백-2차-1)

### 실제 Slack 으로 [이상]·[롤백] 받아 보기 (약 4분)

`.env` 에 Slack 웹훅(`SLACK_WEBHOOK_URL`, 또는 채널별 두 개)만 있으면 된다. 데이터 파일이나 Airflow 는 없어도 된다.

```powershell
docker compose -f compose.slack.yml run --rm --build slack-live
```

Docker 없는 서버에서는 저장소 폴더에서 `sudo bash dags/slacklive_server.sh` 를 쓴다. 웹훅 주소를 물어 `.env` 에 넣고,
메모리 상한 1GB 를 걸어 같은 서버의 다른 서비스를 밀어내지 않는다. 한 번 돌고 끝나며 상시 감시는 아니다.
`--repeat 10` 을 붙이면 10번 따로 돌려 롤백 시간·Slack 응답 시간의 중앙값·최소·최대를 낸다 (약 30분). 나쁜 모델 투입 시점은 30초 감시 주기 안에 고르게 나눈다.

- 실제 HDFS 블록 표본을 보내 `[이상]` 을 받고, 나쁜 모델을 넣어 `[롤백]` 을 받은 뒤 API 가 직전 버전으로 돌아오는 것까지 확인한다.
- 임시 폴더에서 따로 돌아 운영 DB·champion·켜져 있는 서비스는 바뀌지 않는다. DAG 대신 스크립트가 같은 감시 코드를 30초마다 부른다.
- 기록은 `reports/slack-live/<시각>/RUN.md` 에 남는다. 웹훅 주소는 남지 않는다.
- 웹훅이 비었거나 Slack 주소가 아니면 시작하지 않는다.
- 웹훅이 하나면 `[강제 투입]`·`[롤백]`(채널 둘로 보내므로 2번)까지 모두 같은 채널에 온다. 합쳐서 4건이다.

### 롤백 소요 시간의 기준

**시작은 나쁜 모델이 API(`/model`)에 처음 보인 시각, 끝은 API 가 직전 버전으로 돌아온 것이 처음 보인 시각이다.** `fullrun.py` 가 이 기준으로 재서 `RUN.md` 와 `summary.json`(`rollback_time`)에 적는다. 알림 시각으로 재지 않는다.

### 실제 메일함으로 보내기

기본은 MailHog(가짜 메일함, http://localhost:8025)라 로그인·암호화가 없다. 실제 메일함으로 받으려면 `.env` 에 메일 서버와 계정을 넣는다.

```ini
# Gmail 예: 구글 계정 2단계 인증을 켜고 '앱 비밀번호' 16자리를 띄어쓰기 없이
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587                  # 587 → STARTTLS, 465 → 처음부터 SSL (SMTP_SECURITY 를 비우면 포트로 정함)
SMTP_USER=보내는계정@gmail.com
SMTP_PASSWORD=앱비밀번호
ALERT_EMAIL_TO=받을주소1@example.com,받을주소2@example.com
ALERT_EMAIL_FROM=              # 비우면 SMTP_USER (Gmail·네이버는 로그인 계정과 같아야 한다)
```

- 네이버는 `smtp.naver.com`, 465(ssl) 또는 587(starttls). 메일 설정에서 SMTP 사용을 켜야 한다.
- 암호화는 인증서를 확인한다. `SMTP_SECURITY` 로 `none`·`starttls`·`ssl` 을 직접 정할 수도 있다.
- 비밀번호는 `.env` 에만 둔다 (`.env` 는 깃에 올리지 않는다). 로그·`notify.py` 결과·`alerts` 표에는 계정과 비밀번호가 남지 않는다.
- 로그인에 실패하면 Slack·기록은 그대로 가고 메일만 빠진다. 경고 로그 `메일 로그인 실패 … 응답 535` 가 남는다.
- 바꾼 뒤 `notify.py --test` 로 확인한다 (`"ok": true`).

### 태스크 시간 제한 (멈춘 작업도 실패 알림)

모든 DAG 태스크에 시간 제한(Airflow `execution_timeout`)이 있다. 작업이 멈추면 제한 시간에 실패로 바뀌고,
재시도를 다 쓴 뒤 `[실패] train_dag.train · 1회 재시도 후 실패 · 시간 제한 1800초 초과` 알림이 한 번 간다.

| DAG | 기본값 | `.env` 키 |
|---|---|---|
| monitor_dag | 평소 300초, 시연 60초, 24시간 120초 (감시 주기에 맞춰 짧게) | MONITOR_TIMEOUT_SEC |
| drift·train·cleanup·export_dag | 1800초 (드리프트 리포트·학습·정리는 오래 걸릴 수 있어서) | TASK_TIMEOUT_SEC |

`0` 이면 시간 제한을 두지 않는다. Airflow 없이 `jobs.py loop` 로 돌릴 때는 시간 제한이 없다.

| 종류(kind) | 보낼 곳 | 문구 예 |
|---|---|---|
| anomaly | #alerts + 메일 | `[이상] 최근 5분 2,000건 중 106건(5.3%) · 모델 v3 · 예: blk_… · 구간 12-17 14:00~14:05 KST` |
| pipeline | #pipeline + 메일 | `[실패] monitor_dag.check_api_health · 3회 재시도 후 실패 · ApiError: … · 로그 http://… · 실행 monitor_dag/…` |
| rollback | #alerts + #pipeline + 메일 | `[롤백] 경보 비율 100.0% 이상 2주기 연속 → champion v4 → v3` |
| model | #pipeline | `[승격] v3 → v4 champion · F1 0.912` / `[거부] v6 · 사유` / `[강제 투입] v7 champion · 시연용 나쁜 모델` |
| drift | #alerts | `[드리프트] 배치 1 · 주요 항목 2/4 넘음 (쓰기 멈춤, 삭제 오류) → 재학습 시작` (④ 가 항목별 결과를 남기지 않았으면 `넘은 항목 비율 0.50`) |

### 알림 시각 기록과 탐지 지연 (평가 2-4 · 3-1)

`[이상]` 알림을 정할 때마다 `db/ops.db` 의 `alert_timing` 표에 한 줄을 남긴다. 보낸 알림뿐 아니라 같은 실행·쿨다운으로
**건너뛴 알림도 남는다**(반복 억제 증빙). `alerts` 표와 알림 문구는 그대로이고, `alert_timing` 은 ③ 이 처음 쓸 때 만든다.
시각은 모두 `alerts.ts` 와 같은 UTC ISO 다.

| 열 | 뜻 |
|---|---|
| `window_start`, `window_end` | 판정 창 [시작, 끝). 알림 문구 꼬리표 `구간 … KST` 와 같은 창 |
| `total`, `anomalies` | 창 안 판정 건수·이상 건수 (알림 문구의 숫자) |
| `first_anomaly_ts`, `first_anomaly_block` | 창 안 첫 이상 판정 시각(`predictions.ts`)과 그 블록. ② 송신 기록과 블록으로 맞추면 도착 → 판정 지연 |
| `rule_met_ts` | 창 처음부터 세어 알림 조건(이상 ≥ 10건 · 비율 ≥ 4%)을 처음 채운 판정 시각 |
| `decided_at` | 알림을 보내기로 정한 시각 (send_alert 시작) |
| `sent_at`, `sent_to` | 보내기를 마친 시각(= 그 알림의 `alerts.ts`)과 간 곳. 건너뛰었으면 `sent_at` 이 비어 있다 |
| `skipped` | 건너뛴 이유: 빈 값(보냄) · `같은 실행` · `쿨다운` |
| `model_version` | 알림 문구의 모델 버전 |

지연(초)은 아래 명령으로 본다. `--csv` 를 주면 같은 내용을 증빙 폴더에 저장한다 (엑셀에서 바로 열린다).

```powershell
docker compose -f compose.airflow.yml exec airflow-scheduler python /opt/project/dags/common/jobs.py latency --csv /opt/project/docs/evidence/2-4/alert_latency.csv
```

| 지연 열 | 계산 | 뜻 |
|---|---|---|
| `first_to_sent` | 발송 − 첫 이상 판정 | ③ 쪽 탐지 지연 전체 |
| `rule_to_sent` | 발송 − 조건 충족 | 감시 주기를 기다린 시간 + 처리 |
| `end_to_sent` | 발송 − 창 끝 | 스케줄러가 늦게 돈 시간 + 집계·발송 |
| `decided_to_sent` | 발송 − 판단 | Slack·메일 보내는 데 걸린 시간 |

읽는 법: ③ 은 감시 주기(평소 5분, 시연 30초)마다 창 하나를 보고, 창 안에 이상이 10건 이상이면서 4% 이상이어야 알린다.
그래서 `first_to_sent` 는 대부분 "창이 끝날 때까지 기다린 시간"이고, 길어야 주기 + 처리 시간이다. 조건을 일찍 채워도
창이 끝나야 알리므로 `rule_to_sent` 가 그 대기 시간을 보여 준다. 블록 도착 → 판정(②) 지연은 ② 송신 기록과
`first_anomaly_block` 으로 이어 붙인다. ② 와 ③ 은 같은 서버의 시계를 쓴다(compose·k3s 한 대).

## 3. 기준값과 시연 모드 (WBS 3.4)

| 항목 | 평소 | `DEMO_MODE=1` | `.env` 키 |
|---|---|---|---|
| 감시 주기 | 5분 (`*/5 * * * *`) | 30초 | MONITOR_EVERY_SEC |
| 알림 | 이상 비율 ≥ 4% 그리고 이상 ≥ 10건 | 같음 | ALERT_RATE, ALERT_MIN_ANOMALIES |
| 알림 판정 창 | 감시 주기와 같음 (5분) · `ALWAYS_ON=1` 은 최근 50분 | 30초 | ALERT_WINDOW_SEC |
| 묶음 알림 | 끔 · `ALWAYS_ON=1` 은 30분 안에 다시 채우면 같은 장애, 4시간마다 `[이상 지속]` | 끔 | ALERT_GROUP_GAP_SEC, ALERT_REMIND_SEC |
| 롤백 | 지금 champion 의 경보 비율 ≥ 15% 가 2주기 연속 | 같음 | ROLLBACK_RATE, ROLLBACK_CYCLES |
| 재시도 | 3회, 30 → 60 → 120초 | 1회, 10초 | TASK_RETRIES, TASK_RETRY_DELAY_SEC |
| 태스크 시간 제한 | 감시 300초, 나머지 1800초 | 감시 60초 | MONITOR_TIMEOUT_SEC, TASK_TIMEOUT_SEC (`0` 이면 없음) |
| 같은 알림 반복 | 같은 실행·같은 종류는 1번 | + 같은 제목은 3분에 1번 | ALERT_COOLDOWN_SEC |
| 드리프트 검사 | 10분마다, 송신이 5분 멈춘 배치 | 1분마다, 20초 멈춘 배치 | DRIFT_EVERY_SEC, DRIFT_QUIET_SEC |
| 운영 DB | `OPS_DB` → ② 의 `DB_PATH` → `db/ops.db` (상대 경로는 저장소 기준). Airflow 컨테이너 안은 항상 `/opt/project/db/ops.db` | 같음 | OPS_DB, DB_PATH |

- 알림 기준은 **4%·10건으로 확정**했다 (합의 #9, 12/11 · 허브 결정 #13). 기획서 처음 값은 5% 였다. 배치 4개로 다시 재도(12/22, `api/README.md`) 배치 전체 판정 비율은 1.6~3.5% 라 기준을 넘지 않고, 이상이 몰린 짧은 구간에서만 알림이 나간다.
- 시연의 '조용한 구간' 예시는 배치 4(정답 이상 1.27%)를, '이상이 몰린 구간' 예시는 배치 3 의 1,800번째 블록부터(2,400블록 중 217건, 9.0%)를 쓴다: `python streamer/send.py --batch 3 --single --offset 1800 --limit 2400 --rate 20`. 모델을 다시 학습해 판정 비율이 달라지면 ② `streamer/measure.py` 로 다시 재고 `.env` 만 고친다.
- 집계 구간은 실행 구간(5분)에 고정한다. 같은 실행을 다시 돌려도 결과와 알림이 같다 (멱등성).
- **24시간 모드의 알림 창과 묶음 (피드백 1).** 0.2건/초에서 1분 창은 12블록뿐이라 이상 10건·4% 를 거의 채울 수 없다. 그래서 `ALWAYS_ON=1` 은 1분마다 감시하되 [이상] 은 **최근 50분(600블록, ① 운영 평가의 판정 창)** 을 센다. 장애가 이어져 조건이 계속 채워지면 같은 장애로 묶어 첫 알림 1건 + 4시간마다 `[이상 지속]` 만 보낸다. 묶은 감시는 `alert_timing.skipped='묶음 (…)'` 으로 남는다. 알림이 가장 많은 배치 3: 쿨다운만 쓰면 24시간 22.8건 → 묶음 4.3건(예산 12건), 첫 알림은 장애 시작 0.1분 뒤. 계산: `python dags/common/alertsim.py data/batches/batch_03_truth.csv --markdown` (같은 판단 코드), 결과 [docs/evidence/part3_alert_budget.md](../docs/evidence/part3_alert_budget.md).
- 롤백 판단은 **지금 champion 버전의 판정만** 센다. 롤백하면 champion 이 바뀌므로 앞 주기에 남은 나쁜 판정으로 또 롤백하지 않는다.
- 시연 모드에서 API 를 멈추면: 다음 주기까지 ≤30초 + 응답 대기 + 재시도 10초 → 1분 안에 실패 알림 1건, 그 뒤 3분 동안 같은 알림은 다시 보내지 않는다.
- 드리프트 검사는 번호가 있는 배치만 한다: 배치 1 → `data/batches/batch_01.csv`. 송신이 끝났어도 배치 파일이 없으면 검사하지 않는다.
- `batch` 칸이 빈 판정(② `--file` 샘플, Swagger 시험)은 몇 건이든 드리프트 검사·재학습 대상이 아니다. 경보율에는 들어간다.

## 4. 시연 단계별 확인 (기획서 8-2, 7-6 체크리스트)

| 단계 | 하는 일 | ③ 에서 확인할 것 |
|---|---|---|
| 3 준실시간 운영 | `python streamer/send.py --batch 3 --single --offset 1800 --limit 2400 --rate 20` | 다음 감시 주기에 Slack #alerts·MailHog 에 `[이상]` 알림 |
| 4 실패와 재시도 | `docker compose stop api` → 재시작 | Airflow 에서 check_api_health 노란색(재시도) → 빨간색, `[실패]` 알림 1건 → 재시작 뒤 다음 주기 정상 |
| 5 드리프트와 재학습 | 배치 1 송신 (`python streamer/send.py --batch 1`), 또는 drift_dag 를 conf `{"batch": 1}` 로 실행 | `[드리프트]` 알림 → train_dag 자동 실행 (로그 `재학습 데이터: 배치 N 재학습 폴더 …`) → `[승격]` 또는 `[거부]`. 검수 정답이 덜 왔으면 `[재학습 대기]` 뒤 다시 확인 |
| 6 나쁜 모델과 롤백 | `python dags/common/jobs.py bad-model` (① make_bad_model + /reload) 뒤 송신 계속 | 2주기 안에 `[롤백] … champion v7 → v6`, API 가 이전 버전으로 판정 |

## 5. 다른 파트와 맞출 것 (계약 확인)

③ 은 아래 모양을 기대한다. 시험(`tests/automation_fakes.py`)의 가짜가 이 모양을 그대로 흉내 낸다.

- **① training**
  - `train.run(model_type, retrain_dir=폴더)` 는 새 버전 번호를 돌려준다. 폴더는 ④ 가 만든다 — 아래 "재학습 순서".  `registry.gate(ver)` 는 `"promote"` 또는 `"reject"` 를 돌려주고 사유는 버전 태그 `gate_reason` 에 남긴다 (③ 이 읽어 `[거부]` 알림에 넣는다). `rollback()` 은 되돌린 버전을 돌려준다.
  - `make_bad_model()` 은 나쁜 버전을 champion 으로 지정하기 **전에 지금 champion 을 previous 로 옮긴다** (이슈 #1 요청 → 팀 공통 명세서 5-6 에 반영). 그래야 롤백하면 원래 champion(v6)으로 돌아간다.
  - 승격 알림의 F1 은 학습 run 지표 `f1` 을 읽는다 (명세서 5-3).
- **② API** (part2-api 1차 구현 06e9cc9 과 맞춰 봄)
  - `GET /health` 는 정상이면 200, 모델이 없으면 503. `POST /reload` 응답에 `{"model_version": "4", "changed": true, …}`, `GET /model` 응답에 `version`. ③ 은 /reload 뒤 버전이 맞는지 확인하고, 다르면 오류로 재시도한다. /reload 가 실패하면 ② 는 503 을 돌려주고 이전 모델을 계속 쓰며, ③ 은 재시도한다.
  - `predictions.ts` 는 UTC `YYYY-MM-DD HH:MM:SS` (시간대 표시 없음). ③ 은 시간대가 없으면 UTC 로 읽는다.
  - `predictions.model_version` 은 행마다 판정에 쓴 버전이다. 롤백 판단은 이 값으로 지금 champion 의 판정만 센다.
  - `batch` 는 배치 번호(int, 1 이상)이고 `--file` 로 보낸 샘플은 비어 있다 → 위 3절대로 검사하지 않는다.
  - 운영 API 파드는 **1개**다 (명세서 2-2: `k8s/` 는 ⑤ 운영본, ② kind 시연은 `k8s/kind/`). `/reload` 는 요청을 받은 파드 하나만 모델을 바꾸므로, 파드가 여러 개면 나머지 파드는 옛 모델로 계속 판정하고 ③ 의 버전 확인도 어느 파드가 답하느냐에 따라 달라진다. ③ 은 `/reload` 방식을 그대로 쓴다. kind 시연에서 파드 2개를 보여 줄 때는 모델 교체를 `kubectl rollout restart` 로 한다.
- **④ monitoring**
  - `drift.run_drift(batch, current_path)` 는 감지 여부(bool)를 돌려주고 `drift` 표에 같은 `batch` 값으로 한 줄 남긴다. ③ 은 그 줄의 `drift_share` 와 `drift_items` 를 알림에 쓴다. 배치 번호는 int 로 넘기고 파일은 `data/batches/batch_NN.csv`.
  - `retrain_data.build(배치, champion_decisions(con), review_labels(con))` → `save()` 가 재학습 폴더를 만든다. 검수 정답이 덜 왔으면 `ReviewNotReady` → ③ 은 실패로 끝내지 않고 기다린다.
  - `record.log_retrain_data(버전, 폴더)`, `baseline.save_to_mlflow(baseline.build_retrain(버전, 폴더))` 로 새 버전에 재학습 데이터와 드리프트 기준을 붙인다 (심사 전에).
- **⑤ 통합·대시보드**
  - ⑤ 통합 `compose.yml` 이 `compose.airflow.yml` 의 서비스를 `extends` 로 그대로 가져다 쓴다 (`--profile automation`, PR #8). 저장소는 컨테이너의 `/opt/project` 로 마운트하고 `AIRFLOW__CORE__DAGS_FOLDER=/opt/project/dags`, `PYTHONPATH=/opt/project`.
  - `alerts` 표 열: `ts, kind, message, sent_to` (③ 은 표가 없으면 같은 열로 만든다).
  - `alert_timing` 표(③ 만 쓰는 덧붙임 표): `[이상]` 알림의 판정 창·첫 이상 판정·조건 충족·발송 시각 (위 2절). ② 는 탐지 지연 측정(평가 2-4)에, ⑤ 는 화면의 탐지 지연 표시(평가 3-5)에 읽기 전용으로 쓴다.
  - 대시보드는 **직접 조회가 기본**이다 (합의 #11 → 허브 결정 #12, dashboard_files 계약 v2): `alerts` 표를 읽기 전용으로 읽고, DAG 상태는 Airflow 2.x REST API `/api/v1/dags/{id}/dagRuns` (basic auth)에서 DAG 다섯 개(monitor·train·drift·export·cleanup)를 읽는다. 그래서 `compose.airflow.yml` 은 `AIRFLOW__API__AUTH_BACKENDS` 에 basic_auth 를 켜 둔다.
  - 재생 상태 `reports/replay/state.json` 의 `label, status, slot_start, slot_end, rows` 을 ⑤ 가 읽는다. 시각은 시간대가 붙은 ISO(UTC)로 쓴다.
  - 대시보드의 등록 파일 탭은 12/22에 빠졌다. 표를 파일로 뽑아 볼 때는 `python dags/common/export.py --out reports/automation` → `alerts.csv`·`dag_runs.csv` (예전 대시보드 '알림 이력'·'DAG 실행 상태' 등록 형식).

### 재학습 순서 (블록 단위 운영, monitoring/README.md "train_dag에서 부르는 순서")

| train_dag 태스크 | 하는 일 |
|---|---|
| wait_review | 재학습할 배치를 정하고 ④ `retrain_data.build → save` 로 재학습 폴더(`data/retrain/batch_NN`)를 만든다. 검수 정답이 덜 왔으면(`ReviewNotReady`) 실패 대신 `REVIEW_WAIT_SEC`(기본 10분, 시연 30초)마다 다시 확인한다 (센서 reschedule — 기다리는 동안 워커를 잡지 않는다). 처음 기다릴 때 #pipeline 에 `[재학습 대기]` 한 번. `REVIEW_TIMEOUT_SEC`(24시간)를 넘으면 이번 재학습은 건너뛰고(skipped, champion 유지) `[재학습 건너뜀]` 을 알린다. 확인 자체가 오류나 작업 시간 제한(`TASK_TIMEOUT_SEC`)에 걸리면 건너뜀이 아니라 실패 → 재시도 → `[실패]` 알림 |
| train | ① `run(model_type, retrain_dir=폴더)`. 재학습할 배치가 없으면 `run(model_type)` (최초 학습과 같은 데이터) |
| record | ④ `record.log_retrain_data(버전, 폴더)` · `baseline.save_to_mlflow(baseline.build_retrain(버전, 폴더))` |
| gate → promote / reject | ① 심사(폴더의 val.csv) → 교체 또는 유지 (지금과 같음) |

재학습할 배치는 이렇게 정한다 (드리프트가 감지된 배치까지 ④ 가 최근 3배치로 데이터를 만든다):

| 들어온 배치 (drift_dag 검사 배치 · train_dag conf `batch` · `jobs.py train --batch`) | 재학습 배치 |
|---|---|
| 숫자 (`1`, `"05"`) | 그 배치 그대로 |
| 비었음 | ops.db 에서 송신이 끝난(마지막 판정 뒤 `DRIFT_QUIET_SEC` 만큼 조용한) 숫자 배치 중 가장 최근 것 |
| 끝난 숫자 배치가 없음 | 폴더 없이 `run(model_type)` |

train 로그에 `재학습 데이터: 배치 1 재학습 폴더 …/data/retrain/batch_01 (요청 배치 '1')` 처럼 남는다.
순수 Python 스케줄러(`jobs.py loop`)도 같다: 정답을 기다리는 재학습은 드리프트 주기마다 다시 해 보고, 24시간이 지나면 `[재학습 건너뜀]` 을 알린다.

보관 기간: cleanup_dag 은 판정·정답을 `KEEP_DAYS`(7일)만 남기지만, **최근 `KEEP_BATCHES`(3)배치와 지금 보내는 배치의 줄은 날짜와 상관없이 남긴다** — 배치 간격이 길어도 ④ 재학습이 최근 3배치의 판정을 읽을 수 있다.

### 팀 공통 명세서 v1.0 과 맞춤 (12.10)

① 이 정리한 팀 공통 명세서(기준 part3-automation@9b70307)와 대조했다. 확정 항목은 맞췄고, '합의 필요'(16장)는 고치지 않았다.

| 명세서 | 맞춘 내용 |
|---|---|
| 8-1 DB 연결 | `PRAGMA journal_mode=WAL`, `busy_timeout=5000`, `timeout=5` (전에는 30초). 잠기면 태스크 재시도가 맡는다 |
| 12장 환경 변수 | `MLFLOW_DISABLE_AGENT_HINT=1` (compose·`.env` 예시, `jobs.py` 직접 실행 때도 기본 1) |
| 15장 로그·CLI | 로그 형식 `%(asctime)s %(levelname)s %(message)s`, `notify.py` 결과도 JSON |
| 16장 #7 DB 경로 | 통일 전까지 `OPS_DB` 와 ② 의 `DB_PATH` 둘 다 받는다 (위 3절) |

'합의 필요' 중 ③ 이 걸렸던 #8 시각 형식은 DB 저장 UTC · 화면 표시 KST 로 정해졌다 (허브 결정 #14). 읽을 때는 두 형식을 다 읽는다.

## 6. 시험

```powershell
python -m unittest discover -s tests -p "test_automation*.py" -v
```

- `test_automation.py`: Airflow 없이 판단·알림·롤백·드리프트·재학습·내보내기 (가짜 API·Slack·SMTP·①·④).
- `test_automation_airflow.py`: Airflow 2.10.5 가 깔려 있으면 DAG 6개를 `dag.test()` 로 실제로 돌린다 (없으면 건너뜀).
  - 설치: `pip install "apache-airflow==2.10.5" --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt`

### ② 실제 코드와 연동 점검 (12.10, WBS 3.6 미리 보기)

②(part2-api 06e9cc9)의 API·송신기를 MLflow 3.18.1 서버 위에 그대로 띄우고, ③ 을 시연 모드(`jobs.py loop`)로 붙여 시연 단계를 순서대로 돌렸다. ①④ 는 아직 코드가 없어 대역(①: 기획서 p.8 뼈대 + make_bad_model 수정 요청 반영, ④: drift 표에 한 줄 쓰는 가짜), Slack·메일은 가짜 서버, 데이터는 합성(이상 7%).

| 단계 | 결과 |
|---|---|
| 3 준실시간 운영 | 송신 시작 32초 뒤 `[이상] 최근 30초 416건 중 24건(5.8%) · 모델 v1` → #alerts·메일 |
| 6 나쁜 모델과 롤백 | `[강제 투입] v2` 뒤 **50초** 만에 `[롤백] … champion v2 → v1`, ② `/model` 이 v1 로 돌아옴 (WBS 3.5: 약 2분 안) |
| 4 실패와 재시도 | (시연 모드, 가짜 Slack·메일로 받음) API 중지 **28초** 뒤 `[실패] … 1회 재시도 후 실패` 1건 → 75초 멈춰 있어도 1건 (WBS 3.4: 1분 안 1건) |
| 5 드리프트와 재학습 | 실제 배치 1 로 끝까지 돈 기록은 [docs/evidence/fullrun-local-20261221](../docs/evidence/fullrun-local-20261221/README.md) |

- `predictions.ts`(시간대 없는 UTC)·`model_version`·`/reload`·`/health` 503 모두 ③ 과 맞았다.
- mlflow 3.18.1·scikit-learn 1.9.1·pandas 를 Airflow 2.10.5(Python 3.11)에 넣어도 Airflow 핵심 패키지(SQLAlchemy 1.4 등)는 그대로이고, 위 시험 42개가 그대로 통과했다.
- ①④ 의 실제 코드로 처음부터 끝까지 다시 확인한 기록은 [12/22 전체 흐름](../docs/evidence/fullrun-local-20261222/README.md)이다.

## 7. 24시간 운영 (k3s + compose + D1)

발표 뒤에도 파이프라인이 계속 돌아가게 하는 구성이다. 데이터는 많지 않게(1시간에 648건), 배치 1~4 를 조금씩 돌아가며 보낸다.

| 어디서 | 무엇이 | 왜 거기서 |
|---|---|---|
| k3s (서버 한 대) | ② API · MLflow · ⑤ 대시보드 (Deployment + NodePort 30800·30500·30851), 재생 CronJob(매시 정각), ops.db 표 만들기 Job | 늘 떠 있어야 하는 서비스: 죽으면 다시 띄우고, 매시 재생은 쿠버의 CronJob 이 맡는다 |
| docker compose (같은 서버) | ③ Airflow + PostgreSQL + MailHog/Mailpit (`compose.airflow.yml`) | Airflow 공식 배포 방식 그대로. `API_URL=http://host.docker.internal:30800` 로 k3s 서비스에 붙는다 |
| Cloudflare D1 (선택) | 시간별 요약·알림·드리프트 결과·지금 상태 | 서버가 꺼져도 남는 작은 바깥 사본. 허브는 이것만 읽어도 운영 현황을 보여 줄 수 있다 |
| 뷰엉이 허브 | 운영 대시보드 탭 (지금처럼 터널) | 보는 곳. 팀원은 허브 로그인만 하면 된다 |

저장소는 서버의 한 폴더(예: `/srv/hdfs-ops`)에 두고 `db/ data/ reports/ mlruns/` 를 k3s(hostPath)와 compose(붙이기)가 같이 쓴다.

### 재생 (dags/common/replay.py)

1시간이 한 칸이다. 칸 번호 = 지금 시각 ÷ 1시간, 칸마다 `REPLAY_ITEMS`(기본 `1-4`)를 차례로 돈다 → 4시간에 한 바퀴, 하루 여섯 바퀴.

- 한 칸에 초당 0.2건 × 3600초 × 0.9 = **648건**을 ② 송신기(`streamer/send.py --batch N --single --rate 0.2 --offset … --limit 648`)로 보낸다. 정답은 60초 뒤 (`--label-delay 60`).
- 바퀴마다 그 배치의 다른 648블록을 보낸다. 배치 1~3 은 약 185바퀴(31일), 배치 4 는 약 147바퀴(24일) 뒤에야 같은 블록이 다시 나온다.
- 지금 칸과 다음 3칸을 `reports/replay/state.json` 에 쓴다 (⑤ 대시보드·D1 이 읽는다).

```bash
python dags/common/replay.py --plan      # 보내지 않고 지금 칸만 보기
python dags/common/replay.py             # 지금 칸 보내기 (k3s CronJob 이 매시 정각에 이것을 실행)
```

### 하루에 일어나는 일

| 장면 | 언제 | 무엇을 보면 되나 |
|---|---|---|
| 준실시간 감시 | 1분마다 | `[이상]` 은 최근 50분(약 600건)을 센다. 이상이 몰린 구간에서만 알리고, 같은 장애는 묶어 4시간마다 `[이상 지속]` 만 보낸다 |
| 드리프트 검사 | 칸이 끝나고 5~15분 뒤 (같은 배치도 새 판정이 100건 쌓이면 다시 잰다) | 달라졌으면 `[드리프트]` → train_dag. 다만 재생은 배치의 일부(648건)만 보내므로 재학습에 필요한 정답이 다 모이지 않아 `[재학습 대기]` 뒤 24시간이 지나면 건너뛴다. 재학습까지 보려면 배치 전체를 보낸다 (`send.py --batch 1`) |
| 나쁜 모델 → 롤백 | 사람이 `python dags/common/jobs.py bad-model` 할 때 | 다음 1~2분 감시에서 `[롤백] … champion vN → vM` |
| 정리 | 매일 03:30 (한국) | cleanup_dag: 판정·정답 7일, Airflow 로그·실행 기록 3일 |
| D1 요약 | 10분마다 (설정했을 때) | export_dag: ops_hourly·ops_alerts·ops_drift·ops_status |

### D1 설정 (선택, 준비는 ⑤ 지예 담당)

올리는 코드는 ③(`export_dag`·`common/d1.py`), 데이터베이스·토큰 준비와 첫 확인은 ⑤ 가 맡는다 (12.10 결정).

1. Cloudflare 대시보드에서 D1 데이터베이스를 하나 만들고(이름 예: `hdfs-ops`) ID 를 적어 둔다.
2. API 토큰을 만든다: 권한은 **Account → D1 → Edit** 하나만.
3. 서버의 `.env` 에 `CF_ACCOUNT_ID`·`D1_DATABASE_ID`·`CF_API_TOKEN` 을 넣고 `docker compose -f compose.airflow.yml up -d` 로 다시 띄운다.
   표는 첫 실행 때 만들어진다. 토큰은 `.env` 에만 두고 깃·채팅·로그에 남기지 않는다 (③ 코드도 오류 문구에서 토큰을 가린다).
4. 손으로 한 번 올려 보기: `docker compose -f compose.airflow.yml exec airflow-scheduler python /opt/project/dags/common/jobs.py export`

## 8. 허브 서버 사본 (PC 가 꺼져도 허브에서 대시보드 보기)

시연 PC 나 24시간 서버가 꺼지면 허브의 [운영 대시보드](dash.<허브 주소>)도 비어 버린다. 이를 막으려고 ③ 이 운영 기록을 10분마다 허브로 보내고,
허브 서버는 받은 기록을 같은 ⑤ 대시보드 코드(정해 둔 커밋, 읽기 전용)로 보여 준다. PC 가 켜져 있으면 PC 쪽 대시보드가 먼저 보이고,
꺼져 있으면 자동으로 서버 사본으로 넘어가며 맨 위에 "언제 받은 기록인지" 가 나온다.

| 보내는 것 | 어떻게 |
|---|---|
| 운영 DB (`db/ops.db`) | 쓰는 중이어도 일관된 사본(sqlite backup) → gzip. 네 표(predictions·labels·alerts·drift)의 모양이 그대로면 보내지 않음 (`db/.hub_push.json`) |
| 재생 상태 (`reports/replay/state.json`) | 대시보드가 읽는 열쇠(label·status·slot_start·slot_end·rows)만 |
| 드리프트 리포트 (`reports/drift_*.html`) | 허브에 있는 것과 내용이 다른 것만, 최근 40개 |

허브는 받은 DB 를 그대로 쓰지 않고 네 표의 알려진 열만 새 파일에 다시 담는다. ① 모델(MLflow)·Airflow 실행 상태는 PC 가 켜져 있을 때만 보인다.

1. 허브 관리자·리더가 [운영 대시보드] 탭 관리 카드에서 **[전송 열쇠 만들기]** 를 누른다 (한 번만 보이는 열쇠, 사본 보내기만 됨).
2. `.env` 에 넣는다. 열쇠는 `.env` 에만 두고 깃·채팅·로그에 남기지 않는다 (③ 코드도 오류 문구에서 열쇠를 가린다).
   ```
   HUB_URL=https://viewops-team.duckdns.org
   HUB_DASH_KEY=(관리 카드에서 받은 열쇠)
   ```
3. `docker compose -f compose.airflow.yml up -d` 로 다시 띄우고 Airflow 에서 `hubpush_dag` 를 켠다 (`HUB_PUSH_EVERY_SEC`, 기본 600초).
4. 손으로 한 번 보내 보기: `docker compose -f compose.airflow.yml exec airflow-scheduler python /opt/project/dags/common/jobs.py hub-push`
   (Airflow 없이: `python dags/common/jobs.py hub-push`. `loop` 도 설정이 있으면 같은 주기로 보낸다.)
5. 허브 관리 카드의 "마지막으로 받은 기록" 에 받은 시각·행 수가 나오면 된다. 열쇠가 틀리면 `[실패] … 401` 알림이 한 번 오고(쿨다운), 열쇠를 다시 만들어 넣으면 된다.

## 9. 전체 흐름 한 번 실행 기록 (피드백 1차 최우선)

같은 실행 하나로 다음을 남긴다.

- 최초 모델 (champion 이 없을 때만)
- 배치 1 송신 → `drift_dag` 감지 → `train_dag drift__<drift Run ID>`
  - 정답 대기 → 학습 → 게이트 → 승격/거부 → API 확인
- 나쁜 모델 강제 투입 → 배치 2 앞부분 → `monitor_dag` 롤백 → API 버전 복귀

결과는 `RUN.md` 와 json 이다.

- DAG Run ID 와 태스크 상태
- `retrain_runs`: 재학습 한 번의 드리프트 Run ID·배치·후보·결정·champion·API 버전
- 알림과 채널별 결과·응답 시각 (`alert_delivery`)
- 메일함이 받은 시각
- 2초마다 읽은 API 버전

서버 (저장소 폴더에서, 시연 리허설 때만. 운영 champion 이 바뀐다):

```bash
bash dags/fullrun_server.sh
```

- `.env` 의 `AIRFLOW_ADMIN_USER`·`AIRFLOW_ADMIN_PASSWORD` 로 Airflow REST 에 들어간다. 비밀번호는 화면·기록에 남기지 않는다.
- ①④ 코드는 `airflow-scheduler` 컨테이너 안 파이썬으로 돈다.
- ② 송신기는 서버 파이썬(pandas·requests 가 없으면 `.venv-fullrun` 을 만듦)으로 돈다.
- API 는 `http://127.0.0.1:30800`, 메일함(MailHog·Mailpit)은 `:8025` 다.
  - 다르면 `API=`, `MAILBOX=`, `AIRFLOW_URL=` 로 넘긴다.
- 배치 파일이 없으면 먼저 `python -m monitoring.batches` 로 만든다.
- 끝나면 monitor·drift·train DAG 의 켜짐/꺼짐을 실행 전 상태로 되돌린다.
- 기록은 `reports/fullrun/<UTC 시각>/RUN.md` 에 남는다.
- 연결만 확인하려면 `FULLRUN_ARGS="--steps collect" bash dags/fullrun_server.sh` 를 쓴다. 아무것도 바꾸지 않고 지금 기록만 모은다.

로컬에서 실제 HDFS 데이터로 돌린 기록:

- [docs/evidence/fullrun-local-20261222/](../docs/evidence/fullrun-local-20261222/README.md): 고치지 않은 main `d45b449`. 드리프트 검사(120,000블록) 약 17초, 롤백 소요 시간 48.2초
- [docs/evidence/fullrun-local-20261221/](../docs/evidence/fullrun-local-20261221/README.md): 확정 라벨을 실제로 기다린 기록. ④ `monitoring/concept.py` SQL 을 로컬에서만 고친 상태였고, 그 수정은 #51·#52 로 main 에 들어갔다
