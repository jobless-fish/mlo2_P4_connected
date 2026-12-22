# HDFS 단일 서버 24시간 운영

목적은 발표 후에도 로그 판정·감시·드리프트·모델 교체 흐름을 한 서버에서 계속 실행하고, 팀원이 대시보드에서 현재 결과를 확인하게 하는 것이다. 기준은 전달받은 `TASK_24H_K3S.md`이다. API·MLflow·대시보드·매시 재생은 k3s, Airflow는 기존 Compose를 사용한다. 허브 연결은 ③ 담당 범위다.

## 1. 서버 준비

Ubuntu 22.04/24.04, Python 3, Git, Docker Engine 및 Compose 플러그인, sudo 권한이 필요하다. 서버 한 대·로컬 디스크 전용이며 NFS나 여러 노드에서 같은 SQLite 파일을 쓰지 않는다. 4 CPU·8GB RAM 권장, 4GB는 스왑 4GB와 `AIRFLOW_WEB_WORKERS=2`를 준비한다. ARM은 `MAILHOG_IMAGE=axllent/mailpit:v1.21`을 사용한다.

클라우드 보안 그룹에서 외부 인바운드는 SSH 22번만 허용한다. Docker 공개 포트와 k3s NodePort는 ufw만으로 차단된다고 가정하지 않는다. 대시보드는 SSH 터널 또는 담당자가 구성하는 허브를 통해 접속한다.

## 2. 저장소 준비

팀 병합이 끝난 main을 고정 경로에 받는다. 배포할 커밋이 main에 포함되었는지 먼저 확인한다.

```bash
sudo mkdir -p /srv/hdfs-ops
sudo chown "$USER":"$(id -gn)" /srv/hdfs-ops
git clone https://github.com/jobless-fish/mlo2_P4_connected.git /srv/hdfs-ops
cd /srv/hdfs-ops
git checkout main
```

## 3. 서버 .env

```bash
cp deploy/server.env.example .env
chmod 600 .env
nano .env
ip -4 addr show docker0
```

서버용 새 `DASHBOARD_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, ④가 확정한 `EVIDENTLY_VERSION`을 입력한다. 노트북 비밀번호를 재사용하지 않는다. `AIRFLOW_ADMIN_USER` 기본은 airflow다. `.env`는 한 줄당 `KEY=value`이며 따옴표로 감싼 리터럴 값을 지원한다. 셸 명령·변수 확장을 사용하지 않는다. `$`가 포함된 비밀번호는 작은따옴표로 감싸 Compose에서도 그대로 읽히게 한다. 값이나 `.env` 전체를 채팅·로그·Git에 올리지 않는다.

Docker bridge가 `172.17.0.1`인지 확인한다. 다르면 `.env`의 `AIRFLOW_BIND_ADDRESS`와 `k8s/dashboard.yaml`의 `AIRFLOW_API_URL`을 함께 맞춘 뒤 검증 결과를 남긴다. Compose는 `API_URL=http://host.docker.internal:30800`, `MLFLOW_TRACKING_URI=http://host.docker.internal:30500`을 사용한다. k3s 안에서는 서비스 이름 api·mlflow로 연결한다.

`ALWAYS_ON=1`은 ③의 상시 감시·정리·내보내기를 켠다. 기본 보관 정책은 판정·정답 7일, Airflow 로그 3일이다. 대시보드의 판정·정답 행 수는 **현재 보관 중인 행 수**이며 아직 정리되지 않은 오래된 행을 포함할 수 있다. 그래프는 최근 최대 1,000행 기준이다. alerts·drift를 7일 누적으로 오해하지 않는다. 보관 정책·표시 기준을 바꾸면 `./ops.sh up`을 다시 실행한다. 같은 .env에서 Airflow와 대시보드로 전달된다.

### 메일 수신과 태스크 시간 제한

기본 메일 서버는 MailHog이며 실제 메일함 발송은 선택 사항이다. `deploy/server.env.example`의 키를 서버 `.env`에 설정하고 `./ops.sh up`으로 Airflow Compose에 다시 반영한다. `.env`를 저장하거나 컨테이너를 단순 restart하는 것만으로 환경변수가 갱신되지는 않는다.

- 실제 Gmail을 사용할 경우 `SMTP_HOST=smtp.gmail.com`, `SMTP_PORT=587`, `SMTP_USER`(발신 계정), `SMTP_PASSWORD`(앱 비밀번호), `ALERT_EMAIL_TO`(수신 주소)를 지정한다. 여러 수신자는 쉼표로 구분한다. 계정·비밀번호는 채팅·Git·공개 설정에 올리지 않는다.
- `SMTP_SECURITY`가 빈칸이면 587은 STARTTLS, 465는 SSL을 선택한다. `ALERT_EMAIL_FROM`이 빈칸이면 `SMTP_USER`를 쓰고, 그 값도 없으면 기존 MailHog 발신 주소를 사용한다.
- 설정 후 서버에서 `docker compose -f compose.airflow.yml exec -T airflow-scheduler python /opt/project/dags/common/notify.py --test`로 실제 발송 결과를 확인한다. 이 명령은 Slack #pipeline과 메일에 시험 알림을 보내므로 채널·수신 계정이 준비된 뒤 실행한다. `ok=true`는 두 채널 모두 성공했다는 뜻이며, 메일만 성공하면 `sent_to`에 email이 있어도 `ok=false`일 수 있다. MailHog 확인과 실제 외부 메일함 도착 증빙은 구분한다. 이번 문서 보완에서 실제 Gmail 발송을 수행한 것은 아니다.
- `MONITOR_TIMEOUT_SEC`, `TASK_TIMEOUT_SEC`는 초 단위이며 빈칸이면 ③ 기본값을 따른다. 감시는 평소 300초·시연 60초·상시 운영 120초, 다른 태스크는 1800초다. `0`은 시간 제한을 해제하므로 멈춘 작업 감지가 필요하면 빈칸 또는 유효한 제한을 유지한다.

## 4. 데이터 준비

원본과 운영 데이터는 Git에 없다. 앞 120,000블록은 학습용, 나머지 455,061블록은 운영용이고 ④가 배치 4개(120,000 × 3 + 95,061)로 나눈다. Linux에서는 Python 3.11 환경에서 다음을 차례로 실행한다.

```bash
python -m data_prep.hdfs.split --raw data/preprocessed/Event_occurrence_matrix.csv --out data/occurrence_split
python -m data_prep.hdfs.split --raw data/preprocessed/Event_traces.csv --out data/traces_split
python -m monitoring.batches      # data/batches/batch_01~04.csv 와 batch_01~04_truth.csv
```

`data/occurrence_split/train.csv`, `data/traces_split/train.csv`, 배치 파일 4개와 정답 파일 4개가 하나라도 없으면 `up`은 중단한다. 임의 값이나 예제 데이터를 운영 데이터처럼 넣지 않는다. 파일의 열·의미는 공통 명세서와 각 담당 README를 따른다.

## 5. 설치·시작·첫 학습

```bash
./ops.sh install
./ops.sh up
./ops.sh status
./ops.sh train
./ops.sh logs airflow
curl -s http://127.0.0.1:30800/model
```

install은 Docker가 없으면 안내 후 중단한다. k3s 설치 옵션은 지시서의 `--write-kubeconfig-mode 644 --disable traefik`을 사용한다. 이 파일에는 클러스터 관리자 자격 증명이 있으므로 서버 계정 접근을 제한한다. DB·reports에는 그룹 0과 기본 ACL을 설정하고 저장 폴더도 UID 1000이 기록할 수 있게 한다.

up은 이미지 네 개를 빌드한다. API·MLflow·대시보드 이미지는 변경된 ID만 k3s에 넣고 해당 Deployment를 재시작한다. 비밀번호 또는 공유 표시 설정 변경은 대시보드를 재시작해 반영한다. 중간 실패는 실패 코드로 끝나며 다시 up으로 시도할 수 있다. API의 DB 초기화는 initContainer가 한다. SQLite 공유와 `/reload` 일관성을 위해 세 Deployment는 각각 파드 1개, Recreate 전략이다. 짧은 중단을 감수하는 구성이다.

대시보드의 `ALWAYS_ON`, `KEEP_DAYS`, `ALERT_RATE`, `ROLLBACK_RATE`, `DRIFT_SHARE_THRESHOLD`, `AIRFLOW_DAG_IDS`는 up이 .env에서 허용한 키만 추려 `hdfs-settings` ConfigMap으로 전달한다. 비밀번호는 기존 `hdfs-env` Secret에 따로 둔다. .env 전체·Cloudflare 토큰·Slack 웹훅은 ConfigMap에 들어가지 않는다. 매니페스트만 직접 적용하는 경우 두 리소스가 먼저 있어야 하므로 최초 실행과 설정 갱신은 ops.sh를 사용한다.

Airflow 스케줄러가 healthy가 된 뒤 monitor·drift·train·cleanup·export DAG를 모두 unpause한다. drift가 부른 train도 실행되어야 하므로 train을 닫아 두지 않는다. export는 D1 미설정 상태에서는 예약되지 않을 수 있다. `train`은 DAG를 요청하는 명령이며 성공·champion 생성 여부는 Airflow 실행 결과와 `/model`로 별도 확인한다.

## 6. Cloudflare D1 준비

Cloudflare 계정 소유자가 콘솔에서 다음을 진행한다. 데이터베이스·토큰은 이 구현 작업에서 실제 생성하지 않았다.

1. D1 데이터베이스 `hdfs-ops`를 만들고 Account ID와 Database ID를 확인한다.
2. 사용자 API 토큰에서 Custom token을 만들고 해당 계정에만 Account → D1 → Edit 권한을 부여한다.
3. 서버 `.env`에 `CF_ACCOUNT_ID`, `D1_DATABASE_ID`, `CF_API_TOKEN`을 직접 입력한다. 세 키는 함께 설정한다. 토큰은 채팅으로 보내지 않는다.
4. 다음 명령으로 Airflow 환경을 갱신하고 기존 ③ exporter를 실행한다.

```bash
./ops.sh up
./ops.sh d1
```

첫 내보내기에서 ③ 코드가 ops_hourly·ops_alerts·ops_drift·ops_status 네 표를 만든다. 원본 HDFS나 모든 판정 행을 올리는 구조가 아니라 운영 요약만 전송한다. Slack·Cloudflare 자격 증명은 Airflow Compose만 사용하며 k3s Secret에는 들어가지 않는다. k3s Secret에는 대시보드 비밀번호와 Airflow 조회 계정 두 키만 저장한다.

콘솔에서 다음을 실행하고 10분 뒤 ts가 바뀌는지 비교한다. `ops.sh d1` 종료 코드뿐 아니라 출력 JSON의 내보낸 행 수와 오류도 확인한다.

```sql
SELECT * FROM ops_status;
SELECT * FROM ops_hourly ORDER BY hour DESC LIMIT 10;
```

403이면 토큰 권한·계정을 확인한다. D1 응답·SQL 오류는 원본 exporter 담당 ③에게 결과를 전달한다. 사용량은 콘솔에서 확인하며 무료 사용량을 보장하지 않는다.

## 7. 연결·재생 확인

```bash
./ops.sh status
AIRFLOW_IMAGE_NAME=hdfs-airflow:team docker compose -f compose.airflow.yml exec -T airflow-scheduler curl -s http://host.docker.internal:30800/health
AIRFLOW_IMAGE_NAME=hdfs-airflow:team docker compose -f compose.airflow.yml exec -T airflow-scheduler curl -s http://host.docker.internal:30500/health
k3s kubectl -n hdfs exec deployment/dashboard -- python -c "import urllib.request; print(urllib.request.urlopen('http://172.17.0.1:8080/health').status)"
python3 dags/common/replay.py --plan
k3s kubectl -n hdfs get cronjob replay
```

대시보드 이미지에는 wget이 없으므로 같은 연결 검사를 Python 표준 라이브러리로 한다. Airflow→k3s 연결이 안 되면 host-gateway·서버 iptables를 확인하고 서버 기본 IP로 시험해 결과를 기록한다.

정각에 기본 648건을 0.2건/초로 약 54분 동안 보내고 `reports/replay/state.json`을 갱신한다. sending→done, 판정 증가를 확인한다. 파일이 없거나 손상되면 화면의 재생 줄은 생략된다. 표시된 재생 칸의 날짜·KST 시각(DB·재생 상태 파일 저장은 UTC)을 보고 최신 상태인지 판단한다.

수동 재생은 예약 작업과 겹치지 않을 때만 사용한다. 수동 Job은 CronJob의 Forbid 제약 밖에서 실행된다.

```bash
k3s kubectl -n hdfs create job --from=cronjob/replay replay-now-$(date +%s)
./ops.sh logs replay
```

로컬 PC의 SSH 터널 예시(서버 주소는 실제 값으로 변경):

```bash
ssh -N -L 18501:127.0.0.1:30851 -L 5000:127.0.0.1:30500 -L 18080:172.17.0.1:8080 user@server
```

브라우저에서 `http://localhost:18501`을 연다. 기본 DAG는 monitor·train·drift·export·cleanup 다섯 개이고, 필요한 경우 대시보드 환경 변수 `AIRFLOW_DAG_IDS`로 쉼표 구분 목록을 지정한다. 혼동행렬·특징 중요도는 MLflow evaluation 산출물이 있을 때, 드리프트 리포트는 ④가 reports에 기록했을 때 조회한다. 없는 결과를 생성 완료로 표시하지 않는다.

## 8. 자주 보는 문제

- API `/health` 503: 프로세스는 떠 있으나 모델이 아직 없다. TCP 준비 검사는 통과해야 첫 `/reload`가 가능하다. readiness를 HTTP `/health`로 바꾸지 않는다.
- MLflow 403: `MLFLOW_SERVER_ALLOWED_HOSTS`의 `host.docker.internal:30500`과 probe Host 헤더를 확인한다. status는 `localhost:30500` Host 헤더로 조회한다. SSH 터널의 MLflow UI는 허용된 `http://localhost:5000`으로 연다.
- SQLite 권한 오류: install을 다시 실행하고 ops.db·wal·shm 그룹 0/664, db·reports 기본 ACL을 확인한다. SQLite 파일만 복사해 권한을 잃지 않게 한다.
- ImagePullBackOff: Docker 이미지와 k3s 이미지는 별개다. up의 import 성공 여부를 확인한다. imagePullPolicy는 Never다.
- 대시보드 DAG 조회 오류: bridge 주소·8080 바인딩·계정·다섯 DAG 등록을 확인한다. 미등록 DAG를 성공으로 간주하지 않는다.
- ARM의 메일 컨테이너 오류: Mailpit 설정을 확인한다. 오라클 Ubuntu는 기본 iptables도 확인한다.
- 메모리 부족: 먼저 서버 메모리와 스왑·Airflow worker 수를 확인한다. ④ 패키지 버전 미확정은 담당자와 합의한 후 입력한다.

## 9. 중지·재시작·업데이트

```bash
# 저장 볼륨을 지우지 않고 중지
k3s kubectl -n hdfs patch cronjob replay -p '{"spec":{"suspend":true}}'
k3s kubectl -n hdfs scale deployment api mlflow dashboard --replicas=0
AIRFLOW_IMAGE_NAME=hdfs-airflow:team docker compose -f compose.airflow.yml stop
# 재시작: up은 replicas와 CronJob 설정을 복원한다
./ops.sh up
./ops.sh update
./ops.sh status
```

진행 중인 Job은 suspend만으로 종료되지 않는다. 중지 전 get jobs로 확인한다. update는 `git pull --ff-only`를 쓰므로 로컬 변경·분기가 있으면 먼저 Git 상태를 정리한다. DB·reports·MLflow 저장 폴더·.env를 삭제하지 않는다. 재부팅 후 5분 내 자동 복구는 실제 서버에서 별도 검증한다.

팀 공유용 안내: “⑤ 서버 설정 구현을 part5-dashboard에 반영했습니다. 운영 경로는 /srv/hdfs-ops이며 실행·D1 절차는 docs/OPERATIONS-24H.md입니다. ① 데이터·모델 준비, ② 모델 로드·롤백 연결, ③ Compose↔k3s 감시·D1 내보내기, ④ monitoring 구현·배치 파일·패키지 버전 확정을 함께 확인해야 합니다. 서버 배포·장시간 재생·D1 실전송·재부팅 검증 완료 여부는 검증 보고서를 기준으로 봐 주세요.”
