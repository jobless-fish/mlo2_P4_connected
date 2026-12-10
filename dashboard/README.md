# 파트별 데이터 통합 대시보드

목적은 각 파트의 결과 데이터를 서버 한곳에 모아 보여주는 것이다. 현재는 Streamlit 화면 틀과 파일 등록·열 연결·영구 저장까지 구현한다. 실제 서버에 배포하지는 않았다.

## 1. 프로젝트 계획서와 연결되는 범위

원본 `파트별_상세기획서.pdf` 3쪽에는 실행 환경으로 **Docker, Docker Compose, Docker Desktop(WSL2)**가, 18쪽에는 Windows에서 Airflow를 실행할 환경으로 Docker Desktop(WSL2)가 명시되어 있다. 19쪽의 최종 구성은 PostgreSQL, Airflow webserver/scheduler, MLflow, FastAPI, Streamlit, MailHog를 Compose로 묶고 `data/`, `db/`, `mlruns/`, `reports/`를 공유하는 방식이다.

따라서 Windows 개발·실행 PC에서 WSL2 기반 Docker Desktop을 준비하는 것은 계획서에 맞다. 관계는 **Windows → WSL2의 Linux 실행 기반 → Docker Desktop → 프로젝트 컨테이너**다. WSL2는 프로젝트에 새로운 기능을 추가하는 서비스가 아니다.

현재 `compose.dashboard.yml`은 **대시보드 하나만 확인하는 개발용 구성**이다. 전체 서비스 통합이 완료된 Compose라고 표시하지 않는다. 원본의 운영 DB·MLflow·Airflow 자동 조회도 아직 연결하지 않았다. 사용자가 요청한 파일 종류·열 지정은 팀 결과를 먼저 모으기 위한 추가 기능이다.

| 구분 | 현재 구현 | 이후 통합할 내용 |
| --- | --- | --- |
| 메뉴 | 데이터·모델 / API·송신 / 자동화 / 드리프트 | 네 파트의 실제 결과 연결 |
| 데이터 입력 | CSV/JSON 직접 등록, 파일별 열·판정값 설정 | 운영 `predictions`, `labels`, `alerts`, `drift` 조회 |
| 모델·DAG 상태 | 등록 파일 내용 표시 | MLflow, `/model`, Airflow API 조회 |
| 저장 | 등록 원본·설정을 별도 서버 저장소에 보존 | 운영 기록과의 키·시간·집계 기준 합의 |
| 실행 | 대시보드 전용 Docker 구성 | 전체 서비스 Compose에 편입 |

## 2. 누가 설치해야 하는가

| 이용 방식 | Docker Desktop·WSL2 설치 | 접속 방법 |
| --- | --- | --- |
| 공용 대시보드에서 결과를 올리고 조회하는 팀원 | 필요 없음 | 담당자가 전달한 공용 URL을 브라우저로 열기 |
| Windows PC에서 직접 개발·실행하는 팀원 | 이 문서의 WSL2 기반 Docker Desktop 구성 사용 | 자기 PC의 `http://localhost:8501` |
| 공용 실행 PC 담당자 | Windows이면 같은 설치 절차 필요 | 한 PC에서 실행하고 팀 접속 경로 제공 |
| Linux 서버 실행 담당자 | WSL2 불필요 | Docker Engine + Compose 준비 |
| macOS 개발자 | WSL2 불필요 | 해당 OS용 Docker Desktop 설치 |

팀원마다 개발 환경을 만드는 것과 **한 서버의 데이터를 함께 보는 것**은 다르다. 각자 Compose를 실행하면 파일과 DB도 각 PC에 따로 쌓인다. 공동 자료는 반드시 같은 공용 대시보드 주소에 등록한다.

## 3. Windows 가상화 실행 환경 설치: 처음부터

이 문서는 **Docker Desktop의 WSL2 백엔드**를 팀 기준으로 사용한다. VMware·VirtualBox로 별도 Ubuntu VM을 만드는 작업은 필수가 아니다. Docker 명령은 아래 설명대로 **Windows PowerShell**에서 실행하면 된다.

### 3-1. 설치 전 확인

1. `Win + R` → `winver`로 Windows 버전·빌드를 확인한다. 현재 지원 여부는 [Docker 공식 Windows 설치 안내](https://docs.docker.com/desktop/setup/install/windows-install/)의 System requirements와 대조한다.
2. 작업 관리자 → **성능 → CPU → 가상화**가 '사용'인지 확인한다. '사용 안 함'이면 PC 제조사의 안내 또는 학원 관리자에게 확인하여 BIOS/UEFI의 Intel VT-x / AMD-V / SVM을 활성화한다. 메뉴 이름은 기종마다 다르다.
3. Docker 공식 문서의 메모리 등 하드웨어 요구사항을 확인한다. 전체 MLOps 서비스를 띄우는 경우에는 별도로 팀 PC의 실제 메모리 여유를 확인한다.
4. 다른 팀원 PC의 Docker/WSL이 이미 정상이라면 재설치하지 않고 3-4의 검증부터 한다.

### 3-2. WSL 설치 또는 업데이트

시작 메뉴에서 **PowerShell → 관리자 권한으로 실행**을 선택한다. 먼저 상태를 조회한다.

```powershell
wsl --version
wsl --status
```

WSL이 없으면 다음 명령으로 설치한다. `--no-distribution`은 별도 Ubuntu 배포판까지 설치하지 않고 WSL 실행 기반을 준비하는 옵션이다.

```powershell
wsl --install --no-distribution
```

설치가 재부팅을 요구하면 먼저 재부팅하고 PowerShell을 다시 연다. 그다음 업데이트한다.

```powershell
wsl --update
wsl --set-default-version 2
wsl --version
```

이미 WSL이 설치되어 있다면 설치 명령을 반복할 필요 없이 업데이트와 상태 확인을 한다. Docker 공식 안내상 WSL은 최소 2.1.5 이상이 필요하며 가능하면 최신 지원 버전을 사용한다. 학교 PC 정책 등으로 설치가 막히면 임의 우회하지 말고 관리자에게 요청한다.

**Docker를 쓰기 위해 사용자가 별도 Ubuntu를 설치하는 것은 필수가 아니다.** Docker Desktop은 자체 Linux 실행 환경을 사용하며 Windows 터미널에서 명령을 실행할 수 있다. 이미 Ubuntu를 사용 중이거나 팀에서 Linux 터미널 개발까지 하려는 경우에만 아래 선택 절차를 진행한다. [Docker WSL2 안내](https://docs.docker.com/desktop/features/wsl/), [Microsoft WSL 명령](https://learn.microsoft.com/en-us/windows/wsl/basic-commands)

```powershell
# 선택: Ubuntu 터미널에서도 개발하려는 경우
wsl --install -d Ubuntu
wsl --list --verbose
# Ubuntu가 VERSION 1로 표시되는 경우에만 변환
wsl --set-version Ubuntu 2
```

Ubuntu를 처음 실행하면 Linux 사용자 이름과 비밀번호를 만들라는 안내가 나온다. 비밀번호 입력 중 문자가 표시되지 않는 것은 정상이다. Ubuntu 안에 Docker Engine을 따로 중복 설치하지 않는다.

### 3-3. Docker Desktop 설치

1. [Docker Desktop 공식 다운로드](https://docs.docker.com/desktop/setup/install/windows-install/)에서 PC CPU에 맞는 Windows 설치 파일을 받는다. 일반적인 Intel/AMD PC는 x86_64다.
2. 설치 과정에 WSL2 사용 옵션이 보이면 선택한다. 약관·권한은 설치하는 팀원이 직접 확인한다.
3. 설치가 끝나면 필요한 재부팅을 마치고 시작 메뉴에서 **Docker Desktop**을 연다.
4. Settings → General에서 **Use WSL 2 based engine**을 확인한다. 이미 자동 적용된 환경에서는 이 옵션이 보이지 않을 수 있다.
5. 이 프로젝트는 Linux 컨테이너를 사용한다. Windows container mode라면 Docker 메뉴에서 **Switch to Linux containers**를 선택한다.
6. 선택 사항: Ubuntu 터미널에서도 Docker를 쓸 경우 Settings → Resources → WSL Integration에서 Ubuntu 통합을 활성화한다. Windows PowerShell에서만 작업한다면 별도 Ubuntu 통합은 필수가 아니다.
7. Docker Desktop의 엔진 시작이 완료될 때까지 기다린다.

### 3-4. 설치 검증

일반 PowerShell을 새로 열고 실행한다.

```powershell
docker --version
docker compose version
docker info
docker run --rm hello-world
```

- `docker --version`: CLI 버전이 표시된다.
- `docker compose version`: Compose 버전이 표시된다.
- `docker info`: Server 정보까지 정상 조회된다. CLI 버전만 나오는 것으로 엔진 동작을 판단하지 않는다.
- `hello-world`: 테스트 컨테이너가 성공 메시지를 출력한다. 최초 실행은 이미지 다운로드로 시간이 걸릴 수 있다.

## 4. dashboard 브랜치 받기와 실행

### 4-1. GitHub Desktop으로 받기

1. GitHub Desktop → File → Clone repository → URL에 `https://github.com/jobless-fish/mlo2_P4_connected`를 입력한다.
2. 원하는 로컬 저장 위치를 선택한다. 예를 들어 `C:\workspace\mlo2_P4_connected`를 사용할 수 있다.
3. Clone 후 **Fetch origin**을 누르고 **Current branch → dashboard**를 선택한다.
4. 이미 이 저장소의 로컬 폴더가 있으면 새로 Clone하지 않고 기존 저장소에서 Fetch origin 후 dashboard 브랜치로 전환한다. 전환 전 본인 변경사항을 확인한다.
5. Repository → Show in Explorer로 폴더를 연다. 탐색기의 주소창에 `powershell`을 입력하여 **저장소 루트**에서 터미널을 연다. `compose.dashboard.yml`이 있는 위치여야 한다.

CLI 사용자는 새로 받을 때 아래처럼 할 수 있다.

```powershell
git clone --branch dashboard https://github.com/jobless-fish/mlo2_P4_connected.git
Set-Location mlo2_P4_connected
```

### 4-2. 설정 파일 준비

저장소 루트에서 실행한다. `.env`가 이미 있으면 기존 값을 보존하고 필요한 항목만 편집한다.

```powershell
if (-not (Test-Path -LiteralPath .env)) { Copy-Item -LiteralPath .env.example -Destination .env }
notepad .env
```

- `DASHBOARD_PORT=8501`: 자기 PC의 접속 포트다. 이미 사용 중이면 8502 등으로 바꾸고 접속 주소에도 같은 포트를 쓴다.
- `DASHBOARD_BIND_ADDRESS=127.0.0.1`: 자기 PC에서 확인하는 기본 설정이다.
- `DASHBOARD_PASSWORD=`: 빈 값이면 앱 자체 비밀번호 로그인이 없다. 공용 실행 담당자는 실제 비밀번호를 지정해 별도 전달한다.
- `.env`에는 실제 값을 넣고 Git에 올리지 않는다. `.env.example`만 공유한다.

### 4-3. 기동과 접속

```powershell
docker compose -f compose.dashboard.yml config --quiet
docker compose -f compose.dashboard.yml up --build -d
docker compose -f compose.dashboard.yml ps
docker compose -f compose.dashboard.yml logs --tail 100 dashboard
```

최초 빌드는 Python 이미지와 라이브러리를 내려받는다. `ps`에서 실행 상태를 확인하고 브라우저에서 `http://localhost:8501`을 연다. 포트를 바꿨으면 그 포트를 사용한다. Docker 경로에서는 PC에 Python·Streamlit을 별도로 설치할 필요가 없다.

이 구성은 대시보드만 실행한다. Airflow·MLflow·FastAPI 등이 한꺼번에 뜬다고 기대하지 않는다. 현재 `dashboard/requirements.txt`는 대시보드 전용이며 전체 통합 시 팀의 공통 버전 기준과 맞춘다.

### 4-4. 종료·재실행·업데이트

```powershell
# 잠시 중지 / 다시 시작
docker compose -f compose.dashboard.yml stop
docker compose -f compose.dashboard.yml start

# 컨테이너 종료·제거 (기본적으로 영구 볼륨은 보존)
docker compose -f compose.dashboard.yml down

# 브랜치의 새 코드 받기: 본인 변경사항을 먼저 확인
git pull --ff-only origin dashboard
docker compose -f compose.dashboard.yml up --build -d
```

`down -v`는 업로드 파일과 DB를 담은 영구 볼륨까지 지우므로 일반 종료 명령으로 사용하지 않는다. 로컬 Python 실행이 8501을 점유하고 있으면 그 터미널에서 Ctrl+C로 종료하거나 `.env`의 포트를 바꾼다.

## 5. 전 파트 공통: 파일 등록 순서

메뉴는 **데이터·모델 / API·송신 / 자동화 / 드리프트** 네 개다. 각 메뉴에는 '등록 데이터 보기'와 '데이터 추가·설정'이 있다.

1. 담당 파트 메뉴를 고른다.
2. 파일마다 이름과 데이터 종류를 지정한다.
3. CSV 또는 JSON을 선택한다. JSON은 행 객체의 배열 형식이다.
4. 파일의 열을 블록 ID·확률·모델 버전 등 화면 항목에 연결한다. 판정/정답은 파일에서 이상·정상에 해당하는 실제 값도 지정한다.
5. '연결 확인'으로 형식을 확인하고 '서버에 등록'한다.
6. 등록 데이터 목록에서 파일을 골라 표와 해당 종류의 기본 그래프를 본다.

종류는 학습·분할 데이터, 실험 비교, 모델 이력, 예측, 지연 정답, 알림, DAG 상태, 드리프트다. 자동으로 종류를 확정하지 않는다. CSV 문자 인코딩(UTF-8/CP949)과 구분자를 선택할 수 있다.

원본 파일과 열 연결 설정을 별도 서버 저장소에 보존한다. 이름이 같은 파일도 새 등록 ID로 저장하며 기존 자료를 덮어쓰지 않는다. 여러 사용자·브라우저에서 같은 서버를 보면 등록 목록을 공유한다. 다른 사용자의 등록은 화면을 다시 실행/새로고침한 뒤 확인한다. 자동 갱신은 아직 연결하지 않았다.

### 5-1. 등록 전 파일 확인

- CSV 첫 행은 비어 있지 않고 서로 다른 열 이름이어야 한다. 기본 인코딩은 UTF-8이며 CP949 파일은 화면에서 CP949를 선택한다.
- JSON은 `[{"block_id":"blk_1","anomaly_prob":0.9,"is_anomaly":1}]`처럼 **행 객체의 배열**이다. 중첩 객체·배열은 표로 변환한다.
- 기본 상한은 파일당 20MB·100,000행이다. 현재는 원시 로그 전체보다 파트별 결과 표를 등록하는 용도다.
- 확률·F1·재현율·drift_share·비율은 **0~1**이다. 80%는 `80`이 아니라 `0.8`로 넣는다.
- 열 이름이 달라도 연결 가능하다. `score` → 이상 확률, `version` → 모델 버전처럼 지정한다. 자동 선택된 열도 의미를 확인한다.
- 필수 항목은 모두 연결한다. 없는 선택 항목은 '연결하지 않음'으로 둔다. 하나의 원본 열을 여러 의미에 중복 연결하지 않는다.
- 판정/정답/감지 여부는 `1/0`, `true/false`, `Fail/Success`, `Anomaly/Normal` 등 **파일의 실제 값**을 참/거짓 설정에 적는다.
- `day`는 원본 38.7시간을 나눈 재생 배치 번호다. 실제 달력상의 열흘 운영 결과라고 쓰지 않는다.

### 5-2. 화면에서 등록하고 확인

1. 공동 자료는 담당자가 준 **공용 URL**에서 등록한다. 개인 localhost에 올리면 공용 서버에 전달되지 않는다.
2. 본인 파트 → **데이터 추가·설정**에서 종류·이름을 선택한다. 이름에는 배치·모델 버전 등 구분 정보를 적는다.
3. 파일·인코딩·구분자를 선택하고 설명을 적는다.
4. 원본 미리보기를 보고 각 열을 연결하고 정상/이상 표현을 지정한다.
5. **연결 확인**을 눌러 변환 결과·오류를 확인한다.
6. **서버에 등록**을 누른다. 필수 항목·값 검증을 통과해야 저장된다.
7. **등록 데이터 보기**에서 이름을 골라 행 수·내용·열 설정을 확인한다.

`dashboard/examples/`는 모두 형식 확인용 **가상 데이터**다. 실제 성능·장애·실행 결과가 아니다. 예제는 개인 실행 환경에서 테스트하고 실제 팀 결과와 구분한다. 현재 UI에는 등록 삭제 기능이 없으므로 공용 서버에는 실제 전달할 자료만 등록한다.

## 6. ① 데이터·모델 담당자

1. **데이터·특징을 준비한다.** 기획서대로 분할·라벨을 확인하고 E1~E29로 학습한다. ID·Label·Type은 특징에서 제외한다.
2. **학습·평가 결과를 내보낸다.** 같은 검증 구간의 모델 이름·버전·지표를 CSV/JSON으로 준비한다. 대시보드가 대신 학습하는 것은 아니다.
3. **데이터·모델 → 모델 실험 비교**로 등록한다. 모델 이름은 필수, 버전·F1·정밀도·재현율·PR-AUC는 있는 열만 연결한다.
4. **Registry 변경 기록을 준비한다.** 버전, 승격/거부/롤백 종류, 시각, 별칭, 사유를 별도 표로 만든다.
5. **모델 승격·거부·롤백 이력**으로 등록한다. 실제 수행 결과만 넣는다. 파일 등록은 모델을 교체하지 않는다.
6. **등록 데이터 보기**에서 원본 지표·이력과 대조하고 ②③에 실제 운영 버전·판정 기준을 전달한다.

| 종류 | 필수 항목 | 선택 항목 | 예시 |
| --- | --- | --- | --- |
| 실험 비교 | model_name | model_version, f1, precision, recall, pr_auc | [experiments.csv](examples/experiments.csv) |
| 모델 이력 | model_version, action | ts, alias, reason, f1 | [model_history.csv](examples/model_history.csv) |
| 학습·분할 데이터 | block_id | day, label | 본인 분할 결과 |

학습 데이터 원본은 보존하되 현재 연결 항목 표에는 지정한 ID·일차·정답만 표시한다. 전체 학습 파일은 상한을 확인하고 먼저 작은 확인용 결과를 사용한다. 모델 바이너리·NPZ는 업로드 대상이 아니며 MLflow에서 관리한다.

## 7. ② API·송신 담당자

1. **API·송신기를 실행한다.** `/predict` 응답과 predictions에 쌓인 값을 준비한다. 요청에 정답을 섞지 않는다.
2. **판정 결과 표를 만든다.** 블록 ID·확률·판정을 포함하고 가능하면 시각·일차·모델 버전도 넣는다.
3. **API·송신 → 블록 판정 결과**로 등록한다. 확률은 0~1, 판정은 파일의 실제 정상/이상 표현에 맞춘다.
4. **정답은 별도 표로 준비한다.** 블록 ID·정답을 포함하고 가능하면 일차·도착 시각을 기록한다.
5. **지연 도착 정답**으로 등록하고 판정 파일과 블록 ID가 대응하는지 확인한다.
6. **등록 데이터 보기**에서 건수·판정 비율·그래프·표를 확인한다. 현재 선택한 파일 기준이며 실시간 API 전체 집계가 아니다.

| 종류 | 필수 항목 | 선택 항목 | 예시 |
| --- | --- | --- | --- |
| 판정 결과 | block_id, anomaly_prob, is_anomaly | ts, day, model_version | [predictions.csv](examples/predictions.csv) |
| 지연 정답 | block_id, label | day, arrived_ts | [labels.csv](examples/labels.csv) |

현재 예측·정답 파일은 자동 조인하지 않는다. 예측/실제 이상 비교는 키·중복·시간 기준 합의 후 연결한다. 정답 미도착을 정상(0)으로 채우지 않는다.

## 8. ③ 자동화 담당자

1. **본인 파트에서 DAG·알림을 실행한다.** monitor/train/drift DAG의 실제 결과를 준비한다.
2. **알림 이력을 내보낸다.** 종류·내용과 함께 시각·전송 대상을 기록한다. 웹훅 주소·SMTP 비밀번호는 파일에 넣지 않는다.
3. **자동화 → 알림 이력**으로 등록한다. 기획상 종류는 `anomaly`, `pipeline`, `rollback`, `drift`, `model`이다.
4. **DAG 실행 상태 표를 만든다.** DAG 이름·상태는 필수, 실행 ID·시각·시도 횟수·사유도 가능한 경우 넣는다.
5. **DAG 실행 상태**로 등록하고 Airflow의 실제 기록과 대조한다. 태스크 재시도 상태와 DAG 전체 실행 상태를 구분한다.
6. 시연 1분 감시·5초 간격 재시도 3회·이상 알림 4% AND 10건 이상·15%가 2주기 연속이면 롤백은 **자동화 파트에서 적용·검증**한다. 파일 등록이 이 동작을 실행하지 않는다.

| 종류 | 필수 항목 | 선택 항목 | 예시 |
| --- | --- | --- | --- |
| 알림 | kind, message | ts, sent_to | [alerts.csv](examples/alerts.csv) |
| DAG 상태 | dag_id, state | run_id, ts, try_number, reason | [dag_runs.csv](examples/dag_runs.csv) |

## 9. ④ 드리프트 담당자

1. **고정한 Evidently 환경에서 검사한다.** 학습 기준 데이터와 대상 배치의 E1~E29를 비교하고 결과·HTML 리포트를 만든다.
2. **결과 표를 만든다.** 일차와 drift_share를 넣고 감지 여부·시각도 기록한다.
3. **드리프트 → 드리프트·성능 관측**으로 등록한다. `0.276`처럼 비율을 넣고 감지 여부의 참/거짓 표현을 지정한다.
4. **지연 정답이 도착한 구간만** recall/pred_rate/true_rate를 계산해 넣는다. 미도착 값을 0으로 채우지 않는다.
5. **등록 데이터 보기**에서 원본 결과와 대조한다. 기준선 `0.25`는 수정안의 시작 설정이며 팀 환경에서 재검증한다.
6. `report_path`는 경로 문자열 표시만 한다. HTML 업로드·리포트 호스팅·링크 열기는 미구현이므로 원본 리포트는 별도로 전달한다.

| 종류 | 필수 항목 | 선택 항목 | 예시 |
| --- | --- | --- | --- |
| 드리프트·성능 | day, drift_share | ts, detected, recall, pred_rate, true_rate, report_path | [drift.csv](examples/drift.csv) |

같은 일차에 여러 검사가 있으면 임의로 합치지 않고 표로 표시한다. 데이터 분포 변화와 정답 기반 성능 저하를 구분하며 표 등록만으로 개념 드리프트를 확정하지 않는다.

## 10. ⑤ 대시보드·통합 담당자

1. **공용 실행 PC 한 대를 정한다.** 3~4절에 따라 설치·기동하고 저장 유지 여부를 확인한다. 원본 계획도 통합 시연은 노트북 한 대에서 실행하는 구성이다.
2. **팀 접속 범위를 정한다.** 기본 `127.0.0.1`은 자기 PC만 접속한다. Docker/WSL 설치만으로 집에서 접속할 주소가 생기지 않는다.
3. 같은 학원 네트워크라면 `ipconfig`로 실행 PC의 실제 IPv4 주소를 확인한다. `.env`의 `DASHBOARD_BIND_ADDRESS`를 해당 IP로 바꾸고 `DASHBOARD_PASSWORD`를 지정한다. 예를 들어 실제 IP가 `192.168.0.20`이면 팀 URL은 `http://192.168.0.20:8501`이다. 이 IP는 설명용이며 실제 주소를 전달한다.
4. `docker compose -f compose.dashboard.yml up --build -d`로 변경 설정을 적용한다.
5. Windows 방화벽·학원 네트워크 정책에서 필요한 포트와 팀 네트워크 범위가 허용되는지 확인하고 필요한 경우 관리자에게 요청한다. 방화벽 전체를 끄지 않는다. 현재 작업에서는 네트워크 설정을 변경하지 않았다.
6. 서로 다른 집에서 접속하려면 팀 VPN/터널 또는 외부 서버 배포를 따로 결정한다. 현재는 어느 방식도 공개하지 않았다.
7. 다른 팀원 PC에서 공용 URL 접속→본인 결과 등록→같은 서버 목록에 표시까지 확인한다. 현재 버전은 자동 새로고침 전이므로 새 등록은 화면을 새로고침하여 확인한다.
8. 업데이트 전 DB·원본 파일을 함께 백업하고 영구 볼륨을 보존한다. 실행 PC나 Docker가 꺼지면 팀원 접속도 중단된다.

팀원에게 전달할 문구:

```text
[대시보드 사용 안내]
공용 주소: 접속 확인을 마친 실제 URL
비밀번호: 별도 전달

본인 파트 → 데이터 추가·설정 → 종류·이름 지정
→ CSV/JSON 선택 → 열 연결·정상/이상 값 설정
→ 연결 확인 → 서버에 등록 → 등록 데이터 보기에서 확인

조회·등록만 하는 팀원은 Docker/WSL 설치가 필요 없습니다.
개인 localhost와 공용 서버의 저장소는 서로 다릅니다.
현재는 직접 파일 등록이며 자동 수집은 아직 연결 전입니다.
```

## 11. 자주 막히는 곳

| 증상 | 순서대로 확인 |
| --- | --- |
| Docker 명령을 못 찾음 | 설치 완료 → 새 PowerShell → `docker --version` |
| 엔진 / docker_engine 연결 실패 | Docker Desktop 실행 → 엔진 시작 → Linux containers → `docker info` |
| WSL·가상화 오류 | `wsl --version` → update → 재부팅 → 작업 관리자 가상화 상태 → 관리자 문의 |
| Compose 파일을 못 찾음 | 저장소 루트에서 실행하는지 `Get-Location`, `Get-ChildItem`으로 확인 |
| localhost 연결 거부 | Compose ps → logs → 설정 포트 확인 |
| 포트 사용 중 | 기존 Python 대시보드 종료 또는 `.env`의 포트 변경 |
| 다른 PC 접속 불가 | 실제 LAN IP → 같은 네트워크 → 바인딩 → 방화벽 허용 범위 → 네트워크 격리 정책 |
| 한글 깨짐 | UTF-8/CP949 선택과 실제 파일 인코딩 대조 |
| 등록 검증 오류 | 필수 값·0~1 범위·참/거짓 표현·중복 열 연결 확인 |
| 팀원 파일이 안 보임 | 같은 공용 URL인지 → 새로고침. 각자 localhost면 별도 저장소 |
| 이전 데이터가 안 보임 | 같은 PC·Compose 프로젝트·볼륨인지, `down -v` 사용 여부 확인 |

## 12. Python 직접 실행 (선택)

저장소 루트에서 실행한다.

```powershell
python -m venv .venv
.venv/Scripts/python -m pip install -r dashboard/requirements.txt
.venv/Scripts/python -m streamlit run dashboard/app.py
```

기본 저장 위치는 `storage/dashboard/`다. `catalog.sqlite3`에는 설정·파일 이름·종류·등록 시각·해시·행 수가, `uploads/`에는 원본이 저장된다. 기획서의 운영 DB `db/ops.db`와 섞지 않는다. 등록 시각은 UTC로 표시한다.

## 서버 배포용 실행 틀

Docker가 설치된 서버에서 다음 명령으로 실행할 수 있도록 구성했다.

```sh
docker compose -f compose.dashboard.yml up --build -d
```

기본 접속은 `http://localhost:8501`이다. `dashboard-data`라는 영구 볼륨을 사용하므로 컨테이너를 다시 만들어도 등록 파일과 설정이 남는다. `docker compose down -v`는 이 볼륨을 삭제하므로 보존이 필요할 때 사용하지 않는다.

외부 서버의 도메인·HTTPS·인증 프록시와 연결할 때는 서버 환경에 맞춰 접근 경로를 정한다. 기본 포트 바인딩은 호스트의 `127.0.0.1`이며 실제 외부 공개는 하지 않았다. `.env`에서 바인딩 주소와 포트를 지정할 수 있다. 공유 접속 비밀번호는 `DASHBOARD_PASSWORD`로 설정하며 미설정 시 앱 자체 로그인은 없다. 실제 값은 Git에 저장하지 않는다. 현재 공용 비밀번호는 팀 단위 접근용이며 사용자별 권한·변경 감사 기록은 미구현이다.

서버 저장 경로는 `DASHBOARD_DATA_DIR`, 파일 크기는 `DASHBOARD_MAX_UPLOAD_MB`(기본 20MB), 행 수는 `DASHBOARD_MAX_ROWS`(기본 100,000행)로 정한다. 업로드 크기를 바꿀 때 Streamlit의 `server.maxUploadSize`도 함께 맞춘다. 원시 로그 전체·모델 바이너리·ZIP·HTML 리포트 업로드는 이번 틀에서 지원하지 않는다.

## 현재 한계

- 파일 등록 시점의 결과를 보여준다. MLflow/FastAPI/Airflow/운영 SQLite의 자동 수집은 아직 연결하지 않았다.
- 모델 버전·DAG 상태는 등록된 파일의 내용이며 현재 서버의 라이브 상태로 표시하지 않는다.
- 예측과 정답 파일을 자동으로 합치거나 여러 등록 파일을 한 시계열로 합치지 않는다. 연결 키·중복 처리·시간창 합의가 먼저 필요하다.
- 드리프트 기준선 0.25는 기획 설정이며 팀 환경의 검증 완료값이 아니다.
- 이번 단계는 조회·등록용이다. 모델 승격·롤백, DAG 실행, Slack/메일 발송은 하지 않는다.

## 공식 설치 자료와 검증 상태

- [Docker Desktop Windows 설치](https://docs.docker.com/desktop/setup/install/windows-install/)
- [Docker Desktop WSL2 백엔드와 선택적 Ubuntu 통합](https://docs.docker.com/desktop/features/wsl/)
- [Microsoft WSL 설치](https://learn.microsoft.com/en-us/windows/wsl/install)
- [Microsoft WSL 기본 명령과 no-distribution 옵션](https://learn.microsoft.com/en-us/windows/wsl/basic-commands)

2026-12-10 공식 문서와 프로젝트 원본·수정안을 대조해 작성했다. 로컬 Python 환경의 저장·조회 테스트, 메뉴 전환, 파일 등록 화면은 확인했다. Compose 설정은 구문을 확인했지만 이 PC의 Docker 엔진이 실행 중이지 않아 컨테이너 이미지 빌드·기동과 다른 팀원 PC의 신규 WSL 설치·LAN 접속은 아직 실측 검증하지 않았다.
