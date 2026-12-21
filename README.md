# HDFS 로그 이상 탐지 MLOps

HDFS 블록 하나하나가 정상인지 이상인지 판정하고, 학습·배포·감시·재학습·롤백을 자동으로 돌리는 시스템이다. 데이터는 LogHub HDFS_v1(블록 575,061개, 원본 로그 약 1,100만 줄)이다.

| 구분 | 상태 |
| --- | --- |
| **블록 단위 판정** (끝난 블록의 E1~E29 개수를 한 번에 판정) | 운영 중 |
| **로그 단위 판정** (원본 로그를 한 줄씩 받아 블록 진행 중에 판정) | ①의 추가 실험 (모델·평가 완료). 운영에는 쓰지 않음 |

## 파트와 폴더

| 파트 | 폴더 | 하는 일 | 설명서 |
| --- | --- | --- | --- |
| ① 데이터·모델 | `data_prep/` `training/` | 분할, 학습, MLflow 등록, 게이트, 로그 파서·규칙·로그 단위 평가 | [training](training/README.md) |
| ② API·송신 | `api/` `streamer/` | FastAPI 판정 서버, 판정·정답을 운영 DB에 기록 | – |
| ③ 자동화 | `dags/` | Airflow DAG: 감시·알림·롤백, 재학습, 정리, 허브 전송 | [dags](dags/README.md) |
| ④ 드리프트 | `monitoring/` | 학습 블록 대비 분포 변화 판정, 리포트·DB 기록 | [monitoring](monitoring/README.md) |
| ⑤ 대시보드 | `dashboard/` | Streamlit 화면, 운영 DB·MLflow 15초 조회 | [dashboard](dashboard/README.md) |
| 공통 | `compose*.yml` `k8s/` `deploy/` `docs/` `tests/` | 실행 구성, 쿠버네티스 시연, 설명서, 시험 | [통합 실행](docs/INTEGRATION.md) |

## 전체 시스템 흐름

![전체 시스템 흐름](docs/images/system_flow.svg)

1. 송신이 test 블록의 E1~E29 개수를 판정 API에 보낸다.
2. API가 champion 모델로 판정해 운영 DB(`db/ops.db`)의 `predictions`에 기록한다.
3. `monitor_dag`가 경보율을 감시해 알림 메일을 보내고, 급증하면 previous 모델로 롤백한다.
4. `drift_dag`가 분포 변화를 찾으면 `train_dag`가 재학습한다(배치 단위 재학습 데이터 연결은 진행 중). 게이트를 통과한 모델만 champion이 되어 API에 다시 올라간다.
5. 대시보드가 운영 DB와 MLflow를 15초마다 조회해 보여 준다.

## 데이터 흐름

![데이터 흐름](docs/images/data_flow.svg)

- 블록 단위로 앞 120,000블록이 train, 나머지 455,061블록이 test다. train 안에서 앞 96,000이 학습, 뒤 24,000이 검증이다.
- 학습·검증·규칙 추출은 train에서만 한다. test는 운영 재생과 시연에만 쓴다.
- `data/`, `reports/`, `mlflow.db`, `mlruns/`, `db/`는 Git에 넣지 않는다. 원본을 `data/`에 두고 각자 명령으로 만든다([training/README.md](training/README.md)).

## 로그 단위 흐름 (추가 실험)

운영은 블록 단위로 한다. 아래는 ①이 학습과 평가까지 마친 로그 단위 실험이고, 그림의 ② 수신 단계는 구현하지 않았다.

![로그 단위 흐름](docs/images/stream_flow.svg)

- 판정 순서는 즉시 경보 규칙(이상 전용 이벤트 10종) → 모델(31열, 임계값 0.4) → 주기 점검의 종료·무로그 규칙이다.
- ① 검증 블록 24,000개 기준 블록 F1 0.964, 정상 1,000개당 오경보 4.1건이다.
- 로그 단위 모델은 게이트가 승격을 막아 운영 champion이 되지 않는다(`STREAM_SERVING_READY=1`을 켜지 않는 한).

## 설치·운영 문서

[설치](docs/INSTALLATION.md) · [데이터 형식](docs/DATA_FORMATS.md) · [운영](docs/OPERATIONS.md) · [통합 실행](docs/INTEGRATION.md)

그림은 `docs/images/*.svg`다.

---

# 파트별 데이터 대시보드

공용 운영 DB와 MLflow를 직접 조회하는 Streamlit 대시보드다. 파트별 결과 파일 등록은 보조 기능으로 유지한다.

이 브랜치는 통합 Compose, 대시보드의 설치·실행·실시간 조회·파일 등록 기능을 관리한다.

## 메뉴

| 메뉴 | 등록하는 데이터 |
| --- | --- |
| 데이터·모델 | 학습·분할 데이터, 모델 실험 지표, 모델 변경 이력 |
| API·송신 | 판정 결과, 정답 |
| 자동화 | 알림 이력, DAG 실행 상태 |
| 드리프트 | 분포 변화와 성능 관측 결과 |

## 이용 방법 선택

- **공용 화면에 자료를 올리거나 조회:** 실행 담당자가 전달한 URL을 연다. Docker·WSL 설치가 필요 없다.
- **내 Windows PC에서 직접 실행:** [가상화 환경 설치](docs/INSTALLATION.md)를 따라 WSL2 기반 Docker Desktop을 준비한다.
- **파일 등록:** [대시보드 사용 설명서](dashboard/README.md)의 공통 절차와 본인 메뉴를 확인한다.
- **공용 실행·유지 관리:** [운영 설명서](docs/OPERATIONS.md)를 확인한다.
- **열과 값 확인:** [데이터 형식 안내](docs/DATA_FORMATS.md)를 확인한다.

## 통합 실행 (팀장 결정 반영)

기본 화면은 운영 DB와 MLflow를 15초마다 직접 조회한다. 네 메뉴(데이터·모델, API·송신, 자동화, 드리프트)를 유지하며 CSV/JSON 등록은 보조 기능이다.

실시간 그래프·혼동행렬·특징 중요도·Evidently 리포트 보기는 [사용 설명서](dashboard/README.md#9-실시간-그래프와-평가-자료), 같은 네트워크 팀 접속은 [공동 접속 안내](dashboard/README.md#10-팀원-공동-접속)를 따른다. 실제 HDFS 검증 결과와 남은 제약은 [시각화 검증 보고](docs/VISUALIZATION_REVIEW.md)에 구분했다.

[통합 실행 README](docs/INTEGRATION.md)에 브랜치별 원본을 수정하지 않고 실행 사본을 준비하는 방법, `docker compose up --build -d`, Airflow 선택 실행, 검증 범위와 팀 공유 안내문을 정리했다. main 병합 전에는 이 절차로 `api/`, `training/`, `dags/`, `compose.airflow.yml`을 준비해야 한다.

## 대시보드만 실행 (등록 파일 조회용)

저장소 루트에서 PowerShell로 실행한다.

```powershell
if (-not (Test-Path -LiteralPath .env)) { Copy-Item -LiteralPath .env.example -Destination .env }
docker compose -f compose.dashboard.yml up --build -d
docker compose -f compose.dashboard.yml ps
```

기본 접속 주소는 `http://localhost:8501`이다. 현재 접속 포트가 사용 중이면 `.env`의 `DASHBOARD_PORT`를 변경한다.

실행 후 **[파일을 직접 올려 반영 확인하기](dashboard/README.md#21-처음-실행한-뒤-파일을-직접-올려-확인하기)**를 따라 판정 CSV를 등록한다. 등록 2건·이상 1건·50%와 표·그래프가 표시되는지 확인한다. 파일은 미리 등록되어 있지 않으며 사용자가 화면에서 직접 선택해 올린다.

## 저장과 기능 범위

원본 파일과 이름·종류·열 연결 설정은 서버에 저장된다. Docker 실행에서는 영구 볼륨을 사용한다. 각자 다른 PC에서 실행하면 자료도 서로 다른 저장소에 쌓인다. 공동 자료는 같은 공용 URL에 등록한다.

통합 실행에서는 운영 DB·MLflow 직접 조회를 제공하고, 보조 기능으로 CSV/JSON 등록·검증·조회와 일부 기본 그래프를 제공한다. 다른 서비스의 자동 수집, 파일 간 자동 조인, 모델 변경, DAG 실행, 알림 발송, 사용자별 권한은 제공하지 않는다. 등록 파일 조회는 파일 내용만 표시한다. 실시간 조회는 연결된 운영 DB·MLflow·설정된 Airflow API의 응답을 표시하며, 연결 실패와 기록 없음은 구분한다.

## 폴더

```text
dashboard/                 화면, 데이터 종류, 파싱·저장 코드
dashboard/examples/        등록 형식 확인용 가상 CSV
docs/                      설치·데이터 형식·운영 설명서
tests/                     저장·검증 테스트
compose.dashboard.yml      대시보드 실행 구성
.env.example               공유 가능한 설정 예시
```

개발 환경 저장 테스트:

```powershell
python -m unittest discover -s tests -p test_dashboard_storage.py -v
```
