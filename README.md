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
