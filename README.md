# 파트별 데이터 대시보드

각 파트의 결과 파일을 등록하고, 열의 의미를 지정해 같은 서버에서 조회하는 Streamlit 대시보드다.

이 브랜치는 대시보드의 설치·실행·데이터 등록·조회 기능을 관리한다.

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

## 설치 완료 후 빠른 실행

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

현재 CSV/JSON 등록·검증·조회와 일부 기본 그래프를 제공한다. 다른 서비스의 자동 수집, 파일 간 자동 조인, 모델 변경, DAG 실행, 알림 발송, 사용자별 권한은 제공하지 않는다. 등록한 데이터의 상태를 보여주며 외부 서비스의 현재 상태를 직접 확인하지 않는다.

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
