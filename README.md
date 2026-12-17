# HDFS 로그 이상 탐지 MLOps

HDFS 블록 하나하나가 정상인지 이상인지 판정하고, 학습·배포·감시·재학습·롤백을 자동으로 돌리는 시스템이다. 데이터는 LogHub HDFS_v1(블록 575,061개, 원본 로그 약 1,100만 줄)이다.

> 지금 실제로 동작하는 것은 **블록 단위** 흐름(끝난 블록의 E1~E29 개수를 한 번에 판정)이다. **로그 단위** 흐름(원본 로그를 한 줄씩 받아 블록 진행 중에 판정)은 ① 부분만 구현됐고, ②의 `/ingest`가 생겨야 이어진다. 설계는 로그 단위 조기 탐지 파이프라인 기획안 v4를 따른다.

## 한눈에 보기: 파트와 폴더

| 파트 | 폴더 | 하는 일 |
| --- | --- | --- |
| ① 데이터·모델 | `data_prep/`, `training/` | 분할, 학습, MLflow 등록, 게이트(승격 판단), 로그 파서·규칙·로그 단위 평가 |
| ② API·송신 | `api/`, `streamer/` | FastAPI 판정 서버(`/predict`, `/reload`, `/health`), 판정·정답을 운영 DB에 기록 |
| ③ 자동화 | `dags/` | Airflow DAG: 감시·알림·롤백, 드리프트 검사, 재학습, 정리, 허브 전송 |
| ④ 드리프트 | `monitoring/` | 학습 블록 대비 분포 변화 판정, 리포트·DB 기록 |
| ⑤ 대시보드 | `dashboard/` | Streamlit 화면. 운영 DB·MLflow를 15초마다 조회 |
| 공통 | `compose*.yml`, `k8s/`, `deploy/`, `docs/`, `tests/` | 실행 구성, 쿠버네티스 시연, 설명서, 시험 |

## 데이터 흐름

```text
[원본, Git 제외 → data/]
  HDFS.log (원본 로그)        preprocessed/Event_occurrence_matrix.csv (블록별 E1~E29 개수)
  preprocessed/HDFS.log_templates.csv (템플릿 29개)   preprocessed/Event_traces.csv (블록별 이벤트 순서)
        │
        │ ① python -m data_prep.hdfs.split   (블록 단위 분할: 앞 120,000 = train, 나머지 455,061 = test)
        ▼
  data/occurrence_split/{train,test}.csv     data/traces_split/{train,test}.csv
        │
        │ train 안에서 다시 앞 96,000 = 학습, 뒤 24,000 = 검증 (training.features.time_split)
        ▼
  [블록 단위]  training.train        → 모델 → MLflow(hdfs-anomaly) challenger → 게이트 → champion
  [로그 단위]  training.log_parser   → data/parsed/train_events.parquet (줄마다 시각·블록·이벤트)
               training.rules        → data/rules/rules.json (즉시 경보 이벤트 10종)
               training.snapshot     → data/snapshots/<날짜>/prefix_train.parquet (블록의 모든 중간 시점)
               training.stream_compare / stream_train → 비교표(reports/part1/stream/), MLflow 등록
```

- 학습·검증·규칙 추출은 train에서만 한다. test는 운영 재생(송신)과 시연에만 쓴다.
- `data/`, `reports/`, `mlflow.db`, `mlruns/`, `db/`는 Git에 넣지 않는다. 각자 위 명령으로 만든다.

## 전체 시스템 흐름 (지금 동작하는 블록 단위)

```text
 송신(streamer / dags/common/replay.py)
   │  블록의 E1~E29 개수
   ▼
 ② API (FastAPI)  POST /predict ──► champion 모델 판정 ──► db/ops.db: predictions
   ▲   /reload                                              labels (정답)
   │                                                        alerts, drift, drift_items
   │ 새 champion                                                 │
 MLflow Registry ◄── challenger ── ① 학습·게이트 ◄── ③ train_dag  │
   (champion / previous)                               ▲          │
                                                       │ 드리프트  │
 ③ monitor_dag : 경보율 감시 → 알림 메일, 급증 시 previous로 롤백 ◄┤
 ④ drift_dag   : monitoring.run_drift → 분포 변화면 재학습 트리거 ◄┤
 ③ cleanup_dag / export_dag / hubpush_dag : 정리, 요약 내보내기   ◄┤
                                                                  ▼
 ⑤ 대시보드 (Streamlit) : ops.db + MLflow 15초 조회, 메뉴 4개(데이터·모델, API·송신, 자동화, 드리프트)
```

## 로그 단위로 바뀌는 부분 (진행 중)

```text
 송신기 ─(원본 로그 한 줄, seq)─► POST /ingest ─► 파싱(E1~E29) ─► block_state 갱신
                                                    │
                       즉시 경보 규칙 10종 ─► 모델(31열: E1~E29 + 로그 수 + 경과 초, 임계값 0.4)
                                                    │
 monitor_dag : 무로그·종료 규칙 (쓰기 미완료 600초 → 이상, 삭제 완료 뒤 1,800초 → 닫기) → 정답 연결 → 재학습
```

| 단계 | 상태 |
| --- | --- |
| ① 파서·규칙·중간 시점 학습·로그 단위 평가·게이트 | 완료 (`training/`, 검증 블록 F1 0.964) |
| ② `/ingest`, `raw_logs`·`block_state`·`quarantine` 표, 송신기 | 미구현 |
| ③ `initial_train` DAG, 종료 규칙 점검, 닫힌 블록 재학습 | 미구현 |
| ④ 닫힌 블록 기준 드리프트 | 미구현 (지금은 Event_traces 파일 입력) |
| ⑤ 열린 블록·경보 근거 화면 | 미구현 |

로그 단위 모델은 ②가 준비될 때까지 승격되지 않는다(`STREAM_SERVING_READY=1`일 때만 게이트 통과).

## 파트별 자세한 설명

- ①: [training/README.md](training/README.md)
- ③: [dags/README.md](dags/README.md)
- ④: [monitoring/README.md](monitoring/README.md)
- ⑤: [dashboard/README.md](dashboard/README.md)
- 통합 실행: [docs/INTEGRATION.md](docs/INTEGRATION.md), 설치: [docs/INSTALLATION.md](docs/INSTALLATION.md), 운영: [docs/OPERATIONS.md](docs/OPERATIONS.md)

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
