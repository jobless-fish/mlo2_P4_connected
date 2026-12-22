# HDFS 로그 이상 탐지 MLOps

HDFS 로그를 블록 단위로 읽어 이상을 찾고, 로그의 성격이 달라지면 모델을 스스로 다시 학습해 교체하는 시스템입니다.

| 항목 | 내용 |
| --- | --- |
| 데이터 | LogHub HDFS_v1, 575,061블록 (로그 약 1,100만 줄) |
| 입력 | 블록마다 이벤트 29종(E1~E29)이 나온 횟수 |
| 모델 | Logistic Regression, Random Forest, XGBoost, Isolation Forest 비교 |
| 판정 | 이상 확률이 0.4 이상이면 이상 |
| 사용 기술 | FastAPI, Airflow, MLflow, Evidently, Streamlit, Docker |

## 시스템 구조

![전체 시스템 구조](docs/images/system_flow.svg)

1. **판정:** 송신기가 블록을 보내면 API가 운영 모델로 정상·이상을 판정해 저장합니다.
2. **알림:** 이상이 10건 이상이면서 비율이 4% 이상이면 알림을 보냅니다.
3. **롤백:** 이상 비율이 15% 이상인 상태가 2번 연속되면 직전 모델로 되돌립니다.
4. **드리프트 검사:** 배치가 다 들어오면 학습 때 로그와 비교합니다.
5. **재학습:** 드리프트가 감지되면 새 모델을 학습하고, 심사를 통과한 모델만 운영 모델로 교체합니다.

## 데이터

![데이터 흐름](docs/images/data_flow.svg)

시간 순서대로 나눠, 앞부분으로 학습하고 나머지는 운영 중에 들어오는 데이터처럼 차례로 보냅니다.

| 구간 | 블록 | 용도 |
| --- | ---: | --- |
| 학습 | 96,000 | 최초 모델 학습 |
| 검증 | 24,000 | 모델 비교와 선택 |
| 배치 1~3 | 120,000씩 | 운영 데이터 |
| 배치 4 | 95,061 | 운영 데이터 |

## 모델 선택과 재학습

![재학습에 쓰는 데이터와 순서](docs/images/retrain_flow.svg)

- **모델 선택:** 비용(놓친 이상 × 10 + 오경보)이 가장 낮은 모델을 고릅니다. Isolation Forest는 비교에만 쓰고 운영에는 쓰지 않습니다. ([비교 결과](training/README.md#최초-모델-고르기))
- **드리프트 기준:** 쓰기 멈춤, 복제·여분 삭제, 삭제 오류, 삭제 뒤 저장 중 2개 이상이 기준을 넘으면 드리프트입니다.
- **교체 기준:** 정답이 있는 심사 데이터에서 기존 모델과 비교해, F1이 같거나 높고 오경보 기준을 지킨 모델만 교체합니다.

## 실행 결과

로컬 시연 환경에서 배치 1~4를 모두 보내고 드리프트 검사, 재학습, 모델 교체까지 자동으로 실행한 결과입니다.

| 배치 | 잡은 이상 | 오경보 | 놓친 이상 | F1 | 드리프트 | 결과 |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| 1 | 3,340 | 630 | 0 | 0.914 | 감지 (3/4) | Random Forest로 교체 (심사 F1 0.812 → 0.993) |
| 2 | 2,301 | 1,154 | 4 | 0.799 | 없음 (1/4) | 모델 유지 |
| 3 | 4,109 | 128 | 15 | 0.983 | 감지 (2/4) | 새 모델 거부 (심사 F1 0.863, 기존 0.972) |
| 4 | 1,141 | 362 | 70 | 0.841 | 없음 (1/4) | 모델 유지 |
| **전체** | **10,891** | **2,274** | **89** | **0.902** | | **재현율 0.992, 정밀도 0.827** |

- 최초 모델은 Logistic Regression이고, 위 실행의 재학습에서는 Logistic Regression과 Random Forest를 비교했습니다.
- 일부러 넣은 나쁜 모델은 66초 뒤 직전 모델로 자동 롤백됐습니다.
- 재학습에는 기존 모델의 판정을 정답처럼 쓰므로, 기존 모델의 실수를 새 모델이 따라 배울 수 있습니다. 그래서 교체 여부는 실제 정답으로 심사합니다.

## 대시보드

| 탭 | 내용 |
| --- | --- |
| 시연 | 배치별 진행 단계, 들어오는 로그, 모델 교체와 롤백 (시연 서버 연결 시) |
| 누적 | 전체 판정 수, 정밀도·재현율·F1, 혼동행렬 |
| 모델 | 버전별 성능과 심사 결과 |
| 자동화 | Airflow 실행 흐름, 재학습 기록, 알림 |
| 드리프트 | 패턴별 변화와 배치별 추이 |
| API·송신 | API 상태, 배치 송신 결과, 격리 기록 |

## 실행 방법

Python 3.11과 Docker Desktop이 필요합니다. 원본 파일은 `data/preprocessed/`에 두고, 저장소 루트의 PowerShell에서 실행합니다. 가상환경 만드는 법은 [training 설명서](training/README.md)에 있습니다.

**1. 데이터 준비**

```powershell
.venv\Scripts\python -m pip install -r monitoring\requirements.txt -r training\requirements-extra.txt
.venv\Scripts\python -m data_prep.hdfs.split
.venv\Scripts\python -m data_prep.hdfs.split --raw data\preprocessed\Event_traces.csv --out data\traces_split
.venv\Scripts\python -m monitoring.batches
```

**2. MLflow, API, 대시보드 실행**

```powershell
docker compose up --build -d
```

**3. 최초 모델과 드리프트 기준 만들기** (모델 버전이 1이 아니면 `1`을 그 번호로 바꿉니다)

```powershell
$env:MLFLOW_TRACKING_URI = "http://localhost:5000"
.venv\Scripts\python -m training.compare --promote
.venv\Scripts\python -m monitoring.baseline --model-version 1 --out reports\baseline_v1 --mlflow
.venv\Scripts\python -c "from monitoring import record; record.log_initial(1)"
Invoke-RestMethod -Method Post http://localhost:8000/reload
```

**4. Airflow 실행** (`.env`에 `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_DB_PASSWORD`, `EVIDENTLY_VERSION=0.7.23`을 넣고, 실행한 뒤 화면에서 `monitor_dag`, `drift_dag`, `train_dag`를 켭니다)

```powershell
docker compose --profile automation up --build -d
```

**5. 배치 보내기**

```powershell
.venv\Scripts\python streamer\send.py --batch 1
```

| 화면 | 주소 |
| --- | --- |
| 대시보드 | http://localhost:8501 |
| API 문서 | http://localhost:8000/docs |
| MLflow | http://localhost:5000 |
| Airflow | http://localhost:8080 |
| 알림 메일함 | http://localhost:8025 |

## 담당과 폴더

| 파트 | 담당 | 폴더 |
| --- | --- | --- |
| 데이터·모델 | 유성원 | [training](training/README.md), `data_prep/` |
| API·송신 | 박준범 | [api](api/README.md), `streamer/` |
| 자동화 | 이어진 | [dags](dags/README.md) |
| 드리프트 | 홍석환 | [monitoring](monitoring/README.md) |
| 대시보드 | 류지예 | [dashboard](dashboard/README.md) |

문서: [설치](docs/INSTALLATION.md) · [데이터 형식](docs/DATA_FORMATS.md) · [운영](docs/OPERATIONS.md)
