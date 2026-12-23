# HDFS 로그 이상 탐지 MLOps

HDFS 로그를 블록 단위로 읽어 정상인지 이상인지 판정하는 시스템입니다. 데이터의 성격이 달라지면(드리프트) 이를 감지해 모델을 다시 학습하고, 새 모델이 더 나쁘지 않을 때만 교체합니다.

- **데이터:** LogHub HDFS_v1, 블록 575,061개 (원본 로그 약 1,100만 줄)
- **판정 단위:** 블록 1개 = 데이터 한 줄. 블록에서 일어난 이벤트 29종(E1~E29)의 횟수로 판정합니다.
- **모델:** 4종을 비교해 가장 좋은 것을 고릅니다. 지금 데이터에서는 Logistic Regression이 뽑힙니다. 이상 확률이 0.4 이상이면 이상으로 판정합니다.

## 전체 시스템

![전체 시스템 구조](docs/images/system_flow.svg)

| 번호 | 하는 일 |
| --- | --- |
| 1 | 송신기가 배치 파일을 읽어 이벤트 횟수로 바꾸고, 1,000블록씩 API로 보냅니다. |
| 2 | API가 운영 모델(champion)로 블록마다 정상·이상을 판정합니다. |
| 3 | 판정은 `predictions`에 저장합니다. 정답은 판정이 끝난 뒤 송신기가 `labels`에 넣습니다. |
| 4 | 이상 비율이 4% 이상이고 이상 블록이 10개 이상이면 알림을 보냅니다. 비율이 15% 이상인 상태가 2번 연속되면 직전 모델로 되돌립니다. |
| 5 | 배치 하나가 다 들어오면 학습 데이터와 비교합니다. 주요 항목 4개 중 2개 이상이 기준을 넘으면 드리프트입니다. |
| 6 | 드리프트가 감지되면 새 모델을 학습하고 기존 모델과 비교합니다. |
| 7 | 심사를 통과한 모델만 champion이 되고, API가 새 모델을 불러옵니다. |
| 8 | 대시보드가 운영 DB와 MLflow를 15초마다 조회해 보여 줍니다. |

## 데이터 흐름

![데이터 흐름](docs/images/data_flow.svg)

전체 블록을 시간 순서대로 나눕니다. 앞쪽 120,000블록은 최초 모델을 만드는 데 쓰고, 나머지는 운영 중에 새로 들어오는 데이터처럼 배치 1부터 4까지 차례로 보냅니다.

| 단계 | 파일 또는 표 | 내용 |
| --- | --- | --- |
| 원본 | `data/preprocessed/` | 블록별 이벤트 순서와 이벤트 횟수 |
| 나누기 | `data/occurrence_split/`, `data/traces_split/` | train 120,000 / test 455,061블록 |
| 배치 | `data/batches/batch_NN.csv` | 블록 ID와 이벤트 순서 (정답 없음) |
| 정답 | `data/batches/batch_NN_truth.csv` | 블록 ID와 정답 (따로 보관) |
| 판정 | `db/ops.db`의 `predictions`, `labels` | 모델 판정과 나중에 들어온 정답 |
| 재학습 | `data/retrain/batch_NN/` | 학습용 `learn.csv`, 심사용 `val.csv` |

## 드리프트와 재학습

![드리프트 검사](docs/images/drift_flow.svg)

- **비교 대상:** 새로 들어온 배치와 champion이 학습한 데이터를 비교합니다. 정답 없이 이벤트 순서만 봅니다. 확정 패턴 이벤트(10종)가 있는 블록은 양쪽에서 빼고 비교합니다.
- **비교 항목:** 쓰기 멈춤, 복제·여분 삭제, 삭제 오류, 삭제 뒤 저장. 각 항목에 드는 블록의 비율이 얼마나 달라졌는지를 거리(Jensen-Shannon)로 잽니다.
- **기준:** 항목마다 학습 데이터와 심사용 데이터(val)의 거리를 기준으로 씁니다. 0.01보다 작으면 0.01입니다. 고정값이 아니라 모델을 새로 학습할 때마다 다시 계산합니다.
- **판정:** 4개 중 2개 이상이 기준을 넘으면 드리프트입니다. 새 모델이 champion이 되면 비교하는 학습 데이터와 기준도 그 모델의 것으로 함께 바뀝니다.

왜 이렇게 정했는지는 [monitoring 설명서의 결정과 근거](monitoring/README.md#결정과-근거)에 있습니다.

![재학습에 쓰는 데이터와 순서](docs/images/retrain_flow.svg)

- **최초 모델:** Logistic Regression, Random Forest, XGBoost, Isolation Forest를 train의 앞 96,000블록으로 학습하고 뒤 24,000블록으로 비교합니다. Isolation Forest를 뺀 세 종류 중 비용(놓친 이상 × 10 + 오경보)이 가장 낮은 모델이 champion이 됩니다([비교 결과](training/README.md#최초-모델-고르기)). `learn.csv`와 `val.csv`는 재학습할 때만 씁니다.
- **재학습 모델:** 같은 4종을 재학습 데이터로 다시 비교해 비용이 가장 낮은 모델을 고르고, 그 모델을 기존 champion과 비교합니다.
- **정답이 늦을 때:** 심사용 정답이 다 들어올 때까지 기다립니다. 24시간이 지나도 부족하면 재학습을 건너뛰고 기존 모델을 유지합니다.

## 현재 상태 (2026-12-22)

로컬 PC의 시연 환경에서 배치 1~4의 455,061블록을 모두 보내고, Airflow로 드리프트 검사부터 재학습, 모델 교체까지 이어서 돌린 결과입니다. 최초 모델은 4종 비교에서 뽑힌 Logistic Regression입니다.

| 배치 | 블록 | 맞게 잡은 이상 | 오경보 | 놓친 이상 | F1 | 드리프트 (넘은 항목) | 결과 |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 1 | 120,000 | 3,340 | 630 | 0 | 0.914 | 감지 (3/4) | 재학습한 Random Forest로 교체 (심사 F1 0.812 → 0.993) |
| 2 | 120,000 | 2,301 | 1,154 | 4 | 0.799 | 없음 (1/4) | 모델 유지 |
| 3 | 120,000 | 4,109 | 128 | 15 | 0.983 | 감지 (2/4) | 재학습했지만 기존 모델이 더 좋아 새 모델 거부 (심사 F1 0.972, 새 모델 0.863) |
| 4 | 95,061 | 1,141 | 362 | 70 | 0.841 | 없음 (1/4) | 모델 유지 |

배치 1은 최초 모델이, 배치 2부터는 배치 1에서 재학습한 모델이 판정했습니다.

이 표는 재학습 때 모델 2종(Logistic Regression, Random Forest)만 비교하던 때의 결과입니다. 4종 비교로 바꾼 뒤 재학습과 심사만 다시 돌리면 배치 3에서 XGBoost가 뽑혀 통과합니다(심사 F1 0.974, 기존 모델 0.972). 전체 흐름은 API와 Airflow에 `xgboost-cpu`를 설치한 뒤 다시 돌릴 예정입니다.

- **자동 롤백:** 모든 블록을 이상으로 판정하는 나쁜 모델을 일부러 넣었더니, **중앙값 42.2초**(10회, 32.1~60.1초) 만에 직전 모델로 되돌아갔습니다. 나쁜 모델이 API(`/model`)에 처음 보인 때부터 직전 버전으로 돌아온 것이 처음 보인 때까지 잰 시간입니다 (시연 설정, 감시 30초). 감시 주기가 두 번 이어져야 롤백하므로 나쁜 모델이 들어온 시점에 따라 달라집니다 ([회차별 기록](docs/evidence/slack-live-20261223/README.md)).
- **알림 도착:** 서버에서 보낸 `[이상]`과 `[롤백]` 알림이 실제 Slack에 도착했습니다 (시연 설정: 30초마다 감시, 최근 30초 판정).

  | 받은 곳 | 받은 알림 | 보낸 뒤 응답까지 | 기록 |
  | --- | --- | --- | --- |
  | **실제 Slack** | 10회 시연에서 보낸 40건 모두 (`[이상]` 10, `[강제 투입]` 10, `[롤백]` 20), 12/23 09:42~10:08 | 중앙값 256ms (225~409ms) | [서버 시연 10회](docs/evidence/slack-live-20261223/README.md) |
  | 로컬 수신기 (Slack·메일 대역) | 알림 10건을 채널별로 17번 보내 모두 받음, 12/22 전체 흐름 | 최대 6ms | [전체 흐름](docs/evidence/fullrun-local-20261222/README.md) |
  | 실제 메일함 | 확인하지 않음 | - | - |

  평소 운영은 5분마다 감시하므로 알림까지 더 걸립니다.

남은 일:

- **서버 실행:** 위 결과는 로컬 PC에서 돌린 것입니다. 프로젝트용 서버에서는 아직 전체 흐름을 돌리지 않았습니다.

알려진 한계:

- **재학습 정답:** 재학습할 때 기존 모델의 판정을 정답처럼 씁니다. 기존 모델이 틀리게 판정한 블록은 새 모델도 틀린 답으로 배웁니다. 12월 21일 시험에서 최초 모델(당시 Random Forest)을 계속 쓴 채 배치 3에서 재학습했을 때는 이 때문에 F1이 0.279에서 오르지 않았습니다. 교체 여부는 실제 정답으로 심사하므로, 기존 모델보다 나빠진 모델은 거부됩니다.
- **배치별 차이:** 배치 2는 오경보가 많고(1,154개), 배치 4는 놓친 이상이 가장 많습니다(70개). 둘 다 드리프트로 감지되지 않아 재학습하지 않았습니다.

## 실행 순서

Python 3.11과 Docker Desktop이 필요합니다. 원본 파일은 `data/preprocessed/`에 두고, 저장소 루트의 PowerShell에서 실행합니다. 가상환경은 [training 설명서](training/README.md)를 따라 만듭니다.

**1. 데이터 준비**

```powershell
.venv\Scripts\python -m pip install -r monitoring\requirements.txt -r training\requirements-extra.txt
.venv\Scripts\python -m data_prep.hdfs.split
.venv\Scripts\python -m data_prep.hdfs.split --raw data\preprocessed\Event_traces.csv --out data\traces_split
.venv\Scripts\python -m monitoring.batches
```

**2. 서비스 실행** (MLflow, API, 대시보드)

```powershell
docker compose up --build -d
```

배치 구조로 바꾸기 전에 만든 `db/ops.db`가 있으면 API가 안내를 내고 켜지지 않습니다. [운영 설명서](docs/OPERATIONS.md)의 "옛 일차 DB 가 있을 때"를 따라 옮긴 뒤 켭니다.

**3. 최초 모델과 드리프트 기준 만들기.** 모델 버전이 1이 아니면 `1`을 그 번호로 바꿉니다.

```powershell
$env:MLFLOW_TRACKING_URI = "http://localhost:5000"
.venv\Scripts\python -m training.compare --promote
.venv\Scripts\python -m monitoring.baseline --model-version 1 --out reports\baseline_v1 --mlflow
.venv\Scripts\python -c "from monitoring import record; record.log_initial(1)"
Invoke-RestMethod -Method Post http://localhost:8000/reload
```

**4. 자동화 실행.** 먼저 `.env`에 `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_DB_PASSWORD`, `EVIDENTLY_VERSION=0.7.23`을 넣습니다. 실행한 뒤 Airflow 화면에서 `monitor_dag`, `drift_dag`, `train_dag`를 켭니다.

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
| 알림 메일함 (MailHog) | http://localhost:8025 |

`data/`, `db/`, `reports/`, `mlflow.db`, `mlruns/`, `.env`는 Git에 올리지 않습니다.

## 파트와 폴더

| 파트 | 담당 | 폴더 | 하는 일 |
| --- | --- | --- | --- |
| ① 데이터·모델 | 유성원 | [training](training/README.md), `data_prep/` | 데이터 나누기, 학습, 심사, 승격·롤백 |
| ② API·송신 | 박준범 | [api](api/README.md), `streamer/` | 배치 송신, 판정, 정답 저장 |
| ③ 자동화 | 이어진 | [dags](dags/README.md) | 감시, 알림, 드리프트 검사·재학습 실행 |
| ④ 드리프트 | 홍석환 | [monitoring](monitoring/README.md) | 배치 나누기, 드리프트 판정, 재학습 데이터 |
| ⑤ 대시보드 | 류지예 | [dashboard](dashboard/README.md) | 화면, 통합 실행 구성 |

자세한 설명: [설치](docs/INSTALLATION.md) · [통합 실행](docs/INTEGRATION.md) · [데이터 형식](docs/DATA_FORMATS.md) · [운영](docs/OPERATIONS.md)

<details>
<summary>추가 실험: 로그 단위 판정 (운영에는 쓰지 않음)</summary>

블록이 끝나기 전에 로그 한 줄마다 판정하는 ①의 실험입니다. 학습과 평가까지 마쳤고, 그림의 ② 수신 단계는 구현하지 않았습니다. 검증 블록 24,000개에서 블록 F1은 0.964, 정상 블록 1,000개당 잘못된 경보는 4.1건입니다. 자세한 내용은 [training 설명서](training/README.md)에 있습니다.

![로그 단위 흐름](docs/images/stream_flow.svg)

</details>

---

# 파트별 데이터 대시보드

공용 운영 DB와 MLflow를 직접 조회하는 Streamlit 대시보드다. 파트별 결과 파일 등록은 보조 기능으로 유지한다.

이 브랜치는 통합 Compose, 대시보드의 설치·실행·실시간 조회·파일 등록 기능을 관리한다.

## 화면 구성

브라우저 창 높이에 맞춰 한 화면에 들어오게 배치하고(넘치면 숨기지 않고 스크롤), 상단 탭으로 전환한다.

| 탭 | 내용 |
| --- | --- |
| 실시간 | 최근 N분 처리량·이상 판정률·알림·유입 상태 |
| 누적 | 표 전체 누적 판정, 날짜·일차별 추이, 정답 기준 정밀도·재현율·F1 |
| 모델 | MLflow 버전별 성능과 평가 자료 |
| 자동화 | Airflow DAG 실행 흐름과 알림 |
| 드리프트 | 드리프트 열 비율 추이·검사 기록·Evidently 리포트 |
| 등록 파일 | 파트별 결과 파일 등록·조회(데이터·모델, API·송신, 자동화, 드리프트) |

## 이용 방법 선택

- **공용 화면에 자료를 올리거나 조회:** 실행 담당자가 전달한 URL을 연다. Docker·WSL 설치가 필요 없다.
- **내 Windows PC에서 직접 실행:** [가상화 환경 설치](docs/INSTALLATION.md)를 따라 WSL2 기반 Docker Desktop을 준비한다.
- **파일 등록:** [대시보드 사용 설명서](dashboard/README.md)의 공통 절차와 본인 파트를 확인한다.
- **공용 실행·유지 관리:** [운영 설명서](docs/OPERATIONS.md)를 확인한다.
- **열과 값 확인:** [데이터 형식 안내](docs/DATA_FORMATS.md)를 확인한다.

## 통합 실행 (팀장 결정 반영)

기본 화면은 운영 DB와 MLflow를 직접 조회한다(실시간·누적·자동화 탭은 15초마다 갱신). CSV/JSON 등록은 등록 파일 탭의 보조 기능이다.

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
