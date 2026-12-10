# ① 데이터·모델 (담당: 유성원)

HDFS 블록 이벤트 데이터를 시간순으로 나누고, 모델을 학습해 MLflow 에 기록한 뒤,
검증 게이트를 거쳐 운영 모델(champion)로 올리고, 문제가 생기면 이전 버전으로 롤백합니다.
기준 문서: [팀 공통 명세서](../docs/spec/팀_공통_명세서.pdf) 4·5·6장.

## 상태 (2026-12-10)

| 항목 | 상태 | 근거 |
| --- | --- | --- |
| 시간순 분할 (`data_prep/split.py`) | 구현·검증 | train 345,036행(이상 3.23%), day 1~10 각 23,002~23,003행 — 명세서 4-2 와 일치 |
| 학습·MLflow 기록·등록 (`training/train.py`) | 구현·검증 | LR F1 0.753, RF F1 0.973 (검증 구간, threshold 0.5) |
| 게이트·승격·거부·롤백·나쁜 모델 (`training/registry.py`) | 구현·검증 | `python -m training.demo --reset` 6단계 통과 |
| ③ 계약 (명세서 6-1) | 구현·검증 | `tests/test_part1_contract.py` — 반환 타입·별칭 이동·지표 이름 |
| 대시보드 내보내기 (`training/export.py`) | 구현·검증 | `reports/part1/experiments.csv`, `model_history.csv` |
| HTTP MLflow 서버 + ② API `/reload` | 검증 (로컬) | 13장 명령으로 띄운 서버에 데모 6단계 통과, ② fde1433 을 붙여 나쁜 모델 투입·롤백 때 `/reload` 버전 = champion. 통합 compose 에서는 미검증 |
| 시연용 나쁜 모델 경보율 | ⚠ 문제 | 기본(정답 섞기)은 날마다 경보율 1~99% 로 들쭉날쭉 → 아래 "나쁜 모델 점검" |
| ③ 실제 DAG 와 연결 | 미검증 | ③ 은 가짜 ① 로 시험함. 통합 때 `dags/common/jobs.py train`, `bad-model` 로 확인 |
| Python 3.11 | 검증 | 3.11.18 가상환경에서 계약 시험·데모 통과 |

## 파일

| 파일 | 하는 일 |
| --- | --- |
| `training/config.py` | 경로·열 이름·모델 이름·별칭·태그·기준값 (상수는 여기서만) |
| `training/features.py` | `FEATURES`(E1~E29), `to_xy`, `assert_no_leakage`, `time_split` |
| `training/train.py` | `run(model_type) -> str` (계약), `train_and_register() -> dict` (자세한 결과) |
| `training/registry.py` | `gate`, `promote`, `reject`, `rollback`, `make_bad_model`, `load_champion` (계약) + `gate_detail`, `status` |
| `training/export.py` | 대시보드 등록용 CSV |
| `training/demo.py` | 전체 시나리오 확인 |
| `data_prep/split.py` | 원본 → `data/train.csv`, `data/day_01~10.csv`, `data/analysis/anomaly_type.csv` |
| `tests/test_part1_contract.py` | 합성 데이터 + 임시 MLflow 로 계약 시험 (원본 데이터 불필요) |
| `training/requirements.txt`, `requirements.lock.txt` | 버전 고정 (scikit-learn 1.9.1, pandas 2.3.3, mlflow 3.18.1) |

## 설치 (Windows PowerShell, 저장소 루트)

팀 기준은 **Python 3.11** 입니다 (API·대시보드 `python:3.11-slim`, Airflow `2.10.5-python3.11` 과 같음).

```powershell
py -3.11 -m venv .venv            # 팀 기준 Python 3.11 (없으면: uv python install 3.11 → uv venv --python 3.11 .venv)
.venv\Scripts\python -m pip install --upgrade pip
.venv\Scripts\python -m pip install -r training\requirements.txt
```
`Activate.ps1` 실행이 막히면 활성화하지 말고 `.venv\Scripts\python` 을 직접 부르면 됩니다.

## 실행 (저장소 루트)

```powershell
# 1) 분할 — 원본 경로를 주거나 data\raw\Event_occurrence_matrix.csv 에 둔다
.venv\Scripts\python -m data_prep.split --raw "<HDFS_v1 폴더>\preprocessed\Event_occurrence_matrix.csv"

# 2) 학습·승격 (팀 공용 MLflow 서버를 쓰면 먼저 $env:MLFLOW_TRACKING_URI="http://localhost:5000")
.venv\Scripts\python -m training.train --model logreg --promote
.venv\Scripts\python -m training.train --model random_forest --promote

# 3) 상태·롤백·시연용 나쁜 모델
.venv\Scripts\python -m training.registry status
.venv\Scripts\python -m training.registry rollback
.venv\Scripts\python -m training.registry bad-model

# 전체 확인 (로컬 SQLite 레지스트리를 비우고 처음부터, 약 1~2분)
.venv\Scripts\python -m training.demo --reset

# 대시보드용 CSV
.venv\Scripts\python -m training.export

# 계약 시험
.venv\Scripts\python -m unittest tests.test_part1_contract -v
```

`MLFLOW_TRACKING_URI` 가 없으면 저장소 루트의 `mlflow.db`(개인 개발용)를 씁니다. 화면은
`.venv\Scripts\python -m mlflow ui --backend-store-uri sqlite:///mlflow.db --port 5000`.

## 다른 파트 사용법

```python
# ③ train_dag / monitor_dag (명세서 6-1)
from training.train import run
from training import registry
ver = run("random_forest")                 # "5"
if registry.gate(ver) == "promote":         # "promote" | "reject", 사유는 태그 gate_reason
    registry.promote(ver)                   # → POST /reload
else:
    registry.reject(ver)
registry.rollback()                         # "2" (previous 없으면 RuntimeError)
registry.make_bad_model()                   # "6"

# ② / ④ (명세서 6-2)
from training.features import FEATURES
model, version, threshold = registry.load_champion()
```

## 공용 MLflow 연결 절차 (⑤ 통합 compose 가 올라온 뒤, 부록 B ①+②)

주소는 실행하는 곳에 따라 다릅니다. compose **안**(Airflow·API 컨테이너)은 `http://mlflow:5000`,
내 PC(호스트)에서 돌릴 때는 `http://localhost:5000` 입니다. 이름 `mlflow` 는 compose 네트워크 안에서만 통합니다.

```powershell
# 0) 서버 확인 — OK 가 나와야 함
curl.exe http://localhost:5000/health
# 1) 이 창에서만 공용 서버를 쓰게 설정 (안 하면 로컬 mlflow.db 에 기록됨)
$env:MLFLOW_TRACKING_URI = "http://localhost:5000"
# 2) 학습·등록 → 게이트 → champion (--reset 은 공용 서버에서 막혀 있음. 빈 서버면 데모 그대로 사용)
.venv\Scripts\python -m training.demo            # 6단계: champion=RF, previous=logreg 로 끝남
#    (이미 모델이 있으면)  .venv\Scripts\python -m training.train --model random_forest --promote
# 3) champion 버전 확인
.venv\Scripts\python -m training.registry status
# 4) ② API 에 다시 불러오기 → model_version 이 3) 의 champion 과 같아야 함
curl.exe -X POST http://localhost:8000/reload
curl.exe http://localhost:8000/model
```

판정 기준: `/reload` 응답의 `model_version` = `/model` 의 `version` = `registry status` 의 champion.
나쁜 모델·롤백까지 보려면 `registry bad-model` → `/reload` (버전 = 새 버전) → `registry rollback` → `/reload` (버전 = 원래 champion).

로컬 확인 결과 (2026-12-10, MLflow 3.18.1 HTTP 서버 `--artifacts-destination`, ② fde1433):

| 단계 | ① 반환 | champion | `/reload` → model_version | 결과 |
| --- | --- | --- | --- | --- |
| 시작 | — | v2 | 2 (changed=false) | 일치 |
| `make_bad_model()` | "6" | v6 | 6 (changed=true) | 일치 |
| `rollback()` | "2" | v2 | 2 (changed=true) | 일치 |

## 나쁜 모델 점검 (명세서 16장 #12)

`make_bad_model()` 은 계약대로 동작합니다(지금 champion → previous, 새 버전 str 반환, 롤백하면 투입 직전으로 복귀).
다만 **기본 방식(정답을 섞어 학습한 모델)은 경보율이 날짜마다 크게 다릅니다.** 확률이 거의 0.5 근처에 몰려서입니다.

| 일차 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 정답 섞은 모델 경보율 | 58.5% | 8.5% | 2.4% | 3.4% | 6.8% | 70.1% | 94.0% | 99.5% | 38.4% | 1.1% |
| `--mode threshold` (0.0) | 100% | 100% | 100% | 100% | 100% | 100% | 100% | 100% | 100% | 100% |

③ 롤백 기준(15%, 2주기 연속)을 2·3·4·5·10일차에는 넘지 못합니다. 시연에서 이 날을 흘려보내면 자동 롤백이 안 됩니다.
`--mode threshold`(기준값 0.0 → 모든 블록 경보)는 날짜와 관계없이 넘습니다. 기본값을 바꿀지는 **팀 합의 사항**이라
아직 바꾸지 않았습니다. 그 전까지는 1·6·7·8일차로 시연하거나 `bad-model --mode threshold --threshold 0.0` 을 쓰세요.

## 명세서와 기획서의 차이

- **시연용 나쁜 모델**: 기획서는 "threshold 0.02" 였지만 RF 는 블록의 약 95%에 확률을 정확히 0 으로 줘서
  경보가 거의 늘지 않습니다(5일차 5.31% → 5.32%). 기본값을 **정답을 섞어 학습한 모델 강제 배포**(이상 판정 약 37%)로
  바꿨고, 기존 방식은 `bad-model --mode threshold` 로 남겼습니다.
- **롤백 뒤 previous**: 롤백하면 previous 별칭을 지웁니다(왕복 롤백 방지). 시연에서 다시 롤백하려면 모델을 한 번 더
  승격해 두어야 합니다(`demo.py` 6단계가 이렇게 마무리함).
