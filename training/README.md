# ① 데이터·모델 (담당: 유성원)

HDFS 블록 이벤트 데이터를 시간순으로 나누고, 모델을 학습해 MLflow 에 기록한 뒤,
검증 게이트를 거쳐 운영 모델(champion)로 올리고, 문제가 생기면 이전 버전으로 롤백합니다.
기준 문서: [팀 공통 명세서](../docs/spec/팀_공통_명세서.pdf) 4·5·6장.

## 상태 (2026-12-10)

| 항목 | 상태 | 근거 |
| --- | --- | --- |
| 시간순 분할 (`data_prep/hdfs/split.py`) | 구현·검증 | train 345,036행(이상 3.23%), day 1~10 각 23,002~23,003행 — 명세서 4-2 와 일치 |
| 학습·MLflow 기록·등록 (`training/train.py`) | 구현·검증 | LR F1 0.753, RF F1 0.973 (검증 구간, threshold 0.5) |
| 게이트·승격·거부·롤백·나쁜 모델 (`training/registry.py`) | 구현·검증 | `python -m training.demo --reset` 6단계 통과 |
| ③ 계약 (명세서 6-1) | 구현·검증 | `tests/test_part1_contract.py` — 반환 타입·별칭 이동·지표 이름 |
| 대시보드 내보내기 (`training/export.py`) | 구현·검증 | `reports/part1/experiments.csv`, `model_history.csv` |
| HTTP MLflow 서버 + ② API `/reload` | 검증 (로컬) | 13장 명령으로 띄운 서버에 데모 6단계 통과, ② fde1433 을 붙여 나쁜 모델 투입·롤백 때 `/reload` 버전 = champion. 통합 compose 에서는 미검증 |
| 시연용 나쁜 모델 경보율 | 구현·검증 | 기본 `threshold` 0.0 → 1~10일차 모두 경보 100% (② API 경유 실측). 명세서 16장 #12 |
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
| `training/ops_eval.py` | 운영 기준 검증: 기준값별 검출률·알림 수·지연·비용, 오탐·미탐 사례 |
| `training/dataset.py` | 재학습 데이터 읽기 (`until_day`, 드리프트 재학습 폴더 `retrain_dir`), 데이터 지문 |
| `training/compare.py` | 최초 모델 고르기: 4종 비교 → `reports/part1/model_comparison.csv|png`. `--promote` 를 붙이면 고른 모델을 등록·심사·승격 |
| `training/models.py` | IsolationForest 를 0~1 점수로 바꾸는 래퍼 (비교 전용) |
| `training/requirements-extra.txt` | xgboost (비교 실험 때만 설치, 팀 이미지에는 없음) |
| `training/demo.py` | 전체 시나리오 확인 |
| `data_prep/hdfs/split.py` | 원본 → `data/occurrence_split/train.csv`, `test.csv`, `split_summary.json` |
| `training/log_parser.py` | 원본 로그 한 줄 → 시각·블록 ID·EventId (템플릿 29개, 없으면 `E_UNK`). train 블록 줄 파싱·검증 → `data/parsed/train_events.parquet` |
| `tests/test_log_parser.py` | 파서 시험 (원본 데이터 불필요) |
| `training/rules.py` | 즉시 경보 규칙: 학습 96,000블록에서 이상 블록에만 나온 이벤트 → `data/rules/rules.json` (`RuleSet.load().match(event_id)`) |
| `tests/test_rules.py` | 규칙 추출·불러오기 시험 |
| `training/snapshot.py` | 중간 시점 스냅샷: 블록의 모든 로그 시점 → (E1~E29 누적, `n_events`, `elapsed_sec`, 정답, `weight`) → `data/snapshots/<YYYYMMDD>/prefix_train.parquet` |
| `tests/test_snapshot.py` | 스냅샷 시험 |
| `training/block_rules.py` | 블록 종료·무로그 규칙 (API·monitor_dag·평가 공용): 쓰기 미완료 600초 무로그 → 이상+닫기, 삭제 완료 뒤 1,800초 → 닫기, 그 사이 24시간 → 정리 |
| `training/stream_eval.py` | 로그 단위 평가: 검증 블록 재생(규칙 → 모델 → 종료 규칙), 블록 F1·탐지 지연·정상 1,000개당 오경보·하루 환산 경보·비용, 임계값 선택 |
| `training/stream_compare.py` | 기준선 A(규칙만)·B(완성 블록 모델)·후보(중간 시점 logreg·random_forest) 비교, 임계값 0.1~0.9 비교표 → `reports/part1/stream/` |
| `training/error_cases.py` | 오탐·미탐 사례 표 (Type·근거별 최대 3건, 원인 추정 초안) |
| `training/stream_train.py` | 로그 단위 모델 학습·MLflow 기록·등록(태그 `pipeline=stream`)과 로그 단위 게이트. `registry.gate()` 가 태그를 보고 자동으로 보냄. `STREAM_SERVING_READY=1` 전에는 승격 거부 |
| `tests/test_stream.py` | 종료 규칙·평가·비교·오류 사례·등록·게이트 시험 (합성 로그 + 임시 MLflow) |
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
# 1) 분할 — 원본은 data\HDFS.log, data\preprocessed\ 에 둔다 (최초 학습 파이프라인 기획안 배치)
#    결과: data\occurrence_split\train.csv(앞 120,000블록)·test.csv. 원본 열 그대로, 학습 때 팀 열로 바꿔 읽는다
.venv\Scripts\python -m data_prep.hdfs.split
.venv\Scripts\python -m data_prep.hdfs.split --raw data\preprocessed\Event_traces.csv --out data\traces_split

# 1-1) 로그 파싱·검증 (약 70초) — E_UNK 0건, 중복 매칭 0건, traces 순서 100% 일치가 아니면 종료 코드 1
.venv\Scripts\python -m training.log_parser

# 1-2) 즉시 경보 규칙 추출 (몇 초) — 기획안 12종과 다르면 경고 출력
.venv\Scripts\python -m training.rules

# 1-3) 중간 시점 스냅샷 (약 20초, 1-1 결과 필요) — 블록별 마지막 시점이 발생 횟수 행렬과 다르면 종료 코드 1
.venv\Scripts\python -m training.snapshot

# 1-4) 기준선·후보·임계값 비교 (약 1분, 1-1~1-3 결과 필요). --mlflow 를 붙이면 구성별 run 기록
.venv\Scripts\python -m training.stream_compare

# 1-5) 로그 단위 모델 학습·등록 (challenger). ② /ingest 준비 전에는 게이트가 승격을 거부한다
.venv\Scripts\python -m training.stream_train --model logreg

# 2) 학습·승격 (팀 공용 MLflow 서버를 쓰면 먼저 $env:MLFLOW_TRACKING_URI="http://localhost:5000")
#    최초 모델: 4종을 비교해 고른 모델을 champion 으로 올린다 (xgboost 는 먼저 pip install -r training\requirements-extra.txt)
.venv\Scripts\python -m training.compare --promote
#    종류를 직접 정해 학습할 때
.venv\Scripts\python -m training.train --model random_forest --promote

# 3) 상태·롤백·시연용 나쁜 모델
.venv\Scripts\python -m training.registry status
.venv\Scripts\python -m training.registry rollback
.venv\Scripts\python -m training.registry bad-model

# 전체 확인 (로컬 SQLite 레지스트리를 비우고 처음부터, 약 1~2분)
.venv\Scripts\python -m training.demo --reset

# 대시보드용 CSV
.venv\Scripts\python -m training.export

# 4종 비교만 (등록 없음)
.venv\Scripts\python -m training.compare
# 누적 재학습 (16장 #16): train.csv + day_01~05 로 학습. ③ train_dag 는 run(model_type, until_day=...) 로 넘김
.venv\Scripts\python -m training.train --model random_forest --until-day 5 --promote
# 드리프트 재학습: ④ 가 만든 data/retrain/batch_03/ 의 learn.csv 로 학습, val.csv 로 심사
.venv\Scripts\python -m training.train --model auto --retrain-dir retrain/batch_03 --promote
# 버전을 만드는 이유 메모 남기기 (자동 사유 앞에 붙음)
.venv\Scripts\python -m training.train --model random_forest --reason "Day 4 드리프트 후 재학습"

# 계약 시험
.venv\Scripts\python -m unittest tests.test_part1_contract -v
```

`MLFLOW_TRACKING_URI` 가 없으면 저장소 루트의 `mlflow.db`(개인 개발용)를 씁니다. 화면은
`.venv\Scripts\python -m mlflow ui --backend-store-uri sqlite:///mlflow.db --port 5000`.

## 최초 모델 고르기

`python -m training.compare --promote` 가 4종을 `train.csv` 앞 96,000블록으로 학습하고 뒤 24,000블록으로 채점해 champion 을 정합니다.

- 기준은 비용(놓친 이상 × 10 + 오경보)이 가장 낮은 모델입니다. 비용이 같으면 F1, 그다음 PR-AUC 를 봅니다.
- ② API 가 불러올 수 있는 logreg·random_forest 중에서만 고릅니다. xgboost·isolation_forest 는 비교표에만 남습니다.
- 비교표는 MLflow 의 `model-comparison` 실행에, 고른 이유는 새 버전의 `version_reason` 태그에 남습니다.

2026-12-21 결과 (임계값 0.4):

| 모델 | 정밀도 | 재현율 | F1 | 오경보 | 놓친 이상 | 비용 |
| --- | --- | --- | --- | --- | --- | --- |
| **logreg** | 0.9415 | 1.0000 | 0.9699 | 77 | 0 | **77** |
| random_forest | 0.9372 | 1.0000 | 0.9676 | 83 | 0 | 83 |
| xgboost | 0.9362 | 0.9952 | 0.9648 | 84 | 6 | 144 |
| isolation_forest | 0.3798 | 0.9677 | 0.5455 | 1,958 | 40 | 2,358 |

## 최초 학습과 드리프트 재학습

| | 최초 학습 | 드리프트 재학습 |
| --- | --- | --- |
| 부르는 법 | `compare.select_initial(promote=True)` | `run("auto", retrain_dir=folder)` |
| 학습 | `train.csv` 앞 80% | `learn.csv` |
| 심사 (`gate`) | `train.csv` 뒤 20% | 같은 폴더의 `val.csv` 로 새 모델과 champion 을 함께 채점 |
| 버전 태그 `retrain_dir` | `none` | `retrain/batch_NN` (`DATA_DIR` 기준) |

- `folder` 는 ④ `monitoring.retrain_data.save()` 가 돌려준 폴더입니다. 만드는 법은 [monitoring](../monitoring/README.md)에 있습니다.
- `"auto"` 는 logreg 와 random_forest 를 `learn.csv` 로 학습하고 `val.csv` 로 비교해, 최초 모델과 같은 기준(비용)으로 더 좋은 쪽을 등록합니다. 비교표는 그 실행의 `evaluation/model_candidates.csv` 에 남습니다.
- 재학습 때 다시 비교하는 이유: 최초 데이터에서 1등인 모델이 새 데이터에서도 1등은 아닙니다. 배치 1 재학습(심사 48,000블록)에서 logreg 는 F1 0.812(오경보 620), random_forest 는 0.993(오경보 18)이었습니다.
- 재학습해도 심사를 통과해 `promote` 하기 전에는 champion 이 바뀌지 않습니다.
- 학습한 뒤 `learn.csv` 나 `val.csv` 가 바뀌면 `gate` 가 `ValueError` 로 멈춥니다. 다시 학습해야 합니다.
- 통과 기준은 최초 학습과 같습니다 (F1 ≥ champion, 정상 블록 1,000개당 오경보 40 이하). 임계값도 0.4 그대로입니다.
- 운영은 블록 단위 모델로 합니다. 로그 단위 모델은 추가 실험이라 재학습 경로가 없습니다.
- ③ `train_dag` 가 드리프트를 감지한 배치의 폴더를 `retrain_dir` 로 넘깁니다.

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
기본 방식은 **champion 을 복사하고 기준값만 0.0 으로 낮춘 버전**입니다(모든 블록 경보). 예전 기본이던
정답 섞은 모델은 확률이 0.5 근처에 몰려 경보율이 날짜마다 크게 달라서 바꿨습니다(명세서 16장 #12, 12/10 팀 합의).

| 일차 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `--mode shuffled` (예전 기본) | 58.5% | 8.5% | 2.4% | 3.4% | 6.8% | 70.1% | 94.0% | 99.5% | 38.4% | 1.1% |
| **기본** `threshold` 0.0 | 100% | 100% | 100% | 100% | 100% | 100% | 100% | 100% | 100% | 100% |

정답 섞은 모델은 2·3·4·5·10일차에 ③ 롤백 기준(15%, 2주기 연속)을 넘지 못합니다. 기본값은 어느 날로 시연해도 넘습니다.
예전 방식은 `bad-model --mode shuffled` 로 남아 있습니다.

## 요구사항 용어 대응 (Staging·Production ↔ 별칭)

MLflow 2.9 부터 Registry 의 단계(stage)는 권장되지 않고 **별칭(alias)** 을 씁니다. 과제 요구사항의 단계와 우리 별칭은 이렇게 대응합니다.

| 과제 요구사항 (MLflow stage) | 우리 별칭 | 언제 붙나 | 누가 읽나 |
| --- | --- | --- | --- |
| **Staging** (검증 대기 후보) | `challenger` | `run()` 으로 학습·등록 직후 | `gate()` 가 champion 과 비교 |
| **Production** (운영 모델) | `champion` | `gate()` 통과 → `promote()` (또는 시연용 강제 승격) | ② API `/reload`, ④ `load_champion()` |
| Archived (이전 운영, 롤백 대상) | `previous` | 새 champion 이 올라올 때 기존 champion | `rollback()` |
| Archived (보관) | 태그 `status=archived` / `rejected` / `rolled_back` | previous 가 밀려나거나 게이트 탈락·롤백될 때 | ⑤ 대시보드, `training.export` |

승격 흐름: `run()` → challenger(Staging) → `gate()` → 통과면 `promote()` → champion(Production), 기존 champion → previous / 탈락이면 `reject()` → champion 그대로.

## 운영 기준 검증 (평가 1-1 · 1-4 · 1-5)

`python -m training.ops_eval` → 기준값별 장애 블록 검출률·하루 알림 수·판정 지연·운영 비용, 오탐·미탐 사례.
결과와 해석: [docs/evidence/part1_ops_eval.md](../docs/evidence/part1_ops_eval.md). 요약: 기준값 0.4 가 검증 구간·운영 10일치 모두에서
미탐을 크게 줄이고(운영 하루 21.8 → 3.7블록) 오탐은 그대로(하루 0.4블록) → **12/14 합의, 기본 threshold 0.4 로 변경** (16장 #17).
일일 알림 예산 `[이상]` 24시간 12건 합의 (16장 #18).

## 모델 선택 근거 (검증 구간, threshold 0.5, 12/11 `training.compare`)

| 모델 | 왜 후보인가 | 정밀도 | 재현율 | F1 | PR-AUC | MCC | 1,000건당 경보 | 서빙 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 로지스틱 회귀 | 기준선 (가장 단순) | 0.603 | 1.000 | 0.753 | 0.872 | 0.772 | 28.7 | 가능 |
| **랜덤 포레스트** | 운영 champion | 1.000 | 0.946 | 0.973 | 1.000 | 0.972 | 16.4 | 가능 |
| XGBoost | 부스팅이 RF 보다 나은지 | 0.983 | 0.991 | 0.987 | 1.000 | 0.987 | 17.4 | 비교 전용 |
| IsolationForest | 정답 없이(비지도) 찾으면? | 0.046 | 0.905 | 0.087 | 0.670 | 0.158 | 340.9 | 비교 전용 |

- **RF 를 champion 으로 둔 이유**: 오경보 0건(정밀도 1.000), PR-AUC 는 XGBoost 와 같음 → F1 차이는 threshold 0.5 에서
  놓친 재현율 차이라 threshold 조정으로 줄일 수 있음 (`evaluation/pr_curve.png`, `threshold_curve.csv`).
  XGBoost 는 ② API·Airflow 이미지에 없는 라이브러리라 넣으려면 팀 합의가 필요.
- **지도학습을 택한 이유**: IsolationForest 는 F1 0.09 — 정답 라벨 없이는 경보가 20배 많아짐.
- **MCC**: 정상·이상 네 칸(TP·FP·FN·TN)을 모두 쓰는 한 숫자(-1~1). 이상이 3% 뿐이라 정확도는 무의미하고, F1 은
  TN 을 안 보므로 보조 지표로 추가. 게이트 기준은 그대로 F1.
- 비교 전용 모델(`xgboost`, `isolation_forest`)도 `train --model` 로 등록은 되지만 게이트가 채점 없이 거부하고
  `promote()` 는 `ValueError` 로 막습니다 (② API 가 못 불러오는 모델이 champion 이 되지 않게).

## 버전 번호가 나뉘는 기준

학습·등록을 **한 번 할 때마다** MLflow 가 새 버전 번호를 붙입니다. 같은 랜덤 포레스트라도 v2, v7 처럼 따로 생깁니다.
왜 생겼는지는 버전 태그와 설명(MLflow 화면의 Description)에 남깁니다.

| 태그 | 예 | 뜻 |
| --- | --- | --- |
| `version_reason` | 새 데이터로 재학습 (… 345036rows-42765d49 → …) / 모델 종류 비교 / 같은 데이터·같은 모델 재학습 / 게이트 시험 / 시연용 나쁜 모델 | 이 버전이 생긴 이유 |
| `trigger` | `manual` / `airflow:train_dag` / `demo` | 누가 시작했나 |
| `data_version` | `345036rows-42765d49` | 학습 파일 행 수 + 해시. 다르면 데이터가 바뀐 것 |
| `base_champion` | `2` | 학습할 때 비교 기준이던 champion |

평가 그림(run 의 `evaluation/`): 혼동행렬, 특징 중요도, **PR 곡선 + threshold 별 지표**, **정상·이상 점수 분포**.

## 명세서와 기획서의 차이

- **시연용 나쁜 모델**: 기획서는 "threshold 0.02" 였지만 RF 는 블록의 약 95%에 확률을 정확히 0 으로 줘서
  경보가 거의 늘지 않습니다(5일차 5.31% → 5.32%). 그래서 기준값을 **0.0** 으로 낮춰 모든 블록을 경보로 만듭니다
  (`probability >= 0.0`). 정답 섞은 모델은 날짜마다 경보율이 달라 기본에서 뺐습니다(명세서 16장 #12).
- **롤백 뒤 previous**: 롤백하면 previous 별칭을 지웁니다(왕복 롤백 방지). 시연에서 다시 롤백하려면 모델을 한 번 더
  승격해 두어야 합니다(`demo.py` 6단계가 이렇게 마무리함).
