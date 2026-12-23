# ④ 드리프트 (monitoring/)

블록 묶음(배치) 하나를 champion 이 학습한 블록과 비교해 분포가 달라졌는지 판정하고 기록합니다. 정답은 판정에 쓰지 않습니다.
드리프트가 감지되면 재학습에 쓸 학습 표·val 표와 새 모델의 드리프트 기준을 만듭니다. 모델 학습과 채택 심사는 ① 이 합니다.

> 주요 이벤트 묶음 4개 가운데 **2개 이상**이 임계값을 넘으면 드리프트입니다 (2026-12-17 결정). 임계값은 기준과 val 의 거리이고, 0.01 보다 작으면 0.01 입니다.
> 입력이 Event_traces 형태로 바뀌었습니다. `Features` 없이 이벤트 횟수(E1~E29)만 있는 파일은 오류가 납니다.

## 구조
④ 가 하는 일은 둘입니다. 배치마다 드리프트를 검사하고, 감지되면 재학습에 쓸 데이터와 새 기준을 만듭니다.
그림의 "주요 항목"은 이 문서의 "주요 묶음"과 같은 말입니다.

![전체 구조와 ④의 위치](../docs/images/system_flow.svg)

그림 1. 전체 구조와 ④ 의 위치. 보라색(5번)이 ④ 의 드리프트 검사이고, 재학습(6번)에 쓸 데이터와 새 기준도 ④ 가 만듭니다. 판정과 드리프트 감지는 따로 움직이고 ops.db 와 MLflow 로만 이어집니다.

**검사** (`drift.run_drift`)

![드리프트 감지 상세](../docs/images/drift_flow.svg)

그림 2. 드리프트 감지 상세. 기준과 배치를 똑같은 방법으로 처리한 뒤 비교합니다.

1. 배치 파일(`data/batches/batch_NN.csv`)에서 `BlockId`, `Features` 를 읽습니다. (`blocks.py`)
2. 확정 패턴 블록을 뺍니다. (`blocks.py`)
3. champion 버전에 붙은 기준과 임계값을 불러옵니다. (`baseline.py`)
4. 항목 25개의 거리를 잽니다. (`distance.py`)
5. 주요 묶음 4개 중 2개 이상이 임계값을 넘으면 드리프트입니다. (`drift.py`)
6. `drift` 표 1행, `drift_items` 표 25행, `reports/drift_{batch}.html` 을 남깁니다. (`opsdb.py`)

**재학습** (감지된 뒤. 순서는 ③ 의 train_dag 가 잡습니다)

![감지된 배치별 재학습 데이터와 재학습 순서](../docs/images/retrain_flow.svg)

그림 3. 위는 감지된 배치별 재학습 데이터입니다. 최근 3배치를 쓰고, 이전 배치는 전부 학습에 넣고, 감지된 배치만 앞(학습)과 뒤(val)로 나눕니다. 아래는 재학습 순서입니다. ① 의 심사는 F1 조건과 함께 "정상 1,000블록당 잘못된 경보 40개 이하"도 봅니다.

1. 감지된 배치까지 최근 3배치로 학습 표와 val 표를 만듭니다. val 블록의 검수 정답이 다 올 때까지 기다립니다. (`retrain_data.py`)
2. ① 이 학습 표로 새 버전을 등록합니다.
3. 새 버전에 라벨표, 태그 2개, 드리프트 기준을 붙입니다. (`record.py`, `baseline.py`)
4. ① 이 val 표로 심사합니다. 통과하면 champion 이 바뀌고, 다음 검사부터 새 버전의 기준을 씁니다.

**읽는 것과 쓰는 것**

| | 위치 | 내용 |
|---|---|---|
| 읽음 | `data/batches/batch_NN.csv` | 검사할 배치 (`batches.py` 가 test 를 나눠 만듦) |
| 읽음 | MLflow champion 버전의 `drift_baseline/` | 기준 분포와 임계값 |
| 읽음 | `ops.db` 의 predictions, labels | champion 판정과 검수 정답 (② 가 씀) |
| 씀 | `ops.db` 의 drift, drift_items | 검사 결과 |
| 씀 | `reports/drift_{batch}.html` | Evidently 리포트 |
| 씀 | `data/retrain/batch_NN/` | `learn.csv`, `val.csv`, `summary.json` |
| 씀 | MLflow 새 버전 | `retrain_data/`, `drift_baseline/`, 태그 `val_range`·`detected_batch` |

## ③과의 계약 (명세서 6-3)
```python
from monitoring.drift import run_drift
detected: bool = run_drift(batch, current_path)   # batch: 1~99
detected: bool = run_drift(batch)                 # 파일을 주지 않으면 data/batches/batch_NN.csv (아래 "배치")
```
하는 일:
1. `current_path` 에서 `BlockId`, `Features` 를 읽습니다. `Label`, `Type` 은 읽지 않고, 다른 열은 있어도 됩니다.
2. 확정 패턴(E7·E8·E10·E12·E13·E14·E15·E17·E19·E27)이 하나라도 있는 블록을 뺍니다.
3. 비교 기준을 불러와 항목 25개의 Jensen-Shannon 거리를 Evidently 로 잽니다.
4. 주요 묶음 4개(쓰기 멈춤, 복제·여분 삭제, 삭제 오류, 삭제 뒤 저장) 가운데 2개 이상이 임계값을 넘으면 드리프트입니다. 나머지 21개는 거리만 기록합니다.
5. `reports/drift_{batch}.html` 을 저장하고, `db/ops.db` 의 drift 표에 1행, drift_items 표에 항목마다 1행을 씁니다.

다음 경우에는 오류를 내고 DB 에 아무것도 쓰지 않습니다: 열이 없음, `Features` 를 해석할 수 없음, 비교할 블록이 없음, 기준을 찾지 못함.

## 비교 항목
| 종류 | 항목 | 비교하는 것 |
|---|---|---|
| 이벤트 (19) | 확정 패턴을 뺀 이벤트 | 블록 하나에 나온 횟수의 분포 |
| 묶음 (4) | 쓰기 멈춤 | 이벤트 종류가 E22·E5 뿐인 블록의 비율 |
| | 복제·여분 삭제 | E25·E18·E16·E6 이 있거나, E21 이 4번 이상이거나, E21 이 E23 보다 먼저 나온(E23 없음 포함) 블록의 비율 |
| | 삭제 오류 | E20 이 있는 블록의 비율 |
| | 삭제 뒤 저장 | E28 이 있는 블록의 비율 |
| 묶음 | 흐름 전체 | 위 네 묶음의 조합 분포. 모두 없으면 정상 흐름 |
| 묶음 | 처음 보는 흐름 | 읽기(E2·E3·E4)를 뺀 이벤트 종류 조합이 기준에 없는 블록의 비율 |

거리는 같으면 0, 완전히 다르면 약 0.83 입니다. 한 블록이 여러 묶음에 들어갈 수 있습니다.

## 비교 기준과 임계값
- 기준은 모델이 학습한 블록입니다. train 앞 96,000블록이 기준, 뒤 24,000블록이 val 입니다.
- **임계값 = 기준과 val 의 거리.** `settings.MIN_THRESHOLD`(0.01)보다 작으면 0.01 을 씁니다.
- 모델을 새로 학습하면 그 학습 데이터와 val 로 다시 계산합니다 (아래 "재학습 데이터"의 학습 표와 val 표, `--retrain`).
- 기준은 모델 버전마다 하나씩 만듭니다. `DRIFT_BASELINE_DIR` 이 있으면 그 폴더를, 없으면 MLflow 의 champion 버전에 딸린 기준을 씁니다. 찾지 못하면 다른 기준으로 바꾸지 않고 오류를 냅니다.

train 으로 잰 값 (확정 패턴 제외 뒤 기준 94,656블록, val 23,716블록). 빈도와 Fail 비율은 train 118,372블록 기준입니다.

| 판정 항목 | 등장 빈도 | 그중 Fail | 기준 → val | 거리 | 임계값 |
|---|---|---|---|---|---|
| 쓰기 멈춤 | 1.08% | 100% | 1.15% → 0.84% | 0.0109 | 0.0109 |
| 복제·여분 삭제 | 0.60% | 77.9% | 0.23% → 2.09% | 0.0660 | 0.0660 |
| 삭제 오류 | 1.19% | 84.7% | 1.25% → 0.96% | 0.0098 | 0.01 |
| 삭제 뒤 저장 | 1.05% | 99.0% | 1.16% → 0.63% | 0.0200 | 0.0200 |

이 네 묶음을 고른 이유: Fail 4,230개가 모두 네 묶음에 들어가고, 정상 흐름(96.1%)에는 Fail 이 없습니다. 이벤트별 횟수는 같은 현상을 다시 세는 경우가 많아(예: E9·E11 은 쓰기 멈춤과 같은 블록) 판정에서 뺐습니다. 자세한 분석은 `data_prep/hdfs/hdfs_type_analysis.ipynb` 2.8절에 있습니다.

## 배치와 재학습 데이터
배치 나누기(120,000블록)는 ① 과 합의했습니다. 최근 3배치, 라벨 출처, 검수 정답 대기는 ④ 의 재학습 기획안 4차(2026-12-18)에서 나왔고 ①③ 의 코드가 이 방식으로 연결되어 있습니다. 팀 전체가 정한 것은 최초 학습의 8:2 와 이상 판정 기준값 0.4 입니다.

**배치.** test(455,061블록)를 시간순으로 120,000블록씩 자릅니다. train 이 배치 0 입니다. 배치 번호는 운영 DB 의 `batch` 칸에 그대로 들어갑니다.

| 배치 | 블록 | 파일 |
|---|---|---|
| 0 | train 120,000 | `data/traces_split/train.csv` |
| 1~3 | test 120,000 씩 | `data/batches/batch_NN.csv` (정답 열 없음), `batch_NN_truth.csv` (BlockId, Label. ② 가 labels 표에 넣을 정답 원본) |
| 4 | test 나머지 95,061 | 위와 같음 |

**재학습 데이터.** 드리프트가 감지된 배치 번호를 주면 최근 3배치로 학습 표와 val 표를 만듭니다. 이전 배치는 전부 학습에 넣고 감지된 배치만 나눕니다.

| 감지된 배치 | 쓰는 배치 | 감지된 배치를 나누는 방법 | 학습 / val |
|---|---|---|---|
| 1 | train, test1 | 앞 6/10 학습, 뒤 4/10 val | 192,000 / 48,000 |
| 2 | train, test1, test2 | 앞 4/10 학습, 뒤 6/10 val | 288,000 / 72,000 |
| 3 | test1, test2, test3 | 앞 4/10 학습, 뒤 6/10 val | 288,000 / 72,000 |
| 4 | test2, test3, test4 | 앞 4/10 학습, 뒤 6/10 val | 278,024 / 57,037 |

확정 패턴이 있는 블록도 학습과 val 에 넣습니다. ① 의 최초 학습(v1)이 train 전체를 썼기 때문입니다. 드리프트 기준을 만들 때만 뺍니다(`baseline.from_events`). `data/retrain/batch_NN/` 에 `learn.csv`, `val.csv`, `summary.json` 을 저장합니다.

| 열 | 뜻 |
|---|---|
| `block_id`, `batch` | 블록 ID 와 그 블록이 들어 있던 배치 번호. 행 순서가 시간 순서입니다 |
| `label` | 0 정상, 1 이상 |
| `label_source` | `truth` 원래 정답(배치 0), `champion` champion 판정(배치 1 이후의 학습 블록), `review` 검수 정답(val) |
| `E1`~`E29` | 블록에 그 이벤트가 나온 횟수. ① `training.features.load_split`·`to_xy` 가 그대로 읽습니다 |
| `Features` | 이벤트 순서 원문. 드리프트 기준을 만들 때 씁니다 |

- champion 판정은 운영 DB 의 predictions 에서 읽고, 한 블록에 판정이 여러 번 있으면 한 번이라도 이상이면 이상입니다 (①② 와 정하기 전 임시 규칙). `--decisions 판정.csv`(block_id, is_anomaly)로도 받습니다.
- 검수 정답은 운영 DB 의 labels 표에서 읽습니다. 판정보다 늦게 들어오고, 값은 test 의 원래 정답입니다(사람이 검수했다는 시나리오). 같은 블록의 정답이 여러 번 있으면 `arrived_ts` 가 가장 늦은 것을 쓰고, 시각이 같으면 나중에 들어간 행을 씁니다. `--labels 정답.csv`(block_id, label, 있으면 arrived_ts)로도 받습니다.
- **val 블록의 정답이 다 들어올 때까지 기다립니다.** 덜 들어왔으면 `ReviewNotReady` 를 내고 아무것도 만들지 않습니다(명령줄은 종료 코드 3). 재학습은 급하지 않으므로 나중에 다시 실행합니다.
- 판정이 없는 블록, 0·1 이 아닌 값이 있으면 개수와 함께 오류를 냅니다. 정상으로 채우지 않습니다. 확정 패턴 블록도 판정이 있어야 합니다.

**train_dag 에서 부르는 순서** (학습과 심사는 ① 의 함수):
```python
from monitoring import baseline, record, retrain_data
data = retrain_data.build(batch, decisions, review)     # decisions: champion 판정, review: 검수 정답 (block_id 별 0/1)
folder = retrain_data.save(data)                        # data/retrain/batch_NN/. 정답이 덜 왔으면 ReviewNotReady
# ① 이 folder 의 learn.csv 블록과 라벨로 학습해 새 버전 ver 를 등록
record.log_retrain_data(ver, folder)                            # 새 버전에 라벨표와 val_range·detected_batch 태그
baseline.save_to_mlflow(baseline.build_retrain(ver, folder))    # 새 버전에 드리프트 기준을 붙임
# ① 이 folder 의 val.csv 로 심사 (새 모델 F1 ≥ champion F1). 통과하면 champion 이 바뀌고 기준도 함께 바뀜
```

## 버전별 기록
모델 버전 하나가 기록 단위입니다. 그 버전이 어떤 블록과 라벨로 학습했는지를 같은 버전에 남깁니다(재학습 기획안 4차 8장, 구상).

| 남기는 것 | 내용 | 남기는 쪽 |
|---|---|---|
| `train_range`, `data_version`, `base_champion` 태그 | 학습 범위, 학습 파일 지문, 학습할 때의 champion | ① (이미 있음. ④ 는 읽지도 쓰지도 않음) |
| `val_range`, `detected_batch` 태그 | val 범위, 드리프트가 감지된 배치 번호(최초 학습은 `none`) | `record.py` |
| `retrain_data/labels.csv.gz` | 블록별 라벨표: block_id, batch, split(learn/val), label, label_source | `record.py` |
| `drift_baseline/` | 기준 분포, 항목별 임계값, 학습·val 범위 | `baseline.py` |

- 라벨표를 남기는 이유: 학습 라벨(champion 판정)과 검수 정답은 운영 DB 에 있고 정리 작업이 7일 뒤 지웁니다. E1~E29 와 이벤트 순서는 배치 파일에 있어 올리지 않습니다.
- 같은 표는 항상 같은 파일이 됩니다.
- 최초 모델(v1)은 `record.log_initial(1)` 을 한 번 실행합니다. train 120,000블록 전부(확정 패턴 포함)를 앞 96,000 learn, 뒤 24,000 val 로 적고 라벨은 원래 정답입니다. ① 의 스냅샷과 같은 블록입니다.
- 재학습 효과는 ① 의 채택 심사 기록(같은 val 에서 두 모델의 F1·네 칸)으로 봅니다. ④ 가 따로 계산하지 않습니다.

## 결정과 근거
| # | 결정 | 근거 | 근거의 종류 |
|---|---|---|---|
| 1 | 확정 패턴 블록을 기준에서 뺌 | 모델 없이 바로 이상으로 보는 블록이라, 재학습해도 달라지지 않음 | 설계 논리 |
| 2 | 주요 묶음 4개로 판정 | Fail 4,230개가 모두 네 묶음에 들어감 | train 실측 |
| 3 | 이벤트 19종 횟수는 기록만 | 같은 현상을 다시 세게 됨 | train 실측 |
| 4 | 임계값은 기준과 val 의 거리 | val 은 모델 성능을 확인한 범위. 그보다 멀면 확인하지 않은 범위 | 설계 논리 |
| 5 | 4개 중 2개 이상이면 감지 | 아래 | train 실측, 설계 논리 |
| 6 | 120,000블록 배치 | 아래 | train 실측 |
| 7 | 최근 3배치로 재학습 | 크기에 상한이 있고, 비율이 그대로라 기준으로 바로 씀 | 설계 논리 |
| 8 | 학습 라벨은 champion 판정, val 은 검수 정답 | champion 판정으로 채점하면 champion 은 항상 F1 1.0 | 설계 논리 |
| 9 | 모델과 기준을 함께 교체 | 기준이 그대로면 새 모델이 배운 변화를 또 감지 | 설계 논리 |

**결정 5.** 3개 이상은 뺐습니다. 네 묶음은 서로 다른 장애이고 train 에서 두 묶음에 함께 든 블록은 32개뿐이라, 3개를 요구하면 두 종류가 크게 늘어도 놓칩니다. 1개와 2개 중에서는 잦은 감지를 피하려고 2개를 골랐습니다. 1개일 때 얼마나 자주 감지되는지는 재지 않았습니다.

**결정 6.** 변형하지 않은 데이터를 1시간씩 묶어 검사했을 때, 300블록 이상인 13개 구간 중 4개가 잘못 감지됐습니다. 3만 블록 이상인 7개 구간에서는 감지가 없었습니다. 이 실측은 예전 판정 방식으로 잰 것이고, 뒷받침하는 것은 "작은 묶음을 쓰지 않는다"까지입니다. 120,000 은 train(배치 0)과 같은 크기입니다.

**결정 9.** 기준을 모델 버전에 붙여 두고, 검사할 때 champion 이 가리키는 버전의 기준을 불러옵니다. 그래서 champion 이 바뀌면 기준도 함께 바뀝니다.

## 다른 파트 연결
| 파트 | 쓰는 곳 | ④ 의 무엇을 쓰나 |
|---|---|---|
| ③ | drift_dag | `drift.run_drift(batch, 파일)` 의 반환값, `drift`·`drift_items` 표 |
| ③ | train_dag | `retrain_data.champion_decisions`·`review_labels`·`build`·`save`, `record.log_retrain_data`, `baseline.build_retrain`·`save_to_mlflow` |
| ③ | 전체 흐름 실행 | `record.log_initial`, `python -m monitoring.baseline` |
| ① | 재학습과 심사 | `data/retrain/batch_NN/` 의 `learn.csv`·`val.csv`·`summary.json` |
| ② | 송신기 | `blocks.read_traces`·`parse_events`·`event_counts`, `batches.batch_file`·`truth_file`·`read_truth` |
| ⑤ | 드리프트 탭 | `drift`·`drift_items` 표 |

위 함수의 이름이나 인자, 파일의 열을 바꾸면 해당 파트 코드가 멈춥니다.

## 실행
```bash
python -m monitoring.baseline --model-version 3 --out 폴더             # 기준 만들기 (로컬 폴더)
python -m monitoring.baseline --model-version 3 --out 폴더 --mlflow    # MLflow 의 그 버전에도 저장
python -m monitoring.drift --batch 3 --file 경로.csv                     # 검사하고 기록
python -m monitoring.batches                                           # test 를 배치 파일로 나누기
python -m monitoring.drift --batch 1                                     # 배치 1 검사 (data/batches/batch_01.csv)
python -m monitoring.retrain_data --batch 1                            # 재학습 데이터 (판정과 검수 정답은 운영 DB 에서)
python -m monitoring.retrain_data --batch 1 --decisions 판정.csv --labels 정답.csv   # 운영 DB 없이
# 종료 코드: 0 만듦, 2 운영 DB 가 없음, 3 검수 정답이 아직 덜 들어옴 (나중에 다시 실행)
python -m monitoring.baseline --model-version 4 --out 폴더 --retrain data/retrain/batch_01 --mlflow   # 재학습한 모델의 기준
```
| 환경 변수 | 뜻 |
|---|---|
| `DRIFT_BASELINE_DIR` | 기준을 둔 로컬 폴더. 비우면 MLflow 를 씁니다 |
| `MLFLOW_TRACKING_URI`, `MODEL_NAME` | MLflow 주소와 모델 이름(기본 hdfs-anomaly) |
| `PROJECT_DIR`, `DATA_DIR`, `REPORTS_DIR`, `OPS_DB` | 경로 |

패키지 버전은 `requirements.txt` 에 고정했습니다(evidently 0.7.23). MLflow 저장·불러오기에는 mlflow 가 따로 필요합니다. Python 3.11.0 에서는 Evidently 를 불러오지 못했고 3.11.16 에서 확인했습니다.

## 기록하는 표
**drift** (명세서 8-1, 열 8개): ts, batch, drift_share, detected, report_path, recall, pred_rate, true_rate
- `drift_share` 의 뜻이 바뀌었습니다. **임계값을 넘은 항목 수 ÷ 임계값이 있는 항목 수**입니다. 분모는 4 이고, 0.5 이상이면 드리프트입니다.
- 감지 여부는 `detected` 로 봅니다.
- recall·pred_rate·true_rate 는 정답이 도착했을 때 참고로 남기는 값입니다.

**drift_items** (④ 가 더한 표. ③ 의 알림과 ⑤ 의 드리프트 탭이 읽습니다. 명세서 10장에 이름이 있고 표 정의(8-1)에는 아직 없습니다): 검사 한 번에 항목마다 1행이고, 같은 검사의 drift 행과 ts·batch 가 같습니다.

| 열 | 뜻 |
|---|---|
| `ts`, `batch` | 검사 시각(UTC)과 배치 번호 |
| `kind`, `name` | `flow`(묶음) 또는 `event`(이벤트), 항목 이름 |
| `ref_value`, `cur_value` | 기준 값과 배치 값. 묶음은 비율(%), 이벤트는 블록당 평균 횟수, 흐름 전체는 NULL |
| `distance` | Jensen-Shannon 거리 |
| `threshold`, `exceeded` | 임계값과 초과 여부(1/0). 판정하지 않는 항목은 둘 다 NULL |

## 파일
| 파일 | 내용 |
|---|---|
| `drift.py` | `run_drift`, `measure`(DB 에 쓰지 않고 재기), `judge`(항목별 판정) |
| `blocks.py` | CSV 읽기, 확정 패턴 제외, 묶음 구분, 블록별 값 표 |
| `distance.py` | Evidently 거리 계산과 HTML 리포트 |
| `baseline.py` | 비교 기준과 임계값 만들기(최초 학습, 재학습), 로컬·MLflow 저장과 불러오기 |
| `batches.py` | test 를 시간순 배치 파일과 정답 파일로 나누기 |
| `retrain_data.py` | 재학습의 학습 표·val 표 만들기, champion 판정과 검수 정답 읽기 |
| `record.py` | 모델 버전에 라벨표와 val 범위·감지 배치 태그 남기기 (재학습, 최초 모델) |
| `concept.py` | predictions ⨝ labels 로 recall·pred_rate·true_rate 계산 |
| `opsdb.py` | drift·drift_items 표 정의와 쓰기, 표가 있는지 확인 |
| `settings.py` | 경로, 항목 목록, 블록 수, 배치 크기와 재학습에서 나누는 비율, 열 이름, 묶음 규칙에 쓰는 이벤트 |
| `common.py` | 여러 파일이 함께 쓰는 도우미: 열·파일 확인, JSON 쓰기·읽기, MLflow 접속 |

## 알려진 한계
- 한 묶음만 크게 늘면 감지하지 않습니다. 예를 들어 쓰기 멈춤만 20% 로 늘어도 변화 없음입니다. 이 경우는 drift_items 의 `exceeded` 로 확인합니다.
- 네 묶음에 들어가지 않는 새로운 장애는 감지하지 않습니다. "처음 보는 흐름" 기록으로 확인합니다.
- 비율이 줄어든 것도 거리로 잡힙니다.
- 재학습 데이터는 완성 블록 표(E1~E29)입니다. ① 의 로그 단위 학습에 쓰는 스냅샷은 만들지 않습니다.
- champion 판정을 블록 라벨로 바꾸는 규칙(한 번이라도 이상이면 이상)은 ①② 와 정하기 전 임시 규칙입니다.
- 검수 정답은 ② 가 배치의 모든 블록 정답을 labels 표에 넣어야 다 들어옵니다.
- labels 표의 `arrived_ts` 는 글자 순서로 비교합니다. ② 가 쓰는 UTC `YYYY-MM-DD HH:MM:SS` 형식이어야 순서가 맞습니다.
- 같은 배치를 다시 검사하면 `reports/drift_{batch}.html` 을 덮어씁니다. 예전 drift 행도 같은 파일을 가리킵니다.

## 시험
```bash
python -m pytest tests/test_drift.py tests/test_drift_retrain.py -q     # 합성 데이터, 실제 HDFS·MLflow 없이
```
