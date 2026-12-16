# ④ 드리프트 (monitoring/)

블록 묶음(배치) 하나를 champion 이 학습한 블록과 비교해 분포가 달라졌는지 판정하고 기록합니다. 정답은 판정에 쓰지 않습니다. 재학습은 다루지 않습니다.

> 임계값은 모든 항목에 **0.01 을 쓰는 임시값**입니다 (`settings.py` 의 `FIXED_THRESHOLD`).
> 입력이 Event_traces 형태로 바뀌었습니다. 이벤트 횟수(E1~E29)만 있는 `day_NN.csv` 는 오류가 납니다.

## ③과의 계약 (명세서 6-3)
```python
from monitoring.drift import run_drift
detected: bool = run_drift(day, current_path)   # day: 1~99 또는 "drift"
```
하는 일:
1. `current_path` 에서 `BlockId`, `Features` 를 읽습니다. `Label`, `Type` 은 읽지 않고, 다른 열은 있어도 됩니다.
2. 확정 패턴(E7·E8·E10·E12·E13·E14·E15·E17·E19·E27)이 하나라도 있는 블록을 뺍니다.
3. 비교 기준을 불러와 항목 25개의 Jensen-Shannon 거리를 Evidently 로 잽니다.
4. 거리가 임계값을 넘은 항목이 하나라도 있으면 드리프트입니다.
5. `reports/drift_{day}.html` 을 저장하고, `db/ops.db` 의 drift 표에 1행, drift_items 표에 항목마다 1행을 씁니다.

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
- **임계값은 지금 모든 항목에 0.01 입니다 (임시값).** 값을 바꾸면 기준을 다시 만들어야 반영됩니다.
- `FIXED_THRESHOLD` 를 `None` 으로 두면 항목마다 기준과 val 의 거리를 임계값으로 씁니다(아래 표, 제안). 재학습을 연결할 때 이 방식으로 바꿀 예정입니다. 이때 E1·E22 는 거리가 0 이라 거리만 기록합니다.
- E2·E3·E4 는 평소에도 크게 변해 거리만 기록합니다.
- 기준은 모델 버전마다 하나씩 만듭니다. `DRIFT_BASELINE_DIR` 이 있으면 그 폴더를, 없으면 MLflow 의 champion 버전에 딸린 기준을 씁니다. 찾지 못하면 다른 기준으로 바꾸지 않고 오류를 냅니다.

기준과 val 의 거리 (2026-12-16, 확정 패턴 제외 뒤 기준 94,656블록, val 23,716블록):

| 항목 | 거리 | 항목 | 거리 | 항목 | 거리 |
|---|---|---|---|---|---|
| 쓰기 멈춤 | 0.0109 | E5 | 0.0667 | E21 | 0.0666 |
| 복제·여분 삭제 | 0.0660 | E6 | 0.0659 | E23 | 0.0272 |
| 삭제 오류 | 0.0098 | E9 | 0.0109 | E24 | 0.0066 |
| 삭제 뒤 저장 | 0.0200 | E11 | 0.0109 | E25 | 0.0661 |
| 흐름 전체 | 0.0713 | E16 | 0.0658 | E26 | 0.0375 |
| 처음 보는 흐름 | 0.0132 | E18 | 0.0661 | E28 | 0.0201 |
| | | E20 | 0.0099 | E29 | 0.0038 |

## 실행
```bash
python -m monitoring.baseline --model-version 3 --out 폴더             # 기준 만들기 (로컬 폴더)
python -m monitoring.baseline --model-version 3 --out 폴더 --mlflow    # MLflow 의 그 버전에도 저장
python -m monitoring.drift --day 3 --file 경로.csv                     # 검사하고 기록
```
| 환경 변수 | 뜻 |
|---|---|
| `DRIFT_BASELINE_DIR` | 기준을 둔 로컬 폴더. 비우면 MLflow 를 씁니다 |
| `MLFLOW_TRACKING_URI`, `MODEL_NAME` | MLflow 주소와 모델 이름(기본 hdfs-anomaly) |
| `PROJECT_DIR`, `DATA_DIR`, `REPORTS_DIR`, `OPS_DB` | 경로 |

패키지 버전은 `requirements.txt` 에 고정했습니다(evidently 0.7.23). MLflow 저장·불러오기에는 mlflow 가 따로 필요합니다. Python 3.11.0 에서는 Evidently 를 불러오지 못했고 3.11.16 에서 확인했습니다.

## 기록하는 표
**drift** (명세서 8-1, 열 8개 그대로): ts, day, drift_share, detected, report_path, recall, pred_rate, true_rate
- `drift_share` 의 뜻이 바뀌었습니다. **임계값을 넘은 항목 수 ÷ 임계값이 있는 항목 수**입니다. 지금 분모는 읽기 3종을 뺀 22 입니다.
- 감지 여부는 `detected` 로 봅니다. `drift_share` 를 0.25 같은 값과 비교하면 안 됩니다.
- recall·pred_rate·true_rate 는 정답이 도착했을 때 참고로 남기는 값입니다.

**drift_items** (④ 제안, ③·⑤ 와 합의 전): 검사 한 번에 항목마다 1행이고, 같은 검사의 drift 행과 ts·day 가 같습니다.

| 열 | 뜻 |
|---|---|
| `ts`, `day` | 검사 시각(UTC)과 일차 |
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
| `baseline.py` | 비교 기준과 임계값 만들기, 로컬·MLflow 저장과 불러오기 |
| `concept.py` | predictions ⨝ labels 로 recall·pred_rate·true_rate 계산 |
| `opsdb.py` | drift·drift_items 표 정의와 쓰기 |
| `settings.py` | 경로, 항목 목록, 블록 수 |

## 알려진 한계
- 임계값 0.01 은 근거를 두고 정한 값이 아닙니다. train 뒤 구간에서 얼마나 자주 감지되는지는 확인하지 않았습니다.
- 실제 MLflow 서버와 Airflow 에서는 실행해 보지 않았습니다. MLflow 부분은 가짜 객체로 시험했습니다.
- 배치 CSV 를 만드는 코드는 아직 없습니다.
- 같은 일차를 다시 검사하면 `reports/drift_{day}.html` 을 덮어씁니다. 예전 drift 행도 같은 파일을 가리킵니다.

## 시험
```bash
python -m pytest tests/test_drift.py -q     # 합성 데이터, 실제 HDFS·MLflow 없이
```
