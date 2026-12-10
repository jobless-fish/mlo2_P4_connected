# ④ 드리프트 (monitoring/) — 초안

> 석환(④) 님 검토용 초안입니다. `part4-drift` 가 아니라 `claude/part4-drift-draft` 브랜치에 있습니다.
> 그대로 쓰든 고쳐 쓰든 ④가 정해서 `part4-drift` 로 가져가 주세요.

## ③과의 계약 (명세서 6-3)
```python
from monitoring.drift import run_drift
detected: bool = run_drift(day, current_path)   # day: 1~10 또는 "drift"
```
하는 일:
1. 기준 데이터를 준비합니다. `data/train.csv` 에서 20,000건을 무작위로 뽑고(random_state=42), seq 순으로 정렬합니다. 같은 파일이면 한 번만 읽습니다.
2. 비교 데이터를 Evidently `Report([DataDriftPreset()])` 로 재서 E1~E29 의 드리프트 열 비율(drift_share)을 구합니다.
3. `reports/drift_{day}.html` 을 저장합니다.
4. `db/ops.db` 의 drift 표에 1행을 씁니다. 열은 ts(UTC `YYYY-MM-DD HH:MM:SS`), day, drift_share, detected, report_path, recall, pred_rate, true_rate 입니다.
5. `drift_share ≥ DRIFT_SHARE_THRESHOLD` 인지를 돌려줍니다.

## 파일
| 파일 | 내용 |
|---|---|
| `drift.py` | `run_drift`, `measure`(기록 없이 재기), 명령줄 `python -m monitoring.drift --day 5` |
| `concept.py` | 개념 드리프트(WBS 4.5). predictions ⨝ labels 로 recall·pred_rate·true_rate 를 구합니다. 같은 블록은 마지막 판정과 마지막 정답을 씁니다 |
| `make_drift_batch.py` | day_06 을 바탕으로 `data/day_drift.csv` 를 만듭니다. E5·E22 는 ×3, E11 은 0 으로 바꿉니다 |
| `calibrate.py` | 1~10일차와 드리프트 배치의 drift_share 를 재고 기준값을 제안합니다. drift 표에는 쓰지 않습니다 |
| `opsdb.py` | drift 표 정의(명세서 8-1)와 쓰기. WAL, busy_timeout 5000 |
| `settings.py` | PROJECT_DIR, DATA_DIR, REPORTS_DIR, OPS_DB→DB_PATH, DRIFT_SHARE_THRESHOLD. 특징 목록은 `training.features.FEATURES` 를 쓰고, 없으면 E1~E29 를 씁니다 |

## 확인이 필요한 것 (④·③ 합의)
1. **기준값 0.25 로는 드리프트 배치를 잡을 수 없습니다.**
   - 배치는 29열 중 3열(E5·E22·E11)만 바꾸므로 drift_share 는 많아야 3/29 ≈ 0.103 입니다.
   - day_06 에서 E11 이 원래 거의 0이라면 2/29 ≈ 0.069 까지 내려갑니다.
   - 일차별 자연 변동이 그보다 작은지는 실제 데이터로 `python -m monitoring.calibrate` 를 돌려 봐야 알 수 있습니다.
   - 그 결과로 기준을 정하거나, 배치에서 바꾸는 열을 늘려야 합니다.
2. **드리프트 배치의 개념 드리프트 계산 방식.** 드리프트 배치는 predictions·labels 의 `day IS NULL` 인 행으로 계산합니다.
   - ② 송신기가 `--file` 로 보낼 때 day 를 비운다는 ③의 설명을 따른 것입니다.
   - labels 도 day 가 비는지는 ②에게 확인이 필요합니다. day_drift 는 day_06 과 block_id 가 같아서, day 로 나눠야 섞이지 않습니다.
3. **numpy·scikit-learn 버전.** numpy 는 명세의 2.4.6 으로 고정했습니다. 초안 시험은 다른 버전 환경에서 했습니다.

## 시험
```bash
pip install -r monitoring/requirements.txt pytest
python -m pytest tests/test_drift.py -q     # 합성 데이터, 실제 HDFS 없이 7건
```
