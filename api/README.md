# ② API·송신 (담당: 박준범)

champion 모델로 HDFS 블록을 판정하는 FastAPI 서버와, 일차 파일을 한 건씩 보내는 송신기다.
기준 문서: 파트별 상세기획서 4장, 수정안 #4·#5·#7.

## 상태 (2026-12-10, 팀 공통 명세서 v1.0 반영)

| 항목 | 상태 | 근거 |
| --- | --- | --- |
| 엔드포인트 5개 (`/health`, `/predict`, `/predict/batch`, `/model`, `/reload`) | 구현·로컬 검증 | `tests/` 16개 통과. ①의 `part1-model@7872902` `training/` 를 함께 두면 특징 목록 비교까지 17개 통과 |
| 명세서 버전으로 재시험 | 로컬 검증 | Python 3.11.15 · pandas 2.3.3 · numpy 2.4.6 · scikit-learn 1.9.1 · MLflow 3.18.1에서 테스트와 MLflow→API→송신 2,000건 재확인 |
| DB 경로 변수 (명세서 16-7) | 반영 | `OPS_DB`를 먼저 읽고, 없으면 `DB_PATH` |
| 특징 목록 계약 (명세서 6-2) | 시험 추가 | `tests/test_features_contract.py`가 명세서 목록, 금지 열, ①의 `FEATURES`와 비교 |
| MLflow champion 로드, 기준값 태그 읽기 | 구현·로컬 검증 | MLflow 3.18.1 서버에 임시 모델 등록 후 API가 버전 1을 로드 |
| 무중단 교체 `/reload` | 구현·로컬 검증 | champion을 버전 2(기준값 0.0)로 바꾼 뒤 `/reload` → 버전 1→2, 모든 블록 이상 판정 |
| 송신기 (속도, 재시도 1·2·4초, 정답 분리) | 구현·로컬 검증 | 5일차 2,000건 전송, 실패 0, 이상 판정 96건(4.80%) = 실제 이상 96건 |
| API 중단 중 송신 | 로컬 검증 | 송신 중 API를 12초 중지 → 2건 건너뛰고 계속 송신, 재기동 후 자동 로드 |
| 응답시간 측정 (요구사항 R3) | 구현 | 응답 헤더 `X-Process-Time-ms`, 송신기 p50/p95 출력 (로컬 p50 약 15ms) |
| Docker 이미지 빌드, compose 편입 | 미검증 | 이 PC에서 Docker를 실행하지 않음. ⑤와 함께 확인 |
| ①의 실제 모델로 판정 | 미착수 | 현재는 `dev/make_dummy_model.py`의 임시 모델로만 확인 |

위 수치는 개발용 임시 모델(랜덤 포레스트 50그루, 기준값 0.5)로 낸 값이며 ①의 모델 성능이 아니다.

## 파일

| 파일 | 하는 일 |
| --- | --- |
| `api/main.py` | 엔드포인트 5개, 시작 시 champion 로드(lifespan), 응답시간 헤더 |
| `api/schemas.py` | 요청·응답 스키마. E1~E29를 필드로 둬서 다른 키·음수·정답(label)을 422로 거절. Swagger 예시는 실제 블록 2개 |
| `api/model_loader.py` | `models:/hdfs-anomaly@champion`이 가리키는 버전 번호로 로드, `threshold` 태그 읽기, 다 불러온 뒤 교체 |
| `api/db.py` | `db/ops.db`의 `predictions`, `labels` 표 (명세서 8-1과 같은 열). WAL + busy_timeout. 경로는 `OPS_DB` → `DB_PATH` → `db/ops.db` 순 |
| `api/features.py` | E1~E29 순서. API 이미지는 `api/`만 담으므로 여기에 두고, ①의 목록과 같은지는 시험으로 확인한다 |
| `api/Dockerfile`, `api/requirements.txt` | API 이미지 |
| `streamer/send.py` | 일차 파일 → `/predict` 1건씩, 또는 배치 파일 → `/predict/batch`(save=true) 1,000건씩 (`--batch`). 정답은 `labels` 표에 따로 |
| `streamer/export_csv.py` | `ops.db` → 대시보드 등록용 CSV (`predictions`, `labels`, 시각은 ISO UTC `Z`) |
| `dev/make_dev_data.py` | [임시] ①의 split.py 전까지 쓸 분할 파일 (기획서 3-2와 같은 규칙) |
| `dev/make_dummy_model.py` | [임시] ①의 모델 전까지 쓸 모델을 MLflow에 등록하고 champion 지정 |
| `tests/test_api.py` | 단위 테스트 13개 (MLflow 없이 동작) |
| `tests/test_features_contract.py` | 특징 목록 계약 시험 4개 |

## 로컬 실행 (Windows PowerShell, 저장소 루트)

```powershell
python -m venv .venv
.venv/Scripts/python -m pip install -r api/requirements.txt pytest httpx

# 1) 단위 테스트
.venv/Scripts/python -m pytest tests/test_api.py -q

# 2) MLflow 서버 (아티팩트를 HTTP로 내려주는 방식)
.venv/Scripts/mlflow server --host 127.0.0.1 --port 5000 --backend-store-uri sqlite:///mlflow.db --artifacts-destination ./mlartifacts

# 3) 다른 창에서: 임시 데이터·모델 (①의 결과가 나오면 생략)
$env:MLFLOW_TRACKING_URI="http://127.0.0.1:5000"
.venv/Scripts/python dev/make_dev_data.py --matrix "<HDFS_v1 압축 푼 폴더>/preprocessed/Event_occurrence_matrix.csv"
.venv/Scripts/python dev/make_dummy_model.py

# 4) API
.venv/Scripts/python -m uvicorn api.main:app --host 127.0.0.1 --port 8000
#    → http://localhost:8000/docs 에서 Try it out

# 5) 다른 창에서: 송신 (수정안 시연 설정)
.venv/Scripts/python streamer/send.py --day 5 --rate 10 --limit 2000 --api http://localhost:8000

# 6) 대시보드 등록용 CSV
.venv/Scripts/python streamer/export_csv.py --out reports/part2 --day 5
```

## 다른 파트에 전달할 것

**① 데이터·모델 (유성원)**
- MLflow 3.x는 sklearn 모델을 기본적으로 skops 형식으로 저장한다. 랜덤 포레스트 같은 트리 모델은
  `mlflow.sklearn.log_model(..., skops_trusted_types=["sklearn.tree._tree.Tree"])`를 넣지 않으면 **등록이 실패**한다.
  이 값은 모델과 함께 저장되므로 API에서 불러올 때는 따로 설정하지 않아도 된다. (MLflow 3.18.1에서 확인)
- API는 `threshold` 버전 태그를 읽는다. 없으면 0.5.
- 입력은 E1~E29 열 이름을 가진 DataFrame으로 넣는다. 열 이름 없이 학습했다면 알려 주기.

**③ 자동화 (이어진)**
- `predictions.ts`, `labels.arrived_ts`는 UTC `YYYY-MM-DD HH:MM:SS`다. 최근 5분 집계는
  `WHERE ts >= datetime('now', '-5 minutes')`로 바로 된다.
- `/health`는 모델이 없으면 503, `/reload`는 실패하면 503을 돌려주고 이전 모델로 계속 판정한다.
- 롤백 태스크 순서: ①의 `rollback()`으로 별칭 변경 → `POST /reload`. 응답의 `changed`가 true인지 확인.

**④ 드리프트 (홍석환)**
- 판정만 필요하면 `POST /predict/batch` (최대 1,000건, 기본은 저장 안 함, `"save": true`면 저장).
- 정답은 송신기가 `labels` 표에 넣는다. `--label-delay 초`로 늦게 도착하게 할 수 있다.

**⑤ 대시보드·통합 (류지예)**
- compose의 api 서비스 예시:
  ```yaml
  api:
    build: { context: ., dockerfile: api/Dockerfile }
    environment:
      MLFLOW_TRACKING_URI: http://mlflow:5000
      OPS_DB: /app/db/ops.db
    volumes: ["./db:/app/db"]
    ports: ["8000:8000"]
    depends_on: [mlflow]
  ```
- MLflow 서버는 `--artifacts-destination`으로 아티팩트를 HTTP로 내려주게 띄워야 API 컨테이너가 모델을 받을 수 있다.
  (로컬 `./mlruns` 경로로 저장하면 다른 컨테이너에서 경로를 못 찾는다.)
- 지금 대시보드는 파일 등록 방식이라 `streamer/export_csv.py`로 만든 CSV를 등록하면 된다. 열 이름이 예시와 같다.
- `.gitignore`에 `db/`, `mlruns/`, `mlartifacts/`, `mlflow.db`, `reports/part2/` 추가를 제안한다.

## 미지 템플릿 · 깨진 입력 처리 (predict_api v2, 평가서 2-5 · 3-2)

| 입력 | 예 | 응답 | 기록 |
|---|---|---|---|
| 정상 | counts 키가 모두 E1~E29 | **200** `status="ok"` 판정 | predictions |
| 미지 템플릿 | `"E30": 2` — E+숫자 형식인데 학습 목록에 없음 | **202** `status="held"` 판정 보류 (`unknown_templates`, 참고값 `anomaly_prob_known`) | quarantine `unknown_template` |
| 깨진 입력 | 음수 · 정수 아님 · `foo`/`label` 같은 다른 키 · block_id 없음 | **422** 거절 | quarantine `invalid_input` |

- 보류·거절은 predictions 에 넣지 않아 **③ 경보율·알림에 섞이지 않는다**. 미지 템플릿 비율·건수는 quarantine 으로 계산한다 (⑤ 화면, 평가서 3-2). ④ 드리프트·재학습은 quarantine 을 읽지 않는다
- 미지 템플릿 값이 0 이면 없는 것으로 보고 판정한다. `/predict/batch` 는 `save=true` 일 때만 quarantine 에 기록
- 송신기는 202·422 를 재시도하지 않고 **판정 · 보류 · 거절 · 실패**를 따로 센다 (실패만 API 장애)

시연 (저장소 루트, data/day_XX.csv 가 있는 상태)
```
python dev/make_unknown_samples.py --day 3 --rows 600 --unknown 0.10 --broken 0.03
python streamer/send.py --file data/day_unknown.csv --rate 20
```
12/14 확인 (3일차 앞 600건, 시연용 RF 모델): 판정 522 · 보류(미지 템플릿) 60 · 거절(깨진 입력) 18 · 실패 0
→ quarantine `unknown_template` 60행 · `invalid_input` 18행, predictions 522행 (합 600)

## Day 4 실측 (`streamer/measure.py`)

```
python streamer/measure.py                 # day 1~10, /predict/batch, DB에 안 남김 (약 25초)
python streamer/measure.py --mode single   # 송신기처럼 1건씩 (응답시간 측정용, predictions 기록됨)
```

결과는 `reports/part2/measure.csv`·`measure.md`. 알림·롤백 기준은 ③과 같은 환경 변수(ALERT_RATE, ALERT_MIN_ANOMALIES, ROLLBACK_RATE)를 읽는다.

2026-12-10 실측: ① part1-model 3454f38 랜덤 포레스트 champion v1 (기준값 0.5), 로컬 MLflow + 이 API

| 일차 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 | 전체 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 실제 이상 | 3.97% | 3.63% | 1.50% | 2.97% | 5.32% | 2.14% | 1.21% | 0.90% | 1.32% | 1.73% | 2.47% |
| 판정 이상 | 3.87% | 3.63% | 1.50% | 2.99% | 5.31% | 1.93% | 0.93% | 0.69% | 1.18% | 1.73% | 2.38% |
| recall | 0.974 | 1.000 | 0.997 | 1.000 | 0.998 | 0.904 | 0.767 | 0.772 | 0.894 | 1.000 | 0.962 |

- precision 전체 0.999, f1 0.980, 230,025건 실패 0
- 알림 기준 4%: 5일차만 울림 (1일차 3.87%는 아슬아슬하게 안 울림) · 정상 모델이 롤백 기준 15%에 걸리는 날 없음
- 7·8일차 recall이 0.77로 떨어짐 → 뒤로 갈수록 놓치는 이상이 늘어남 (④ 성능 관측·재학습 근거)


## 배치 송신 (블록 단위 운영, 12/21)
④ `python -m monitoring.batches` 가 만든 `data/batches/batch_NN.csv`(BlockId, Features)와 `batch_NN_truth.csv`(BlockId, Label)를 보냅니다.
```bash
python streamer/send.py --batch 1                    # 배치 1 전체 (day = 배치 번호)
python streamer/send.py --batch 1 --only-missing     # 이미 보낸 배치에서 판정·정답이 빠진 블록만 다시
```
- 이벤트 순서(Features)를 ④ `monitoring.blocks` 의 `parse_events`·`event_counts` 로 E1~E29 횟수로 바꿉니다. E1~E29 밖의 이벤트가 있으면 오류로 멈춥니다.
- `/predict/batch` 에 1,000건씩 `save=true` 로 보내고(재시도 3번), 그 묶음의 판정을 보낸 뒤 정답을 `labels` 에 넣습니다 (Success=0, Fail=1).
- 묶음이 422 로 거절되면 그 묶음만 한 건씩 `/predict` 로 다시 보내 깨진 블록만 격리됩니다.
- 다 보낸 뒤 DB 를 다시 읽어 판정·정답이 빠진 블록을 최대 3번(`--refill`) 다시 보냅니다. 다시 보낼 때는 정답을 중복으로 넣지 않습니다.
- 끝에 `완료: predictions·labels 에 모든 블록이 있습니다` 가 나오면 종료 코드 0, 빠진 블록이 남으면 1 입니다.
- 실측 (12/21, 데모 모델 기준값 0.4, 노트북 아닌 작업 환경): 배치 1 120,000블록 약 13초, predictions·labels 각 120,000블록, ④ `monitoring.retrain_data --batch 1` 로 학습 192,000 / val 48,000 생성 확인.
- 운영 배치에서는 보류(202)가 생기지 않습니다. 배치 1~4 에 E1~E29 밖의 이벤트가 없음을 확인했고, 있으면 송신기가 보내기 전에 오류로 멈춥니다.
- 보류는 미지 템플릿 시연 파일(`dev/make_unknown_samples.py`)에서만 생기며 재학습과 무관합니다. ④ `retrain_data` 는 block_id 별 판정을 predictions 전체에서 읽으므로, 배치 송신이 끝나 있으면 시연 파일의 보류 블록도 배치 송신의 판정을 씁니다. 보류 블록용 추가 처리(A·B·C)는 하지 않습니다 (④ 의견서·② 합의 12/21).

## 시연 대조: 정상 → 실제 이상 → 미지 템플릿 → 깨진 입력 (12/21 피드백 2)
```bash
python streamer/demo_sequence.py            # 배치 1에서 단계마다 3블록, API 는 http://localhost:8000
```
- 단계마다 /predict 로 보내고, API 응답(HTTP·status·판정·모델 버전·응답 시각)과 운영 DB 기록(predictions·quarantine)을 한 표로 대조한다.
- 맨 위에 최종 모델 버전(/model)과 ③ 감시 주기(monitor_dag 와 같은 설정)를 찍는다.
- 기대: 정상·실제 이상 → 200 ok + predictions / 미지 템플릿(E30) → 202 held + quarantine unknown_template / 깨진 입력(E5=-1) → 422 + quarantine invalid_input
- 시연 블록은 `demo-` id, day 없음으로 보내서 ④ 재학습·배치 지표에 섞이지 않는다.
- 결과 파일: reports/part2/demo_sequence.md·.csv. 작업 환경 실측(12/22, 데모 모델): 12/12 일치.
