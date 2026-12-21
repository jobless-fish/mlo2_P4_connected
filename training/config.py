"""① 데이터·모델 상수 (팀 공통 명세서 v1.1 기준).

이름·경로·기준값은 여기 한 곳에서만 정한다. 다른 파트도 문자열을 직접 쓰지 말고
`from training import config as C` 로 가져다 쓴다.
※ 루트에 `common/` 패키지를 두지 않는다 (Airflow 안에서는 ③의 dags/common 과 이름이 겹침).
"""
from __future__ import annotations

import os
from pathlib import Path

# ---------------------------------------------------------------------------
# 경로 — 저장소 루트 기준. Airflow 컨테이너에서는 PROJECT_DIR=/opt/project
# ---------------------------------------------------------------------------
PROJECT_DIR = Path(os.getenv("PROJECT_DIR") or Path(__file__).resolve().parents[1])
DATA_DIR = Path(os.getenv("DATA_DIR") or PROJECT_DIR / "data")

# 원본 (Loghub HDFS_v1, Git 제외) — 최초 학습 파이프라인 기획안 기준 배치
RAW_LOG_PATH = Path(os.getenv("RAW_LOG_PATH") or DATA_DIR / "HDFS.log")            # 원본 로그 (한 줄 = 이벤트 1개)
PREPROCESSED_DIR = DATA_DIR / "preprocessed"                                        # Loghub 전처리본
RAW_MATRIX_PATH = Path(os.getenv("RAW_MATRIX_PATH") or PREPROCESSED_DIR / "Event_occurrence_matrix.csv")
RAW_TRACES_PATH = Path(os.getenv("RAW_TRACES_PATH") or PREPROCESSED_DIR / "Event_traces.csv")
TEMPLATE_FILE = Path(os.getenv("TEMPLATE_FILE") or PREPROCESSED_DIR / "HDFS.log_templates.csv")  # 템플릿 사전 29개

# 블록 단위 분할 (data_prep/hdfs/split.py). 원본 열(BlockId, Label, Type, …)을 그대로 저장한다
OCCURRENCE_SPLIT_DIR = DATA_DIR / "occurrence_split"
TRAIN_FILE = OCCURRENCE_SPLIT_DIR / "train.csv"          # 앞 TRAIN_BLOCKS 블록 = 최초 학습 범위
TEST_FILE = OCCURRENCE_SPLIT_DIR / "test.csv"            # 나머지 블록 = 운영 재생 전용 (학습·분석 금지)
TRACES_SPLIT_DIR = DATA_DIR / "traces_split"
TRACES_TRAIN_FILE = TRACES_SPLIT_DIR / "train.csv"       # 파싱 검증 기준 (블록별 이벤트 순서 Features)
TRACES_TEST_FILE = TRACES_SPLIT_DIR / "test.csv"
SPLIT_SUMMARY_NAME = "split_summary.json"

# 원본 로그 파싱 결과 (training/log_parser.py): train 블록 줄만, 한 행 = 로그 한 줄
PARSED_DIR = DATA_DIR / "parsed"
TRAIN_EVENTS_FILE = PARSED_DIR / "train_events.parquet"
PARSE_SUMMARY_FILE = PARSED_DIR / "parse_summary.json"

# 즉시 경보 규칙 (training/rules.py): 학습 구간 이상 블록에만 나온 이벤트. MLflow 아티팩트 rules.json 의 로컬 사본
RULES_DIR = DATA_DIR / "rules"
RULES_FILE = RULES_DIR / "rules.json"

# 학습 스냅샷 (DAG 가 학습 직전에 만든다): data/snapshots/<날짜>/prefix_train.parquet
SNAPSHOT_DIR = DATA_DIR / "snapshots"
SNAPSHOT_FILE_NAME = "prefix_train.parquet"

DAY_FILE_PATTERN = "day_{day:02d}.csv"                   # day_01.csv ~ day_10.csv
ANALYSIS_DIR = DATA_DIR / "analysis"
ANOMALY_TYPE_FILE = ANALYSIS_DIR / "anomaly_type.csv"    # 분석 전용 (학습 금지)
REPORT_DIR = PROJECT_DIR / "reports" / "part1"

# 팀 공용은 항상 HTTP 서버(http://mlflow:5000). 값이 없을 때만 개인 개발용 SQLite.
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI") or f"sqlite:///{(PROJECT_DIR / 'mlflow.db').as_posix()}"
EXPERIMENT_NAME = os.getenv("MLFLOW_EXPERIMENT_NAME", "hdfs-anomaly")

# ---------------------------------------------------------------------------
# 데이터 규칙 (명세서 4장)
# ---------------------------------------------------------------------------
RAW_ID_COLUMN = "BlockId"
RAW_LABEL_COLUMN = "Label"
RAW_ANOMALY_VALUE = "Fail"
RAW_TYPE_COLUMN = "Type"            # 정답 누수 열: 특징으로 절대 사용 금지

ID_COLUMN = "block_id"
SEQ_COLUMN = "seq"                  # 원본 행 번호 = 시간 순서
LABEL_COLUMN = "label"              # 0 = 정상, 1 = 이상
DAY_COLUMN = "day"
FEATURES: list[str] = [f"E{i}" for i in range(1, 30)]   # E1 ~ E29, 모델 입력 순서
FORBIDDEN_FEATURES = {RAW_TYPE_COLUMN, RAW_LABEL_COLUMN, RAW_ID_COLUMN,
                      ID_COLUMN, SEQ_COLUMN, LABEL_COLUMN, DAY_COLUMN, "anomaly_type"}

TRAIN_BLOCKS = 120_000              # 앞 120,000 블록(약 20.9%) 학습, 나머지 테스트 (data_prep/hdfs/split.py)
TRAIN_RATIO = 0.6                   # (이전 분할) 앞 60% 학습, 뒤 40% 운영(10일치) — split.py 는 더 이상 쓰지 않음
N_DAYS = 10
VALID_RATIO = 0.2                   # 학습 구간 안에서 시간순 8:2 검증
RANDOM_STATE = 42

# ---------------------------------------------------------------------------
# 로그 단위 파이프라인 이름 (최초 학습 파이프라인 기획안 12/16). 값은 초안이며 팀 확정 전
# ---------------------------------------------------------------------------
UNKNOWN_EVENT = "E_UNK"             # 29개 템플릿 어디에도 맞지 않는 로그 줄
TEMPLATE_DICT_NAME = "template_dict_v1"   # 사전 파일 + 정규식 묶음. 버전 값은 파일 해시
TABLE_RAW_LOGS = "raw_logs"         # ops.db 원본 층: 로그 한 줄 = 한 행
TABLE_BLOCK_STATE = "block_state"   # ops.db 집계 층: 블록 하나 = 한 행
BLOCK_STATUS_OPEN = "open"
BLOCK_STATUS_CLOSED = "closed"
N_EVENTS_COLUMN = "n_events"        # 지금까지 들어온 E1~E29 로그 수 (E_UNK 는 세지 않음: 학습 데이터에 0건)
ELAPSED_COLUMN = "elapsed_sec"      # 그 블록 첫 로그 ts 부터 지금 로그 ts 까지 초
WEIGHT_COLUMN = "weight"            # 스냅샷에서 같은 (특징, 정답) 행을 합친 개수
SPLIT_COLUMN = "split"              # 스냅샷 행의 구간: learn(앞 96,000블록) / valid(뒤 24,000블록)
SPLIT_LEARN, SPLIT_VALID = "learn", "valid"
PREFIX_CUTS = "all"                 # 기획안 v2·v3: 모든 로그 시점 + 중복 가중치 (결정 #9). MLflow param prefix_cuts
STREAM_FEATURES: list[str] = FEATURES + [N_EVENTS_COLUMN, ELAPSED_COLUMN]   # 중간 시점 모델 입력 (FEATURES 는 그대로)
# 블록 종료·무로그 규칙 (training/block_rules.py, 기획안 「블록 종료 기준」, 결정 #3·#4·#5). 시계는 로그 ts
WRITE_DONE_EVENT, WRITE_DONE_COUNT = "E26", 3      # 쓰기 완료: addStoredBlock blockMap updated 3회
DELETE_DONE_EVENT, DELETE_DONE_COUNT = "E21", 3    # 삭제 완료: Deleting block 3회
WRITE_SILENCE_SEC = 600             # 쓰기 미완료 블록이 이 시간 무로그 → 이상 경보 + 닫기 (Type 3)
BLOCK_CLOSE_SEC = 1800              # 삭제 완료 블록이 이 시간 무로그 → 닫기 (train: 3번째 E21 뒤 공백 최대 1,109초)
IDLE_CLOSE_SEC = 86_400             # 쓰기 완료~삭제 전 블록이 이 시간 무로그 → 정리용 닫기 (블록 안 최대 공백 13.8시간)

# ---------------------------------------------------------------------------
# 모델 레지스트리 규칙 (명세서 5장)
# ---------------------------------------------------------------------------
MODEL_NAME = os.getenv("MODEL_NAME", "hdfs-anomaly")
ALIAS_CHALLENGER = "challenger"     # 요구사항의 Staging
ALIAS_CHAMPION = "champion"         # 요구사항의 Production
ALIAS_PREVIOUS = "previous"         # 직전 champion (롤백 대상)

TAG_THRESHOLD = "threshold"         # ② API 가 판정 기준으로 읽음
TAG_MODEL_TYPE = "model_type"
TAG_STATUS = "status"               # champion / previous / archived / rejected / rolled_back
TAG_GATE_RESULT = "gate_result"     # passed / rejected / forced
TAG_GATE_REASON = "gate_reason"     # gate() 가 기록, ③ 거부 알림이 읽음
TAG_SELECTED_FROM = "selected_from"   # 최초 모델을 고른 비교 실행의 run_id (training.compare --register)
TAG_BAD_MODEL = "bad_model"         # 시연용이면 "true"
TAG_COPIED_FROM = "copied_from"
# 버전이 왜 생겼는지 (같은 모델 종류라도 v1, v2, v3 … 로 나뉘는 기준). 대시보드·MLflow 화면용
TAG_VERSION_REASON = "version_reason"   # 사람이 읽는 한 줄: 새 데이터 재학습 / 모델 비교 / 게이트 시험 / 시연용 …
TAG_TRIGGER = "trigger"                 # manual / airflow:<dag_id> / demo
TAG_DATA_VERSION = "data_version"       # 학습 파일 지문 (행 수 + 해시 앞 8자리). 바뀌었으면 데이터가 달라진 것
TAG_BASE_CHAMPION = "base_champion"     # 학습할 때의 champion 버전 (비교 기준)
# 재학습 데이터 폴더 (④ monitoring.retrain_data 가 만든다). 드리프트 재학습에서만 쓰고 최초 학습은 train.csv 를 쓴다
RETRAIN_LEARN_NAME, RETRAIN_VAL_NAME, RETRAIN_SUMMARY_NAME = "learn.csv", "val.csv", "summary.json"
RETRAIN_TRACE_COLUMN = "Features"       # 이벤트 순서 원문. ④ 의 드리프트 기준용이라 학습에서는 읽지 않는다
TAG_RETRAIN_DIR = "retrain_dir"         # 재학습 폴더 (DATA_DIR 기준 상대 경로). 최초 학습은 "none". 게이트가 이 폴더의 val.csv 로 채점
TAG_TRAIN_UNTIL_DAY = "train_until_day" # 재학습에 넣은 마지막 운영 일차 ("none" = train.csv 만). 게이트가 같은 구간으로 채점

METRICS = ("precision", "recall", "f1", "pr_auc", "alerts_per_1k")   # MLflow metrics 이름 (접두사 없음)
EXTRA_METRICS = ("mcc", "false_alerts_per_1k_normal")            # 추가 기록 (불균형에 강한 한 숫자, -1~1). 게이트·대시보드 등록 파일 열은 그대로

# 로그 단위 학습에서 더 남길 MLflow 항목 (기획안 "MLflow 기록 항목")
TAG_TEMPLATE_DICT_VERSION = "template_dict_version"   # 템플릿 사전 파일 해시
TAG_TRAIN_RANGE = "train_range"                       # train_blocks_0_119999 또는 재학습 때 추가한 범위
PARAM_PREFIX_CUTS = "prefix_cuts"
PARAM_BLOCK_CLOSE_SEC = "block_close_sec"
STREAM_METRICS = ("block_recall", "block_precision", "block_f1",
                  "detect_delay_logs_p50", "detect_delay_sec_p50",
                  "false_alerts_per_1k_normal", "alerts_per_day", "cost")   # 검증 블록을 로그 단위로 재생해 계산 (stream_eval)
STREAM_THRESHOLDS = (0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9)   # 임계값 비교 (기획안 「임계값 선정」)
COST_FN_WEIGHT = 10                 # 비용 = 미탐 × 10 + 오탐 (결정 #11 초안). 5·20 으로 민감도 확인
COST_FN_WEIGHTS_SENSITIVITY = (5, 10, 20)
GATE_MAX_FALSE_ALERTS_PER_1K_NORMAL = 40.0   # 게이트의 경보 예산 (블록·로그 단위 공통): 정상 블록 1,000개당 오경보 (결정 #7 초안)
GATE_STREAM_F1_TOLERANCE = 0.0      # block_f1 >= champion - 허용오차
GATE_DELAY_TOLERANCE_LOGS = 0.0     # detect_delay_logs_p50 <= champion + 허용오차 (기획안: 나빠지지 않음)
GATE_MIN_BLOCK_F1_FIRST = 0.0       # champion 이 없는 첫 학습의 최소 block_f1 (팀 결정 전 0)
TAG_PIPELINE = "pipeline"           # 로그 단위 모델이면 "stream" (기존 완성 블록 모델은 태그 없음)
ARTIFACT_TEMPLATE_DIR = "template_dict"   # template_dict/HDFS.log_templates.csv, regex.json
ARTIFACT_REGEX = "regex.json"
ARTIFACT_RULES = "rules.json"             # 즉시 경보 이벤트 목록

DEFAULT_THRESHOLD = 0.4             # 12/14 0.5 → 0.4 (16장 #17, 검증 구간 비용 최소). 새 버전 태그 threshold 로 ② 에 전달
DEFAULT_MODEL_TYPE = "random_forest"
MODEL_TYPE_AUTO = "auto"            # 지금 champion 과 같은 종류로 학습 (재학습용). champion 이 없으면 DEFAULT_MODEL_TYPE
MODEL_TYPES = ("logreg", "random_forest", "xgboost", "isolation_forest")
# ② API·Airflow 이미지가 불러올 수 있는 모델만 champion 이 될 수 있다.
# xgboost(별도 라이브러리)·isolation_forest(① 래퍼)는 비교 실험 전용 → 게이트가 자동 거부
SERVING_MODEL_TYPES = ("logreg", "random_forest")

GATE_F1_TOLERANCE = 0.0             # challenger F1 >= champion F1 - 허용오차
GATE_PROMOTE = "promote"
GATE_REJECT = "reject"

BAD_MODEL_MODE = "threshold"        # 시연용 나쁜 모델: threshold(기본) / shuffled (명세서 16장 #12)
BAD_MODEL_THRESHOLD = 0.0           # 0.0 → 모든 블록 경보, 1~10일차 모두 ③ 롤백 기준(15%) 초과
