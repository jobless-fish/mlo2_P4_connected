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
CUT_COLUMN = "cut"                  # 스냅샷 행의 자른 시점 (로그 k개째, 또는 "last")
N_EVENTS_COLUMN = "n_events"        # 지금까지 들어온 로그 수
ELAPSED_COLUMN = "elapsed_sec"      # 첫 로그부터 경과 초
PREFIX_CUTS: tuple = (1, 2, 3, 5, 8, 13, 21, "last")
BLOCK_CLOSE_SEC = 1800              # 마지막 로그 뒤 이 시간 동안 새 로그가 없으면 closed (Type 4 간격 최대 692초보다 길게)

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
TAG_BAD_MODEL = "bad_model"         # 시연용이면 "true"
TAG_COPIED_FROM = "copied_from"
# 버전이 왜 생겼는지 (같은 모델 종류라도 v1, v2, v3 … 로 나뉘는 기준). 대시보드·MLflow 화면용
TAG_VERSION_REASON = "version_reason"   # 사람이 읽는 한 줄: 새 데이터 재학습 / 모델 비교 / 게이트 시험 / 시연용 …
TAG_TRIGGER = "trigger"                 # manual / airflow:<dag_id> / demo
TAG_DATA_VERSION = "data_version"       # 학습 파일 지문 (행 수 + 해시 앞 8자리). 바뀌었으면 데이터가 달라진 것
TAG_BASE_CHAMPION = "base_champion"     # 학습할 때의 champion 버전 (비교 기준)
TAG_TRAIN_UNTIL_DAY = "train_until_day" # 재학습에 넣은 마지막 운영 일차 ("none" = train.csv 만). 게이트가 같은 구간으로 채점

METRICS = ("precision", "recall", "f1", "pr_auc", "alerts_per_1k")   # MLflow metrics 이름 (접두사 없음)
EXTRA_METRICS = ("mcc",)            # 추가 기록 (불균형에 강한 한 숫자, -1~1). 게이트·대시보드 등록 파일 열은 그대로

# 로그 단위 학습에서 더 남길 MLflow 항목 (기획안 "MLflow 기록 항목")
TAG_TEMPLATE_DICT_VERSION = "template_dict_version"   # 템플릿 사전 파일 해시
TAG_TRAIN_RANGE = "train_range"                       # train_blocks_0_119999 또는 재학습 때 추가한 범위
PARAM_PREFIX_CUTS = "prefix_cuts"
PARAM_BLOCK_CLOSE_SEC = "block_close_sec"
STREAM_METRICS = ("block_recall", "block_precision", "block_f1",
                  "detect_delay_logs_p50", "detect_delay_sec_p50")   # 검증 블록을 로그 단위로 재생해 계산
ARTIFACT_TEMPLATE_DIR = "template_dict"   # template_dict/HDFS.log_templates.csv, regex.json
ARTIFACT_REGEX = "regex.json"
ARTIFACT_RULES = "rules.json"             # 즉시 경보 이벤트 목록

DEFAULT_THRESHOLD = 0.4             # 12/14 0.5 → 0.4 (16장 #17, 검증 구간 비용 최소). 새 버전 태그 threshold 로 ② 에 전달
DEFAULT_MODEL_TYPE = "random_forest"
MODEL_TYPES = ("logreg", "random_forest", "xgboost", "isolation_forest")
# ② API·Airflow 이미지가 불러올 수 있는 모델만 champion 이 될 수 있다.
# xgboost(별도 라이브러리)·isolation_forest(① 래퍼)는 비교 실험 전용 → 게이트가 자동 거부
SERVING_MODEL_TYPES = ("logreg", "random_forest")

GATE_MAX_ALERTS_PER_1K = 40.0       # 경보 예산
GATE_F1_TOLERANCE = 0.0             # challenger F1 >= champion F1 - 허용오차
GATE_PROMOTE = "promote"
GATE_REJECT = "reject"

BAD_MODEL_MODE = "threshold"        # 시연용 나쁜 모델: threshold(기본) / shuffled (명세서 16장 #12)
BAD_MODEL_THRESHOLD = 0.0           # 0.0 → 모든 블록 경보, 1~10일차 모두 ③ 롤백 기준(15%) 초과
