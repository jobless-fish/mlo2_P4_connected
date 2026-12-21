#!/usr/bin/env bash
# 서버에서 Airflow 전체 흐름을 한 번 돌리고 같은 실행 기록으로 남긴다 (피드백 1차 최우선, ③).
#
#   최초 모델(없을 때만) → 배치 1 송신 → drift_dag 감지 → train_dag(drift__…) 정답 대기·학습·심사·승격/거부·API 확인
#   → 나쁜 모델 강제 투입 → 배치 2 앞부분 송신 → monitor_dag 롤백 → API 버전 복귀
#   기록: reports/fullrun/<시각>/RUN.md (DAG Run ID·알림·채널별 도착·메일함 받은 시각·API 버전 변화)
#
# 사용 (서버, 저장소 폴더에서):
#   bash dags/fullrun_server.sh                      # 기본
#   LABEL="서버 시연 리허설" bash dags/fullrun_server.sh
#
# 주의: 운영 champion 이 바뀐다 (배치 1 재학습 승격 → 나쁜 모델 → 롤백). 시연 전 리허설 때만 돌린다.
#       끝나면 monitor·drift·train DAG 의 켜짐/꺼짐은 실행 전 상태로 되돌린다.
#       비밀번호·웹훅은 화면·기록에 남기지 않는다 (.env 에서 읽어 환경 변수로만 넘김).
set -euo pipefail

REPO=${REPO:-$(cd "$(dirname "$0")/.." && pwd)}
cd "$REPO"
ENV_FILE=${ENV_FILE:-$REPO/.env}
envget() { [ -f "$ENV_FILE" ] && grep -E "^$1=" "$ENV_FILE" | tail -1 | cut -d= -f2- | tr -d '\r' || true; }

AIRFLOW_URL=${AIRFLOW_URL:-http://$(envget AIRFLOW_BIND_ADDRESS | grep . || echo 127.0.0.1):$(envget AIRFLOW_PORT | grep . || echo 8080)}
API=${API:-http://127.0.0.1:30800}
MAILBOX=${MAILBOX:-http://$(envget MAILHOG_BIND_ADDRESS | grep . || echo 127.0.0.1):$(envget MAILHOG_PORT | grep . || echo 8025)}
COMPOSE=${COMPOSE:-docker compose -f compose.airflow.yml}
PY=${PY:-$COMPOSE exec -T -w /opt/project airflow-scheduler python}
SEND_DIR=${SEND_DIR:-$REPO/data/send}
STAMP=$(date -u +%Y%m%dT%H%M%S)
OUT=${OUT:-$REPO/reports/fullrun/$STAMP}
LABEL=${LABEL:-서버 $(hostname) $STAMP}

export AIRFLOW_USER=${AIRFLOW_USER:-$(envget AIRFLOW_ADMIN_USER | grep . || echo airflow)}
export AIRFLOW_PASSWORD=${AIRFLOW_PASSWORD:-$(envget AIRFLOW_ADMIN_PASSWORD)}
[ -n "$AIRFLOW_PASSWORD" ] || { echo "AIRFLOW_ADMIN_PASSWORD 가 $ENV_FILE 에 없습니다 (또는 AIRFLOW_PASSWORD 로 넘기세요)"; exit 2; }

echo "== 확인: Airflow $AIRFLOW_URL · API $API · 메일함 $MAILBOX"
curl -fsS -o /dev/null -u "$AIRFLOW_USER:$AIRFLOW_PASSWORD" "$AIRFLOW_URL/api/v1/dags?limit=1" \
  || { echo "Airflow REST 에 들어가지 못했습니다 (주소·계정)"; exit 2; }
curl -fsS -o /dev/null "$API/model" || curl -sS -o /dev/null -w "API /model %{http_code} (최초 모델이 없으면 503, 계속합니다)\n" "$API/model" || true
$PY -c "print('컨테이너 파이썬 OK')" || { echo "Airflow 컨테이너 안 파이썬을 못 씁니다: $PY"; exit 2; }

# 송신 파일: ④ 배치 파일과 같은 블록의 E1~E29 (② 송신기에 --batch 가 생기면 필요 없음)
if [ ! -f "$SEND_DIR/day_01.csv" ] || [ ! -f "$SEND_DIR/day_02.csv" ]; then
  [ -f data/batches/batches.json ] && [ -f data/occurrence_split/test.csv ] \
    || { echo "data/batches/batches.json·data/occurrence_split/test.csv 가 없습니다 (①·④ 데이터 준비 먼저)"; exit 2; }
  python3 dags/common/sendfiles.py data "$SEND_DIR" --batch 1 --batch 2
fi

# ② 송신기용 파이썬 (pandas·requests 만 필요). 서버 기본 파이썬에 없으면 작은 가상환경을 만든다
SEND_PY=${SEND_PY:-}
if [ -z "$SEND_PY" ]; then
  if python3 -c "import pandas, requests" 2>/dev/null; then
    SEND_PY=python3
  else
    [ -x .venv-fullrun/bin/python ] || { python3 -m venv .venv-fullrun && .venv-fullrun/bin/pip install -q pandas requests; }
    SEND_PY=$REPO/.venv-fullrun/bin/python
  fi
fi

mkdir -p "$OUT"
echo "== 실행: 기록 $OUT"
set +e
python3 dags/common/fullrun.py \
  --airflow "$AIRFLOW_URL" --api "$API" --ops-db "${OPS_DB_FILE:-$REPO/db/ops.db}" \
  --send-dir "$SEND_DIR" --out "$OUT" --py "$PY" --send-python "$SEND_PY" \
  --mailbox "$MAILBOX" --label "$LABEL" \
  --drift-limit "${DRIFT_LIMIT:-2400}" --train-limit "${TRAIN_LIMIT:-3600}" --rollback-limit "${ROLLBACK_LIMIT:-900}" \
  ${FULLRUN_ARGS:-} 2>&1 | tee "$OUT/console.log"
status=${PIPESTATUS[0]}
set -e
echo "== 끝 (종료 코드 $status): $OUT/RUN.md"
exit "$status"
