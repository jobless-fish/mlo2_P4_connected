#!/usr/bin/env bash
# 서버에서 실제 Slack 으로 [이상]·[롤백] 알림을 받아 본다 (dags/common/slacklive.py, ③).
#
#   sudo bash dags/slacklive_server.sh            # 저장소 폴더에서. 처음에는 웹훅 주소를 물어본다 (입력은 화면에 안 보임)
#   sudo bash dags/slacklive_server.sh --reset    # 웹훅 주소를 다시 넣는다
#   sudo bash dags/slacklive_server.sh --repeat 10   # 10번 돌려 중앙값 (약 30분, 알림 40건)
#
# 같은 서버의 다른 서비스(뷰엉이 허브 등)에 영향을 주지 않게
#   - Docker 를 쓰지 않고, 파이썬·패키지는 모두 이 폴더 안(.slacklive/, 약 1GB)에만 둔다. 포트도 열지 않는다 (127.0.0.1 만)
#   - 시작 전에 남은 메모리·디스크를 보고, 모자라면 시작하지 않는다
#   - systemd 로 메모리 상한 1GB·낮은 CPU 우선순위를 건다. 넘으면 이 시연만 멈춘다
# 지울 때: 이 저장소 폴더만 지우면 된다.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
REPEAT=1; if [ "${1:-}" = "--repeat" ]; then REPEAT=${2:-10}; fi

NEED_MEM_MB=${NEED_MEM_MB:-1000}
NEED_DISK_MB=${NEED_DISK_MB:-2500}
ENV_FILE=$PWD/.env
TOOLS=$PWD/.slacklive

envget() { [ -f "$ENV_FILE" ] && grep -E "^$1=" "$ENV_FILE" | tail -1 | cut -d= -f2- | tr -d '\r" ' || true; }

echo "== 1/4 서버 여유 확인"
mem=$(awk '/^MemAvailable|^SwapFree/{s+=$2}END{print int(s/1024)}' /proc/meminfo)
disk=$(df -Pm . | awk 'NR==2{print $4}')
echo "남은 메모리(스왑 포함) ${mem}MB · 남은 디스크 ${disk}MB"
if [ "$mem" -lt "$NEED_MEM_MB" ]; then
  echo "메모리가 모자라 시작하지 않았습니다 (${NEED_MEM_MB}MB 필요). 이 화면을 붙여 주세요."; exit 3
fi
if [ ! -x "$TOOLS/venv/bin/python" ] && [ "$disk" -lt "$NEED_DISK_MB" ]; then
  echo "디스크가 모자라 시작하지 않았습니다 (${NEED_DISK_MB}MB 필요). 이 화면을 붙여 주세요."; exit 3
fi

echo "== 2/4 Slack 웹훅"
if [ "${1:-}" = "--reset" ] || { [ -z "$(envget SLACK_WEBHOOK_URL)" ] && [ -z "$(envget SLACK_WEBHOOK_ALERTS)" ]; }; then
  read -rsp "웹훅 주소를 붙여 넣고 Enter (화면에 보이지 않습니다): " hook; echo
  hook=$(printf %s "$hook" | tr -d '\r" ')
  if [[ ! "$hook" =~ ^https://hooks\.slack\.com/services/[A-Za-z0-9]+/[A-Za-z0-9]+/[A-Za-z0-9]+$ ]]; then
    echo "https://hooks.slack.com/services/ 로 시작하는 주소가 아닙니다. 저장하지 않았습니다."; exit 2
  fi
  touch "$ENV_FILE"
  { grep -v '^SLACK_WEBHOOK_' "$ENV_FILE" || true; printf 'SLACK_WEBHOOK_URL=%s\n' "$hook"; } > "$ENV_FILE.new"
  mv "$ENV_FILE.new" "$ENV_FILE"
  chmod 600 "$ENV_FILE"
  echo "저장했습니다: $ENV_FILE (관리자만 읽을 수 있음)"
else
  echo ".env 에 이미 있습니다 (바꾸려면 --reset)"
fi
for k in SLACK_WEBHOOK_URL SLACK_WEBHOOK_ALERTS SLACK_WEBHOOK_PIPELINE; do export "$k=$(envget $k)"; done

echo "== 3/4 파이썬과 패키지 (처음 한 번만, 몇 분)"
export UV_CACHE_DIR=$TOOLS/cache UV_PYTHON_INSTALL_DIR=$TOOLS/python
if [ ! -f "$TOOLS/ready" ] || ! cmp -s api/requirements.txt "$TOOLS/ready"; then
  mkdir -p "$TOOLS"
  [ -x "$TOOLS/uv" ] || curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR="$TOOLS" UV_NO_MODIFY_PATH=1 sh >/dev/null
  "$TOOLS/uv" venv -q --clear --python 3.11 "$TOOLS/venv"
  UV_CONCURRENT_INSTALLS=1 nice -n 15 "$TOOLS/uv" pip install -q --python "$TOOLS/venv/bin/python" -r api/requirements.txt
  rm -rf "$UV_CACHE_DIR"
  cp api/requirements.txt "$TOOLS/ready"
fi
echo "준비됨"

echo "== 4/4 시연 (한 번에 약 3분 × ${REPEAT}회)"
export PYTHONUTF8=1 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONWARNINGS=ignore GIT_PYTHON_REFRESH=quiet
GIT_COMMIT=$(git -c safe.directory="$PWD" rev-parse --short HEAD 2>/dev/null || true); export GIT_COMMIT
run=("$TOOLS/venv/bin/python" dags/common/slacklive.py --repeat "$REPEAT" ${SLACKLIVE_ARGS:-})
if [ -d /run/systemd/system ] && [ "$(id -u)" = 0 ]; then
  exec systemd-run --scope --quiet -p MemoryMax=1G -p CPUWeight=20 nice -n 10 "${run[@]}"
fi
echo "(systemd 가 없어 메모리 상한 없이 돕니다)"
exec nice -n 10 "${run[@]}"
