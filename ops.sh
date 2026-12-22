#!/usr/bin/env bash
set +x
set -euo pipefail
ROOT=/srv/hdfs-ops
if [[ "$(pwd -P)" != "$ROOT" ]]; then
  echo "저장소를 $ROOT 에 두고 그 디렉터리에서 실행하세요." >&2
  exit 1
fi
if [[ ! -f .env ]]; then
  echo 'cp deploy/server.env.example .env 후 서버 설정을 입력하세요.' >&2
  exit 1
fi
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
SUDO=()
if [[ "$EUID" != 0 ]]; then SUDO=(sudo); fi
kube() { k3s kubectl "$@"; }
compose() { AIRFLOW_IMAGE_NAME=hdfs-airflow:team docker compose -f compose.airflow.yml "$@"; }
helper() { python3 -m dashboard.server_ops "$@"; }
install_server() {
  if ! grep -qi ubuntu /etc/os-release; then echo '주의: Ubuntu 22.04/24.04 기준 구성입니다.'; fi
  command -v docker >/dev/null || { echo 'Docker Engine·Compose 플러그인을 먼저 설치하세요.'; return 1; }
  "${SUDO[@]}" apt-get update
  "${SUDO[@]}" apt-get install -y acl curl
  if ! command -v k3s >/dev/null; then
    curl -sfL https://get.k3s.io | "${SUDO[@]}" env INSTALL_K3S_EXEC='--write-kubeconfig-mode 644 --disable traefik' sh -
  fi
  mkdir -p db data reports mlflow storage/dashboard .ops
  "${SUDO[@]}" chgrp 0 db reports storage/dashboard
  "${SUDO[@]}" chmod 2775 db reports storage/dashboard
  "${SUDO[@]}" setfacl -d -m u::rwx,g::rwx,o::rx db reports storage/dashboard
  for file in db/ops.db db/ops.db-wal db/ops.db-shm; do
    if [[ -f "$file" ]]; then "${SUDO[@]}" chgrp 0 "$file"; "${SUDO[@]}" chmod 664 "$file"; fi
  done
  "${SUDO[@]}" systemctl enable docker k3s
  if [[ "$(uname -m)" == aarch64 && -z "$(helper value MAILHOG_IMAGE)" ]]; then
    echo '.env MAILHOG_IMAGE=axllent/mailpit:v1.21 를 설정하세요.'
  fi
  if [[ "$(awk '/MemTotal/{print $2}' /proc/meminfo)" -lt 6291456 ]]; then
    echo '메모리 6GB 미만: AIRFLOW_WEB_WORKERS=2, 스왑 4GB 준비를 권장합니다.'
  fi
  helper check
  for file in data/occurrence_split/train.csv data/traces_split/train.csv data/batches/batch_{01..04}.csv data/batches/batch_{01..04}_truth.csv; do
    [[ -f "$file" ]] || echo "데이터 준비 필요: $file (①·④ 담당)"
  done
}
up() {
  helper check
  for file in data/occurrence_split/train.csv data/traces_split/train.csv data/batches/batch_{01..04}.csv data/batches/batch_{01..04}_truth.csv; do
    [[ -f "$file" ]] || { echo "필수 데이터 없음: $file (①·④ 준비 필요)"; return 1; }
  done
  mkdir -p .ops
  local image dockerfile id old changed='' version fingerprint previous imported
  version=$(helper value EVIDENTLY_VERSION)
  docker build -t hdfs-airflow:team -f dashboard/Dockerfile.airflow --build-arg "EVIDENTLY_VERSION=$version" .
  for image in api mlflow dashboard; do
    case "$image" in
      api) dockerfile=api/Dockerfile ;;
      mlflow) dockerfile=dashboard/Dockerfile.mlflow ;;
      dashboard) dockerfile=dashboard/Dockerfile ;;
    esac
    docker build -t "hdfs-$image:team" -f "$dockerfile" .
    id=$(docker image inspect -f '{{.Id}}' "hdfs-$image:team")
    old=$(cat ".ops/$image.id" 2>/dev/null || true)
    imported=$("${SUDO[@]}" k3s ctr images list -q)
    if [[ "$id" != "$old" ]] || ! grep -qx "docker.io/library/hdfs-$image:team" <<< "$imported"; then
      docker save "hdfs-$image:team" | "${SUDO[@]}" k3s ctr images import -
      changed="$changed $image"
    fi
  done
  kube apply -f k8s/namespace.yaml
  fingerprint=$(helper fingerprint)
  previous=$(cat .ops/dashboard.sha256 2>/dev/null || true)
  helper secret k3s kubectl
  helper config k3s kubectl
  kube apply -k k8s
  # 성공한 롤아웃 뒤에만 ID를 저장하므로 중간 실패 후 재시도할 수 있다.
  for image in api mlflow dashboard; do
    if [[ " $changed " == *" $image "* ]] || [[ "$image" == dashboard && "$fingerprint" != "$previous" ]]; then
      kube rollout restart "deployment/$image" -n hdfs
    fi
    kube rollout status "deployment/$image" -n hdfs --timeout=180s
    docker image inspect -f '{{.Id}}' "hdfs-$image:team" > ".ops/$image.id"
  done
  printf '%s\n' "$fingerprint" > .ops/dashboard.sha256
  compose up -d
  local ready=0
  for ((attempt=0; attempt<90; attempt++)); do
    if [[ "$(docker inspect -f '{{.State.Health.Status}}' "$(compose ps -q airflow-scheduler)" 2>/dev/null || true)" == healthy ]]; then ready=1; break; fi
    sleep 2
  done
  [[ "$ready" == 1 ]] || { echo 'Airflow 준비 대기 시간 초과'; return 1; }
  for dag in monitor_dag drift_dag train_dag cleanup_dag export_dag; do
    compose exec -T airflow-scheduler airflow dags unpause "$dag"
  done
}
status() {
  kube get pods,cronjobs -n hdfs
  kube get jobs -n hdfs --sort-by=.metadata.creationTimestamp
  local pair port path code
  for pair in 30800:/health 30500:/health 30851:/_stcore/health; do
    port=${pair%%:*}; path=${pair#*:}
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 -H "Host: localhost:$port" "http://127.0.0.1:$port$path" || true)
    if [[ "$port:$code" == 30800:503 ]]; then echo 'API 503: 실행 중, 모델 준비 전'; else echo "$port HTTP $code"; fi
  done
  compose ps
  helper status
  helper check
}
logs() {
  case "${1:-}" in
    api|mlflow|dashboard) kube logs -n hdfs "deployment/$1" --tail=100 ;;
    replay)
      local job
      job=$(kube get jobs -n hdfs -l app=replay --sort-by=.metadata.creationTimestamp -o 'jsonpath={.items[-1:].metadata.name}')
      [[ -n "$job" ]] || { echo '재생 작업 기록 없음'; return; }
      kube logs -n hdfs "job/$job" --tail=100 ;;
    airflow) compose logs --tail=100 airflow-scheduler ;;
    *) echo 'logs api|mlflow|dashboard|replay|airflow'; return 1 ;;
  esac
}
main() {
  case "${1:-}" in
    install) install_server ;;
    up) up ;;
    status) status ;;
    update) git pull --ff-only; up ;;
    logs) logs "${2:-}" ;;
    train) compose exec -T airflow-scheduler airflow dags trigger train_dag ;;
    bad-model) compose exec -T airflow-scheduler python /opt/project/dags/common/jobs.py bad-model ;;
    d1) compose exec -T airflow-scheduler python /opt/project/dags/common/jobs.py export ;;
    *) echo './ops.sh install|up|status|update|logs|train|bad-model|d1'; return 1 ;;
  esac
}
main "$@" 2>&1 | helper redact
