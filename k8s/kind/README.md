# ② API 쿠버네티스 시연 (kind, 추가 시연용)

> **Windows + Docker Desktop 이면 kind 없이** [desktop/README.md](desktop/README.md) 를 따른다 (Docker Desktop 내장 쿠버네티스, 시연용 모델 파일 사용).

> 24시간 서버(k3s) 운영 설정은 ⑤ 의 `k8s/` (`kustomization.yaml`, `api.yaml` …) 가 기준이다. 이 폴더(`k8s/kind/`)는 내 PC 에서 kind 로 자가 치유·롤링 업데이트를 보여 주는 시연 전용이라 서로 겹치지 않는다.

필수 기능은 compose 로 돌린다. 여기서는 **② API 만** 쿠버네티스(kind, 노드 1대)에 올려
"파드가 죽어도 알아서 다시 살아난다", "새 버전을 서비스 중단 없이 바꾼다"를 보여 준다.
MLflow·Airflow·대시보드·ops.db 는 compose 의 것을 그대로 쓴다.

```
내 PC
├─ docker compose : mlflow(5000) · api(8000) · dashboard(8501) · airflow(8080) · ./db/ops.db
└─ kind 클러스터 (노드 1대, 이름 hdfs)
     └─ hdfs-api 파드 ×2  ──▶ http://localhost:8001
          · 모델: compose 의 mlflow (노드를 compose 네트워크에 연결)
          · DB  : 같은 ./db/ops.db (노드 1대라 SQLite 그대로)
```

## 준비물
- Docker Desktop (WSL2), 저장소 루트에서 `docker compose up -d` 로 mlflow 가 떠 있고 champion 이 등록된 상태
- [kind](https://kind.sigs.k8s.io/docs/user/quick-start/#installation), kubectl
- WSL2 터미널에서 실행 권장 (경로가 `/home/...` 형식이라 설정이 쉽다)

## 1. 클러스터 만들기
`k8s/kind/kind-config.yaml` 의 `hostPath` 를 **내 저장소의 db 폴더 절대 경로**로 바꾼 뒤:
```bash
kind create cluster --config k8s/kind/kind-config.yaml      # 클러스터 이름: hdfs
kubectl get nodes                                       # hdfs-control-plane  Ready
```

## 2. API 이미지 넣기
```bash
docker build -f api/Dockerfile -t hdfs-api:local .
kind load docker-image hdfs-api:local --name hdfs       # 인터넷에서 받지 않고 내 PC 이미지를 클러스터에 넣는다
```

## 3. 노드를 compose 네트워크에 연결
파드가 compose 의 `mlflow` 를 이름으로 찾게 한다. (⑤ compose 의 MLflow 는 `mlflow:5000` 주소만 허용)
```bash
docker network ls                                       # compose 네트워크 이름 확인 (보통 <폴더이름>_default)
docker network connect <compose네트워크> hdfs-control-plane
```

## 4. 배포
```bash
kubectl apply -f k8s/kind/api.yaml
kubectl get pods -w                                     # hdfs-api-xxxx 2개가 READY 1/1 이 될 때까지 (Ctrl+C)
curl -i http://localhost:8001/health                    # {"status":"ok", ... "model_version": "..."}  X-Served-By: hdfs-api-...
```
READY 가 0/1 에 머물면 모델을 못 불러온 것이다 → 아래 "막힐 때".

## 시연 순서 (발표용, 약 3분)

**① 파드 2개가 나눠 받는다**
```bash
for i in 1 2 3 4 5 6; do curl -s -D - -o /dev/null http://localhost:8001/health | grep X-Served-By; done
```
응답한 파드 이름이 두 가지로 섞여 나온다.

**② 하나를 죽여도 서비스는 계속, 그리고 다시 살아난다 (자가 치유)**
터미널 A 에서 송신기를 계속 돌린다.
```bash
python streamer/send.py --batch 1 --single --rate 10 --api http://localhost:8001
```
터미널 B 에서 파드 하나를 지운다.
```bash
kubectl get pods
kubectl delete pod <파드 이름 하나>
kubectl get pods -w                                     # 새 파드가 만들어져 몇 초 뒤 READY 1/1
```
송신기 실패 건수는 0 (또는 지운 순간 몇 건이 재시도 후 성공). 쿠버네티스가 "파드 2개" 상태를 스스로 되돌린다.

**③ 새 버전을 중단 없이 바꾼다 (롤링 업데이트)**
송신기를 돌린 채로:
```bash
kubectl rollout restart deployment/hdfs-api             # 새 파드를 하나씩 띄우고, 준비되면 옛 파드를 하나씩 내린다
kubectl rollout status deployment/hdfs-api
```
`maxUnavailable: 0` 이라 바뀌는 동안에도 항상 2개가 요청을 받는다. 새 파드는 시작할 때 **지금의 champion** 을 불러온다.

## 알아 둘 점 (발표에서 한 줄로 말할 거리)
- **`/reload` 는 파드 하나만 바뀐다.** Service 가 요청을 파드 하나에 보내기 때문이다. 쿠버네티스에서는
  모델을 바꿀 때 `kubectl rollout restart` 로 모든 파드를 새로 띄우는 것이 맞다. ③ 자동 롤백은 compose API 기준이다.
- **노드 1대라 SQLite 를 그대로 쓴다.** 노드가 여러 대면 파드끼리 같은 파일을 쓸 수 없어 PostgreSQL 같은 DB 서버가 필요하다.
- 준비됨 점검(readiness)은 `/health`(모델이 있어야 200), 살아 있음 점검(liveness)은 `/openapi.json`(프로세스 응답만).
  MLflow 가 잠깐 끊겨도 파드를 죽이지 않고, 요청만 안 보낸다.

## 막힐 때
| 증상 | 확인 |
|---|---|
| READY 0/1 | `kubectl logs <파드>` 에 "모델을 불러오지 못했습니다" → 3단계 네트워크 연결, champion 등록 확인 |
| 파드에서 mlflow 이름을 못 찾음 | `kubectl exec <파드> -- python -c "import urllib.request;print(urllib.request.urlopen('http://mlflow:5000/health').read())"` |
| MLflow 가 403 | 주소가 `mlflow:5000` 이 아님. ConfigMap 의 MLFLOW_TRACKING_URI 확인 |
| 파드가 ContainerCreating 에서 멈춤 | `kind-config.yaml` 의 hostPath 가 실제 db 폴더인지 (없으면 `mkdir db`) |
| ErrImageNeverPull / ImagePullBackOff | 2단계 `kind load docker-image` 를 다시 |

## 서버(k3s) 24시간 운영
운영은 ⑤ 의 `k8s/api.yaml` 을 쓴다. 이 시연 설정과 다른 점:

| 항목 | kind 시연 (`k8s/kind/`) | k3s 운영 (`k8s/`, ⑤) |
|---|---|---|
| Service 이름 · 포트 | `hdfs-api` · NodePort 30001 → localhost:8001 | `api` · NodePort 30800 (③ `API_URL`, 재생 CronJob 이 이 주소를 씀) |
| 파드 수 | 2 (자가 치유·롤링 업데이트 시연) | 1, `Recreate` — `/reload` 가 파드 하나만 바꾸고 SQLite 를 한 곳에서만 쓰게 |
| 이미지 | `hdfs-api:local` | `hdfs-api:team` |
| DB 폴더 | kind extraMounts → `/data/db` | 서버 `/srv/hdfs-ops/db` |

## 정리
```bash
kubectl delete -f k8s/kind/api.yaml
kind delete cluster --name hdfs
```
