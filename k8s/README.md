# ② API 쿠버네티스 시연 (추가 시연용)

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
`k8s/kind-config.yaml` 의 `hostPath` 를 **내 저장소의 db 폴더 절대 경로**로 바꾼 뒤:
```bash
kind create cluster --config k8s/kind-config.yaml      # 클러스터 이름: hdfs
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
kubectl apply -f k8s/api.yaml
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
python streamer/send.py --day 5 --rate 10 --api http://localhost:8001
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

## 서버(k3s) 24시간 운영에 쓸 때 (⑤ 에게 넘기는 부분)
`api.yaml` 은 k3s 에서도 그대로 쓴다. kind 대신 바뀌는 것만 적는다.

| 항목 | kind (시연) | k3s 서버 (운영) |
|---|---|---|
| 이미지 넣기 | `kind load docker-image hdfs-api:local --name hdfs` | `docker save hdfs-api:local \| sudo k3s ctr images import -` |
| DB 폴더 | kind-config 의 extraMounts → `/data/db` | `api.yaml` volumes 의 `hostPath.path` 를 서버의 `<저장소>/db` 로 |
| MLflow 주소 | compose 네트워크 연결 후 `http://mlflow:5000` | ⑤ 가 MLflow Service 이름을 `mlflow`(포트 5000)로 만들면 그대로. 다르면 ConfigMap 만 고친다 |
| 밖에서 접속 | `localhost:8001` | 서버 IP `:30001` (NodePort) 또는 ⑤ 의 Ingress |
| ③ Airflow 의 API_URL | – | compose 의 Airflow 에서 `http://<서버 IP>:30001` |

**모델 교체 주의 (③ 롤백·재학습과 연결)**
`/reload` 는 Service 가 고른 파드 **하나만** 바꾼다. 파드가 2개면 두 파드가 서로 다른 모델 버전으로 판정할 수 있다.
24시간 운영에서는 둘 중 하나로 정한다 (③ 과 합의).
1. `replicas: 1` 로 두고 ③ 은 지금처럼 `/reload` 호출 (가장 단순, 교체 순간 잠깐 끊길 수 있음)
2. `replicas: 2` 로 두고 ③ 이 `/reload` 대신 `kubectl rollout restart deployment/hdfs-api` 후 `/health` 의 model_version 확인

## 정리
```bash
kubectl delete -f k8s/api.yaml
kind delete cluster --name hdfs
```
