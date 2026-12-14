# ② 쿠버네티스 시연 — Docker Desktop 내장 쿠버네티스 (Windows)

kind 를 설치하지 않고 Docker Desktop 에 들어 있는 쿠버네티스로 ② API 를 파드 2개로 띄워
**자가 치유**(파드를 지워도 다시 살아남)와 **중단 없는 교체**(롤링 업데이트)를 보여 준다.
MLflow·compose 없이 이미지 안의 시연용 모델 파일로 돈다. 실제 champion 연결은 상위 `k8s/kind/README.md`.

> **12/14 변경 (PR #23 리뷰 반영)**: 시연 자원은 전용 네임스페이스 **hdfs-demo** 에 둔다. 시연 화면의 파드 삭제 권한이
> 이 네임스페이스 밖(운영 hdfs, default)으로 못 나간다. 12/11 에 default 에 띄운 것은 한 번 지운다:
> `kubectl delete deploy,svc hdfs-api-demo hdfs-demo-watch -n default` · `kubectl delete sa,role,rolebinding hdfs-demo-watch -n default`

## 0. 준비 (한 번만)
- Docker Desktop → Settings → Kubernetes → **Enable Kubernetes**, cluster provisioning method **kubeadm** → Apply
  (kubeadm 이어야 내 PC 에서 빌드한 이미지를 따로 넣지 않고 바로 쓴다. 노드 1대)
- `kubectl get nodes` → `docker-desktop   Ready`
- 시연용 모델 `demo-model.joblib` 을 **다운로드 폴더**에 둔다 (② 담당이 전달. 저장소에는 넣지 않음)

## 1. 이미지 만들기 (저장소 루트, PowerShell)
```powershell
docker build -f api/Dockerfile -t hdfs-api:local .
docker build -f k8s/kind/desktop/Dockerfile.demo -t hdfs-api:demo --build-context model=$HOME\Downloads .
```

## 2. 배포
```powershell
kubectl apply -f k8s/kind/desktop/api.yaml
kubectl get pods -n hdfs-demo -w   # hdfs-api-demo-xxxx 2개가 READY 1/1 이 되면 Ctrl+C
curl.exe -s http://localhost:30001/health
```
`{"status":"ok","model_loaded":true,"model_version":"demo"}` 가 나오면 성공.

## 3. 시연 화면 (브라우저, 추천)
PowerShell 없이 브라우저 화면 하나로 보여 준다. 화면도 쿠버네티스 안의 파드로 뜬다 (PC 에 파이썬 필요 없음).
```powershell
docker build -t hdfs-demo-watch:local k8s/kind/desktop/watch
kubectl apply -f k8s/kind/desktop/watch.yaml
```
브라우저에서 **http://localhost:30002**
- 위: 준비된 파드 수 · 최근 1분 성공률 · 실패 누적 · 보낸 요청 수
- 왼쪽 그래프: 0.5초마다 보낸 요청에 **어느 파드가 답했는지** 점으로 (파드마다 색)
- 오른쪽: 파드 목록(이름·버전·상태·생성 시각), 사건 기록(파드 사라짐 / 새 파드 합류)
- 버튼: **🗑️ 파드 하나 지우기**(가장 오래된 파드) · **🔄 새 버전으로 교체**(rollout restart) · ↺ 기록 초기화

권한: `watch.yaml` 의 Role 은 이 시연에 필요한 것만 준다 (default 네임스페이스 파드 조회·삭제, hdfs-api-demo Deployment 조회·수정).

## 3-1. PowerShell 로 보기 (예비)
**창 A — 계속 요청 보내기** (어느 파드가 답했는지 찍힌다)
```powershell
while ($true) { try { $r = Invoke-WebRequest http://localhost:30001/health -UseBasicParsing -DisableKeepAlive -TimeoutSec 2; "{0}  {1}  {2}" -f (Get-Date -Format HH:mm:ss), $r.StatusCode, $r.Headers['X-Served-By'] } catch { "{0}  실패" -f (Get-Date -Format HH:mm:ss) }; Start-Sleep -Milliseconds 500 }
```
파드 이름 두 가지가 섞여 나온다 → 파드 2개가 나눠 받는다.
(`-DisableKeepAlive` 를 빼면 연결 하나를 계속 다시 써서 한 파드에만 붙는다. 쿠버네티스는 연결 단위로 나눠 준다)

**창 B — 파드 하나 지우기 (자가 치유)**
```powershell
kubectl get pods -n hdfs-demo
kubectl delete pod -n hdfs-demo <파드 이름 하나>
kubectl get pods -n hdfs-demo -w
```
창 A 는 계속 200, 새 파드가 몇 초 뒤 READY 1/1 → 창 A 에 새 파드 이름이 나타난다.

**창 B — 중단 없는 교체 (롤링 업데이트)**
```powershell
kubectl rollout restart deployment/hdfs-api-demo -n hdfs-demo
kubectl rollout status deployment/hdfs-api-demo -n hdfs-demo
```
파드가 하나씩 바뀌는 동안 창 A 가 끊기지 않는다. 끝나면 파드 이름 두 개가 모두 새 이름.

## 발표용 녹화 (본 시연 완성 후, 발표 며칠 전)
이미지가 PC 에 남아 있으면 다시 빌드할 필요 없이 2단계(배포)부터 한다.
1. Docker Desktop 켜기 → `kubectl apply -f k8s/kind/desktop/api.yaml`
2. `kubectl apply -f k8s/kind/desktop/watch.yaml` 후 브라우저로 http://localhost:30002 (또는 PowerShell 창 2개를 좌우로)
3. `Win + Alt + R` 로 녹화 시작 (Xbox Game Bar)
4. 화면의 **파드 하나 지우기** → 10초 → **새 버전으로 교체** 버튼 (PowerShell 이면 `kubectl delete pod -n hdfs-demo` · `kubectl rollout restart -n hdfs-demo`)
5. `Win + Alt + R` 로 녹화 끝. 영상은 `동영상\캡처` 폴더

12/11 확인 결과: 파드 삭제 시 실패 0건(남은 파드가 약 5초 혼자 받은 뒤 새 파드 합류), 롤링 업데이트 중 실패 0건.

## 정리
```powershell
kubectl delete namespace hdfs-demo      # 시연 자원 전부 정리 (운영 hdfs 네임스페이스는 그대로)
```
