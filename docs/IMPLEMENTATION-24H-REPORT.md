# 24시간 서버 설정 구현·검증 보고

> **지난 기록입니다.** 12/10 당시의 내용이라 지금 코드·화면과 다를 수 있습니다. 현재 상태는 [루트 README](../README.md)를 보세요.

기준일: 2026-12-10. 기준 지시서: 사용자가 전달한 `TASK_24H_K3S.md`. 목적은 한 서버에서 파이프라인을 지속 실행하고 팀이 현재 판정·운영 상태를 확인하게 하는 것이다. **서버용 설정 구현과 로컬 검증을 완료했으며, 실제 Ubuntu 서버 배포·D1 실전송은 아직 검증하지 않았다.**

## 변경한 파일

| 파일 | 변경 내용 |
| --- | --- |
| `.gitignore` | 명세서 15장 공통 목록과 대시보드 항목을 합쳐 add/add 충돌 해결. mlflow/·.ops/ 제외 추가 |
| `.gitattributes`, `.dockerignore` | ops.sh LF 고정, DB·reports·MLflow·운영 캐시의 이미지 빌드 문맥 유입 방지 |
| `k8s/namespace.yaml`, `k8s/kustomization.yaml` | hdfs namespace와 일괄 적용 구성 |
| `k8s/api.yaml` | 파드 1개·Recreate·TCP 8000 점검·공용 SQLite·DB 초기화 initContainer |
| `k8s/mlflow.yaml` | 공통 명세서 13장 이미지 명령 유지, 영구 폴더·NodePort 30500·허용 Host·probe Host |
| `k8s/dashboard.yaml` | NodePort 30851, DB·reports·저장 폴더, Airflow 조회 계정 Secret 참조 |
| `k8s/replay-cronjob.yaml` | 매시 재생, 중복 실행 금지·시간 제한·지정 폴더만 마운트 |
| `ops.sh`, `dashboard/server_ops.py` | install/up/status/update/logs/train/bad-model/d1, 변경 이미지 import·재시작, Secret 세 키만 반영, 비밀값 가림 |
| `deploy/server.env.example` | 서버 .env 템플릿. 비밀번호·토큰·미확정 패키지 버전은 빈 값 |
| `dashboard/live.py`, `dashboard/app.py` | 재생 칸 표시·기본 DAG 5개·목록 환경 변수·보관 중 행 수 안내 |
| `dashboard/test_live.py`, `dashboard/test_server_ops.py`, `dashboard/test_app.py` | 파싱·Secret 범위·DAG 목록·화면 검증 |
| `deploy/test_ops_runtime.py` | 격리 Linux 컨테이너에서 외부 명령 대역으로 운영 스크립트 흐름 검증 |
| `docs/OPERATIONS-24H.md`, `dashboard/README.md`, `docs/OPERATIONS.md` | 서버 실행·D1 사람 작업·연결 검사·팀 공유 안내와 사용 설명 연결 |

main `415c428`을 unrelated histories 병합했고 `.gitignore` 충돌을 해결했다. 병합 커밋은 `f5719ae`다. api/·dags/·training/·streamer/ 및 원본 compose.airflow.yml은 origin/main의 코드 그대로 유지했다. ② 브랜치의 발표용 k8s 설정은 다중 API 파드·HTTP readiness 등 서버 지시서와 차이가 있어 덮어 가져오지 않았다. 서버 API 매니페스트는 사용자에게 전달받은 단일 파드·TCP 점검 지시대로 작성했다.

## 로컬에서 확인한 결과

- `python -m unittest dashboard.test_live dashboard.test_charts dashboard.test_server_ops -v`: 15개 통과. 기존 읽기 전용 DB·UTC·누락 값 보존 검사 포함.
- `bash -n ops.sh`, `shellcheck ops.sh`: 통과. Docker의 Linux 도구로 실행했다.
- `deploy/test_ops_runtime.py`: 통과. 외부 명령을 대역으로 둔 제어 흐름 시험이다. install·첫 up·같은 이미지 재실행·Secret 변경 시 대시보드만 재시작·실패 종료·실패 후 재시도·503 구분·비밀값 가림·각 운영 명령을 확인했다. 실제 k3s 설치나 네트워크 검증을 뜻하지 않는다.
- `kubectl kustomize k8s`: 통과. 합쳐진 리소스 8개를 kubeconform의 Kubernetes 1.33.0 스키마로 strict 검사하여 8개 모두 유효했다.
- `kubectl apply --dry-run=client -k k8s`: **실패 — 연결된 Kubernetes API 서버가 없어 OpenAPI를 내려받지 못함.** 실제 클러스터에서 재실행해야 한다. 스키마 검사 통과와 클러스터 적용 성공은 구분한다.
- `docker build -t hdfs-dashboard:server-check -f dashboard/Dockerfile .`: 통과.
- `docker compose config --quiet`, `docker compose --profile automation config --quiet`: 통과. 노트북 Compose 원본은 수정하지 않았다.
- Streamlit AppTest 2개 통과. 하나는 기존 검증 스택의 실제 ops.db·MLflow·Airflow 연결로 네 메뉴와 파일 등록 모드를 확인했다. 기존 검증 Airflow에는 DAG 3개만 있어 이 시험에는 AIRFLOW_DAG_IDS를 세 개로 지정했다. 다른 시험은 응답 대역으로 기본 운영 DAG 다섯 개 및 재생 칸 표시를 확인했다. **서버 Airflow의 실제 DAG 다섯 개 조회 성공은 아직 미검증이다.**
- 실제 대시보드 화면 시험에서 기존 Streamlit API의 사용 중단 예정 안내가 나왔지만 예외·오류 표시는 없었다. 이 작업에서 기존 UI API 전체 교체는 하지 않았다.

## 지시서 8장 완료 기준

원문 항목을 그대로 유지하고 확인 범위를 덧붙였다. 서버 접근 정보가 제공되지 않아 서버 동작을 완료로 표시하지 않았다.

- [ ] 우분투 서버에서 `./ops.sh install && ./ops.sh up` 만으로 뜬다. — 서버에서 확인 필요. Linux 대역 시험만 통과.
- [ ] `./ops.sh status`: api·mlflow·dashboard Ready, CronJob `replay` 있음, NodePort 3개 응답. — 서버에서 확인 필요. 매니페스트 스키마·status 제어 흐름만 확인.
- [ ] Airflow 컨테이너 안에서 `curl -s http://host.docker.internal:30800/health` 와 `curl -s http://host.docker.internal:30500/health` 가 닿는다. — 서버에서 확인 필요.
- [ ] 파드 안에서 `wget -qO- http://172.17.0.1:8080/health` 가 닿는다 (대시보드의 DAG 조회). — 서버에서 확인 필요. 이미지에는 wget이 없어 운영 안내에 동등한 Python HTTP 검사 명령 제공.
- [ ] `./ops.sh train` 뒤 champion 이 생기고 `curl http://127.0.0.1:30800/model` 에 버전이 보인다. — 서버에서 확인 필요. 기존 로컬 모델 조회 화면은 통과.
- [ ] 정각이 지나면 `reports/replay/state.json` 이 `sending` → 약 54분 뒤 `done` 이 되고, 대시보드의 판정 수가 늘며 재생 칸 한 줄이 보인다. — 서버에서 확인 필요. 파일 있음/없음/깨짐·상태별 표시 시험만 통과.
- [ ] 대시보드 DAG 목록에 5개가 보인다. — 화면 응답 대역 시험 확인함. 서버의 실제 DAG 조회는 확인 필요.
- [ ] D1: `./ops.sh d1` 성공, 10분 뒤 D1 콘솔의 `ops_status.ts` 가 새 시각으로 바뀐다. — 서버에서 확인 필요. 실제 DB·API 토큰을 만들지 않았으며 D1 전송을 수행하지 않음.
- [ ] `sudo reboot` 후 5분 안에 손대지 않고 전부 돌아온다. — 서버에서 확인 필요. 사용자 PC는 재부팅하지 않음.
- [ ] 노트북용 `compose.yml` 이 그대로 동작한다. — 구성 검사와 기존 검증 스택의 화면 연결 확인함. 현재 루트 Compose 전체 재기동은 미검증.
- [ ] `git status` 깨끗 (`.env`·db·reports·mlflow·`.ops/` 가 올라가지 않음, 필요하면 `.gitignore` 에 추가). — 커밋 뒤 Git 상태·제외 규칙을 별도 최종 확인. 기존 upstream에서 추적 중인 pyc는 다른 파트 코드이므로 임의 제거하지 않음.

## 다른 파트에 필요한 것

- ④: 확인한 main `415c428`에는 monitoring/ 구현이 없다. run_drift·리포트 기록·배치 파일 생성 명령·EVIDENTLY_VERSION 확정이 필요하다. 값이나 코드를 대신 만들지 않았다. up은 필수 데이터 누락 또는 버전 공란 시 중단한다.
- ①: 서버에 원본과 분할 데이터를 준비하고 첫 학습 뒤 공용 MLflow champion 등록을 확인해야 한다. 데이터는 Git에 포함하지 않는다.
- ②·③: 서버 적용 뒤 Compose↔k3s 통신, 학습→승격→reload 및 롤백을 실제로 확인해야 한다. API는 파드 하나로 유지한다.
- ⑤: 서버 SSH 대상·접속 방법이 확보되면 실제 배포와 재부팅 검증을 이어갈 수 있다. D1 계정 소유자는 운영 문서대로 DB·토큰을 만들고 서버 .env에 직접 입력한다. 비밀값을 채팅에 보낼 필요는 없다.

공통 명세서 v1.3의 11장·16장 #11은 파일 등록 중심의 이전 설명이 남아 있다. 실제 구현 방향은 사용자가 전달한 팀장 결정(ops.db·MLflow 직접 조회)을 따랐다. 24시간 모드 주기·DAG 추가·NodePort는 이번 운영 지시서의 추가 요구다. 공통 명세서나 다른 파트 코드를 임의 수정하지 않았으며 문서 담당자의 정리가 필요하다. 알림·드리프트 기준값도 임의 확정하지 않았다.

## 비밀값 확인

새 파일에는 실제 비밀번호·웹훅·Cloudflare 토큰을 넣지 않았다. 서버 예시는 빈 값이며 시험 데이터는 EXAMPLE 접두사다. 실제 .env·DB·reports·mlflow·.ops는 Git 제외 대상이다. Secret은 이름 세 개만 추려 0600 임시 파일로 생성하고 삭제한다. 렌더링된 Secret 내용은 출력하지 않으며 Slack·CF 설정은 Kubernetes에 넘기지 않는다. 운영 로그는 .env의 비밀번호·토큰·웹훅 값을 가린다.
