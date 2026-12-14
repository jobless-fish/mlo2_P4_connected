# 통합 실행 README · ⑤ 대시보드·통합

운영 담당자가 같은 `ops.db`의 판정·정답·알림·드리프트와 MLflow 모델 별칭을 한 화면에서 확인하도록 연결한다. 팀 공통 명세서 v1.3의 8·12·13·14·15장을 기준으로 했다. 명세서 11장과 16장 #11의 파일 등록 방식은 12/10 팀장 결정에 따라 **직접 조회 기본, CSV 등록 보조**로 적용했다. 명세서 원본은 수정하지 않았다.

## 1. main 병합 전 실행 소스 준비

다른 파트 코드를 ⑤ 브랜치에 복사해 커밋하거나 수정하지 않는다. 아래 도구는 원격 브랜치에 있는 파일을 Git 제외 폴더 `tmp/integration-시각/`에 원본 그대로 내보내고, 현재 ⑤ 작업 파일을 함께 복사한다. 실제 `.env`·데이터·개인 모델은 복사하지 않는다. 재실행은 새 폴더를 만들므로 기존 DB를 덮어쓰지 않는다. 계속 사용하는 실행 폴더는 유지한다.

```powershell
git fetch origin
python -m dashboard.prepare_integration
# 출력된 directory로 이동한다. sources.json에 사용한 브랜치 SHA가 기록된다.
Set-Location '출력된 실제 directory'
Copy-Item .env.example .env
notepad .env
```

준비 도구는 Python 표준 라이브러리만 사용한다. 실제 서비스 이미지는 Python 3.11이다. main에 ①→②→③→⑤→④ 순으로 병합된 뒤에는 준비 도구 없이 저장소 루트에서 실행한다. `compose.airflow.yml`은 프로필을 쓰지 않아도 Compose가 파싱하므로 ③ 파일이 필요하다.

## 2. 기본 통합 실행: MLflow·API·대시보드

```powershell
docker compose config --quiet
docker compose up --build -d
docker compose ps
docker compose logs --tail 50 mlflow api dashboard
```

| 서비스 | 접속 | 데이터 |
| --- | --- | --- |
| MLflow | http://localhost:5000 | `mlflow-store` 영구 볼륨의 MLflow DB·아티팩트 |
| API | http://localhost:8000/docs | 호스트 `./db/ops.db`, `./data` 공유 |
| 대시보드 | http://localhost:8501 | 동일 `./db/ops.db` 직접 조회, 등록 파일은 별도 `dashboard-data` 볼륨 |

MLflow 실행 명령은 13장 그대로다:

```text
mlflow server --host 0.0.0.0 --port 5000 --backend-store-uri sqlite:///mlflow.db --artifacts-destination ./mlartifacts
```

서비스 간 주소는 `http://mlflow:5000`, `http://api:8000`이다. MLflow 3.18.1의 Host 검사로 내부 요청이 403이 되는 것을 방지하려고 `MLFLOW_SERVER_ALLOWED_HOSTS`에 `mlflow:5000`, `localhost:5000`, `127.0.0.1:5000`만 지정한다. 실행 명령은 변경하지 않는다. API와 대시보드는 `/app/db/ops.db`, Airflow는 `/opt/project/db/ops.db`를 보지만 호스트의 같은 `./db`를 마운트한다. `OPS_DB`와 호환용 `DB_PATH`는 컨테이너 내부 경로로 지정한다. `.env`의 호스트 경로를 컨테이너에 그대로 넘기지 않는다.

`ops-init`이 8장의 표 4개와 인덱스를 `IF NOT EXISTS`로 초기화하고 WAL을 설정한다. 대시보드는 읽기 전용 연결과 5초 잠금 대기를 사용하며, 잘못된 경로에 빈 DB를 만들지 않는다. 공유 DB 쓰기는 API·자동화·드리프트 파트가 담당한다. 초기화는 기존 기록을 삭제하지 않는다.

최초 서버에는 운영 모델이 없다. API `/health`가 `503 no_model`인 것은 API 프로세스 실행 실패와 구분한다. ①이 **이 공용 MLflow 서버에** 모델을 등록하고 champion을 지정한 뒤 ②와 `/reload` 및 판정을 확인해야 한다. 개인 `mlflow.db`의 모델이 공용 볼륨으로 자동 이전되지는 않는다.

## 3. 자동화 선택 실행

`.env`에 `AIRFLOW_ADMIN_PASSWORD`와 `AIRFLOW_DB_PASSWORD`를 직접 지정한다. DB 비밀번호는 URI에 넣을 수 있는 영문·숫자·`_`·`-` 조합을 사용한다. PostgreSQL의 기존 볼륨을 다시 쓸 때는 최초 생성 시의 DB 비밀번호를 유지한다. Slack 웹훅·비밀번호는 예시에 넣지 않는다. `EVIDENTLY_VERSION`은 ④가 확정한 버전을 지정한다. 미지정이면 Evidently는 설치하지 않으며 드리프트 실동작을 검증할 수 없다.

```powershell
docker compose --profile automation config --quiet
docker compose --profile automation up --build -d
docker compose --profile automation ps
docker compose --profile automation logs --tail 100 airflow-init airflow-scheduler
```

Airflow http://localhost:8080, MailHog http://localhost:8025. 자동화 이미지에는 Airflow 2.10.5·MLflow 3.18.1·scikit-learn 1.9.1·pandas 2.3.3 등 팀 버전을 고정한다. 기존 ③ Compose 서비스를 `extends`로 재사용하고 이미지·공유 DB 경로·환경변수를 통합 구성에서 지정한다. 기본 Airflow 이미지의 Google/Snowflake 공급자는 팀 pandas와 충돌해, 동일한 Airflow 2.10.5·Python 3.11의 공식 slim 이미지를 사용한다. PostgreSQL 공급자 6.0.0과 common-sql 1.21.0은 [Airflow 2.10.5 공식 constraints](https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt)를 기준으로 고정했다. `AIRFLOW_PIP_EXTRA`를 통한 시작 시 임의 설치는 통합 이미지에서 사용하지 않는다.

대시보드 DAG 조회에는 `.env`의 `AIRFLOW_API_URL=http://airflow-webserver:8080`와 지정한 관리자 계정을 사용한다. 기본 세 서비스만 실행하면 Airflow 조회는 실패로 표시된다. 이것이 알림 표의 DB 조회를 막지는 않는다. API 조회를 사용하지 않으면 `AIRFLOW_API_URL`을 빈 값으로 둔다. DAG는 처음에 일시 정지되어 있으므로 모델·입력 자료 준비 후 담당자가 활성화한다.

## 4. 결과 확인·중지

1. 대시보드의 **실시간 조회**에서 API·송신의 predictions/labels, 자동화의 alerts, 드리프트의 drift를 확인한다. 기록 전에는 빈 표가 정상 결과이며 연결 실패는 별도로 표시한다.
2. ①이 모델을 등록한 뒤 데이터·모델에서 champion/previous·threshold·검증 지표를 확인한다. 이 별칭은 레지스트리 상태이며 API의 현재 로드 버전과 다를 수 있다.
3. DB 저장 시각은 UTC를 유지하고 화면은 KST(+09:00)로 표시한다(허브 결정 #14). 시간대 없는 `YYYY-MM-DD HH:MM:SS`, ISO의 Z·오프셋 형식을 지원한다. 빈 값은 0이나 정상으로 채우지 않는다.
4. 화면은 15초마다 갱신한다. DB는 최근 삽입 1,000행, MLflow는 최대 100개 버전과 추가 champion/previous, DAG는 종류별 최근 20개 실행으로 조회 범위를 제한한다.

```powershell
docker compose --profile automation stop
# 재개
docker compose --profile automation start
# 컨테이너 제거, 볼륨 보존
docker compose --profile automation down
```

일반 종료에 `down -v`를 사용하지 않는다. 호스트 db/data와 MLflow·대시보드 영구 볼륨은 함께 관리한다. 새 준비 폴더나 다른 프로젝트 이름을 사용하면 별도 DB·볼륨이 된다.

## 5. 보조 CSV

① `python -m training.export` → `reports/part1/experiments.csv`, `model_history.csv`.
③ `python dags/common/export.py --out reports/automation` → `alerts.csv`, `dag_runs.csv`.

왼쪽 **조회 방식 → 등록 파일 조회·추가**에서 올린다. `alerts_per_1k`는 비율이 아닌 1,000건당 판정 수이므로 0~1,000을 허용한다. 다른 성능 지표는 0~1이다. ③의 DAG CSV는 Airflow API를 쓰지 못하면 실패 알림으로 만든 일부 기록이며 전체 성공·실패 실행 현황으로 해석하지 않는다. 헤더만 있는 CSV는 자료 없음으로 등록을 거부하며 가짜 행을 만들지 않는다.

## 6. 담당자에게 확인할 항목

- ①·②: 공용 MLflow 모델 등록 → `/reload` → API 로드 버전·실제 판정 일치.
- ③·②: 시연 모드에서 API 중지 후 1분 내 실패 알림을 실제로 확인한다. 알림 기준은 12/11 게시된 automation 계약 v2에서 **4%·최소 이상 10건으로 확정**됐다. 기준값을 다시 정하는 작업과 연결 시험을 구분한다.
- ④: `monitoring/`와 Evidently 고정 버전, drift 표 생성·기록 호환, 기준값 실측. 현재 0.25는 확정 실측값으로 보고하지 않는다.
- 대시보드 방식은 게시된 dashboard_files 계약 v2와 명세서 16장 #11에 실시간 직접 조회 기본·파일 등록 보조로 반영됐다. 이 항목은 다시 요청하지 않는다. 다른 파트 코드는 수정하지 않는다.


## 7. 로컬 검증 방법

```powershell
python -m unittest discover -s tests -p test_dashboard_storage.py -v
python -m unittest dashboard.test_live -v
```

`dashboard/check_runtime.py --synthetic`는 **격리된 빈 검증 서버 전용**이다. 합성 랜덤 포레스트 두 버전을 등록해 champion/previous, 실제 API `/reload`·`/predict`, 표 4개의 공유를 확인한다. 기존 모델이 있는 서버에서는 실행을 거부한다. 공용 HDFS 서버에 실행하지 않는다. 검증 자료에는 `EXAMPLE_`를 붙인다.

Streamlit 화면 시험은 같은 격리 서버에서 다음처럼 실행한다. API·대시보드의 Python 3.11 이미지에서 모델 조회·API/자동화/드리프트 메뉴·등록 파일 모드의 예외 여부를 확인한다.

```powershell
docker compose run --rm --no-deps dashboard python -m unittest dashboard.test_live dashboard.test_app -v
```

HDFS 원본 학습·운영 모델 등록·알림 1분 기준·롤백·드리프트 재학습은 이 합성 시험에 포함되지 않는다. 실제 검증 결과는 [요청 대조·검증 보고](INTEGRATION_REVIEW.md)에 기록한다.

## 8. 확정 기준과 시연 데이터 선택 (2026-12-11)

허브 automation 계약 v2·공용방 #39 기준으로 `ALERT_RATE=0.04`, `ALERT_MIN_ANOMALIES=10`을 사용한다. 기획서의 5%로 되돌리지 않는다. 롤백은 현재 15%·2주기이며, 그래프의 점선 하나만으로 자동화 실행 조건 전체가 충족됐다고 판단하지 않는다.

조용한 날 시연 예시는 **3·7·8일차**, 이상 증가 예시는 **5일차**로 준비한다. 1·2일차는 전체 정답 이상 비율이 4%에 가까워 짧은 창에서도 조용할 것이라고 보장하지 않는다. 아래는 로컬 검증용 분할 CSV의 label을 읽기 전용으로 집계한 결과다. **정답 비율이며 모델 경보율이 아니다.**

| 일차 | 전체 행 | label=1 행 | 정답 이상 비율 |
| --- | ---: | ---: | ---: |
| 1 | 23,002 | 913 | 3.9692% |
| 2 | 23,003 | 836 | 3.6343% |
| 3 | 23,003 | 345 | 1.4998% |
| 5 | 23,002 | 1,223 | 5.3169% |
| 7 | 23,003 | 279 | 1.2129% |
| 8 | 23,002 | 206 | 0.8956% |

시연 직전 ②의 측정 도구와 ③의 실제 감시 창에서 모델 판정 비율·최소 이상 건수도 확인한다. 이 문서 갱신 과정에서는 송신·재학습·모델 교체·롤백을 실행하지 않았다. 허브 결정 #14에 따라 화면 기본 시각은 KST이며, DB UTC 저장과 기존 입력 파싱 규칙은 유지한다. 공통 명세서의 합의 상태 표기와 ops_db 계약 게시 갱신은 해당 담당자가 처리한다.
