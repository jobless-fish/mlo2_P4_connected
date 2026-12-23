# 어진·성원 요청 대조 및 통합 검증 보고

> **지난 기록입니다.** 12/10 당시의 내용이라 지금 코드·화면과 다를 수 있습니다. 현재 상태는 [루트 README](../README.md)를 보세요.

이 문서는 0f372ce 당시의 검증 기록이다. 후속 실제 HDFS 모델·판정·시각화 및 공동 접속 확인은 [실시간 시각화 검증 보고](VISUALIZATION_REVIEW.md)를 따른다.

검증일: 2026-12-10. 담당: 류지예(⑤ 대시보드·통합). 목적은 공용 운영 기록과 모델 상태를 직접 조회하고, 보조 CSV도 손실 없이 등록·조회하는 것이다.

## 기준과 수정 범위

`part1-model`의 `docs/spec/팀_공통_명세서.html` v1.3을 읽고 8장(DB), 12장(환경 변수), 13장(MLflow 명령), 14장(버전), 15장(Git 제외)을 대조했다. 11장의 파일 등록 기본 방식은 사용자가 전달한 12/10 팀장 결정에 따라 실시간 조회 기본으로 바꿨다. 명세서 원본과 다른 파트 코드는 수정하지 않았다. 명세서 16장 #11의 결정 반영은 담당자에게 남길 사항이다.

| 확인한 원본 | 커밋 |
| --- | --- |
| origin/part1-model | 9e6fd78eb06da6f13f0467715c3ea591413cab35 |
| origin/part2-api | fde1433335db7fa4f7df5f650d03f7085d5224bd |
| origin/part3-automation | a5af170beca40ba72d7327081f09454928497101 |
| origin/part4-drift | 파일 없음. 실제 monitoring 구현 미검증 |

통합 검증용으로 `tmp/integration-20261210T055555884961Z/`에 위 원본을 내보냈다. Compose 프로젝트 이름은 `hdfs-part5-check`다. 이 폴더·DB·내보낸 자료·실제 `.env`는 Git에 넣지 않는다. 서비스 이미지는 모두 Python 3.11이며, 로컬 Python 3.13에서의 초기 단위 시험과 별도로 최종 시험을 3.11 컨테이너에서도 실행했다.

## 요청별 대조 결과

| 요청 | 확인한 차이와 반영 |
| --- | --- |
| ③ Airflow Compose 편입 | 기존에는 대시보드 단독 구성뿐이었다. `compose.yml`에서 ③ 원본을 extends로 재사용하고 `automation` 프로필로 초기화·웹서버·스케줄러·PostgreSQL·MailHog를 포함했다. |
| ③ 공유 경로 | API·대시보드 `/app/db`, Airflow `/opt/project/db`가 같은 호스트 `./db`를 사용한다. API와 Airflow의 data도 같은 `./data`다. |
| ③ 이미지·환경 변수 | `/opt/project/dags`, `PYTHONPATH=/opt/project`, `OPS_DB`·`DB_PATH`, 내부 MLflow 주소를 대조했다. 정식 이미지에 팀 패키지 버전을 고정했다. 자동화 env 예시 키를 루트 예시에 합쳤고, 실제 비밀번호는 검증 폴더의 `.env`에만 보관했다. |
| ③ alerts 표 | 8장의 4개 표·인덱스를 만드는 `dashboard/ops_schema.py` 추가. alerts 열은 `ts, kind, message, sent_to`로 ③과 동일하다. 초기화는 멱등적이고 기존 기록을 삭제하지 않는다. |
| ③ 운영 화면 | 네 메뉴를 유지하고 자동화 메뉴에서 alerts 직접 조회 및 Airflow REST API basic auth로 DAG 실행 상태를 읽는다. |
| ① 모델 CSV | 기존 model_history 열은 호환됐다. experiments의 `alerts_per_1k`가 연결 항목에 빠져 있어 추가했다. 0~1 비율로 검증하면 실제 내보내기 값이 거부되므로 이 항목만 0~1,000으로 처리했다. |
| ① 모델 정보 | MLflow의 `hdfs-anomaly`, champion/previous, threshold·상태·검증 지표를 직접 읽는다. 누락 지표를 0으로 바꾸지 않는다. 검색 결과 밖에 있는 champion/previous도 추가 조회한다. |
| ① .gitignore | 15장 공통 목록을 맞추고 db/reports/mlruns/mlartifacts/mlflow.db/로그를 제외했다. 대시보드 전용 항목은 공통 목록 아래에 두었다. main 병합 충돌 해결은 아직 수행하지 않았다. |
| 팀장 MLflow·API 통합 | MLflow 13장 명령을 그대로 사용하고 API 서비스 이름은 `api`, 빌드는 `api/Dockerfile`이다. 내부 URI는 `http://mlflow:5000`, 공용 DB 파일은 동일하다. |

## 실제 검증 완료

- 최종 Compose 9개 서비스의 정의, DB·data 공유 마운트, DAG 경로, MLflow URI, API Dockerfile, `.env` 계정 연결 검사 통과.
- `docker compose up --build -d` 기본 통합 실행 성공. API 8000, MLflow 5000, 대시보드는 기존 8501 점유 때문에 **검증 시에만 18501** 사용. 기본 설정 8501은 유지했다.
- `docker compose --profile automation up --build -d` 성공. ops-init·airflow-init 정상 종료, MLflow·대시보드·PostgreSQL·Airflow 웹서버·스케줄러 health 정상, API·MailHog 실행 확인.
- 격리된 빈 MLflow 서버에 **합성 랜덤 포레스트** 2버전을 등록하고 previous v1 / champion v2를 지정했다. API `/reload` 응답 v2, 실제 `/predict` 호출 및 predictions 저장을 확인했다. HDFS 모델 학습 시험이 아니다.
- 합성 검증 기록 기준 predictions·labels·alerts·drift 각 1행을 직접 읽었다. drift 행의 NULL은 미검증 값을 표시하는 예제이며, 실제 드리프트 판정 결과가 아니다.
- Python 3.11 컨테이너 시험: 기존 저장 5개, 새 조회·형식 6개, 실제 연결 Streamlit AppTest 1개로 **총 12개 통과**. 시간대 없는 UTC·Z·오프셋 입력, NULL·알 수 없는 판정 보존, DB 부재, 연결 실패, 별칭 페이지 경계, 경보 수 단위를 포함한다.
- AppTest에서 네 실시간 메뉴와 보조 파일 모드가 예외 없이 동작했고, 실제 MLflow·DB·Airflow API 조회가 성공했다.
- Airflow `dags list-import-errors --output json` 결과 `[]`.
- 성원의 원본 `python -m training.export` 실행: 합성 서버에서 experiments 2행·model_history 2행 생성. 어진의 원본 export 실행: alerts 1행 생성. 세 CSV를 Registry에 등록·다시 읽고 원본 바이트 보존을 확인했다.
- DAG 실행 기록이 없는 CSV는 헤더만 생성되어 ‘데이터 행이 없습니다’로 등록 거부했다. 성공이나 정상 상태를 만들어 넣지 않았다.
- 실제 컨테이너의 `pip freeze`를 `dashboard/requirements*.lock.txt`에 기록했다. 고정 직접 의존성은 각 requirements 파일에 있다. lock 파일은 검증 환경의 전체 의존성 스냅샷이며 현재 Dockerfile은 직접 의존성 파일을 사용한다.
- `git diff --check` 통과.

## 실행에서 발견한 차이와 조치

1. **MLflow 403:** 명세서 13장 명령만으로 실행하면 내부 Host `mlflow:5000`을 거부했다. 명령·서비스 이름은 유지하고 Compose 환경 변수의 허용 호스트에 내부 이름과 localhost만 명시해 실제 API·대시보드 연결을 확인했다. 명세서 담당자에게 전달할 추가 설정이다.
2. **Airflow 패키지 충돌:** 기본 공식 이미지에 팀 패키지를 넣은 뒤 `pip check`를 실행하자 Google·Snowflake 공급자의 pandas 제약 등 7건이 실패했다. pandas 등 팀 버전을 바꾸지 않고 같은 Airflow 2.10.5/Python 3.11의 공식 slim 이미지와 PostgreSQL 공급자로 구성했다. 재빌드·pip check·실제 웹서버/스케줄러·DAG import 검증 통과. ③ 원본 Compose·코드는 수정하지 않았다.
3. **8501 점유:** 기존 서비스는 중단하지 않고 검증 스택만 18501로 실행했다.

## 아직 검증하지 못한 것

- 실제 HDFS 데이터로 ①의 운영 모델을 공용 MLflow에 등록한 뒤 ②의 `/reload`·실제 데이터 판정과 일치 확인.
- API 중지 후 1분 내 실패 알림, Slack·메일 실제 수신, 경보 급증 시 자동 롤백, 드리프트 후 재학습·승격의 전체 흐름.
- ④ `monitoring/` 실제 구현, Evidently 확정 버전과 drift 표 기록·리포트. 버전을 임의 지정하지 않았으며 현재 이미지에는 Evidently를 설치하지 않았다.
- 알림 기준 4%와 드리프트 기준 0.25의 실측·확정.
- main 병합·PR 통합, 다른 PC 설치, 팀 네트워크의 공용 접속, 실제 팀원의 공동 확인.
- Streamlit 화면은 AppTest로 검증했으며 이번 작업에서 브라우저를 통한 시각·수동 클릭 검토는 하지 않았다.

## 팀 공유 안내문 초안

> [⑤ 대시보드·통합 / 류지예] 공통 명세서 v1.3과 팀장 결정을 반영한 통합 Compose를 준비했습니다. ⑤ 브랜치의 docs/INTEGRATION.md를 따라 실행 사본을 만든 뒤 `docker compose up --build -d`로 MLflow·API·대시보드를, `--profile automation`으로 Airflow·PostgreSQL·MailHog를 함께 실행할 수 있습니다. 다른 파트 원본은 수정하지 않았습니다.
>
> 대시보드는 ops.db 네 표와 MLflow champion/previous를 직접 조회하며 CSV 등록은 보조 기능으로 유지합니다. 격리 환경에서 합성 모델 등록→API 재로드·판정→DB/화면 조회와 Airflow DAG import까지 확인했습니다. 실제 HDFS 모델·알림·롤백·드리프트 시연 완료를 의미하지는 않습니다.
>
> 성원님·준범님: 동일 공용 MLflow에 실제 모델 등록 후 `/reload`와 버전·판정 확인이 남아 있습니다. 어진님: 통합 환경에서 API 중지 알림·롤백 흐름 확인이 남아 있습니다. 석환님: monitoring 구현과 Evidently 고정 버전 공유가 필요합니다. 명세서 담당자에게는 16장 #11의 직접 조회 결정, MLflow Host 허용 설정, Airflow slim 구성 검증 결과 반영을 요청드립니다.

위 안내문은 공유용 초안이다. 이번 작업에서 팀 채팅·GitHub 이슈 댓글로 발송하지 않았다. 실제 공용 URL·비밀번호·팀원 검증 완료를 임의로 작성하지 않았다.
