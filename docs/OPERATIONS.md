# 대시보드 실행·공동 사용·저장 관리

통합 실행과 운영 DB·MLflow 조회 설정은 [통합 실행 README](INTEGRATION.md)를 따른다. 아래 Compose 명령은 대시보드 단독 실행용이다.

서버 한 대에서 k3s와 Airflow Compose를 함께 사용하는 구성은 [24시간 운영 안내](OPERATIONS-24H.md)를 따른다.

## 1. 실행 환경 구분

| 방식 | 접속 | 저장 위치 |
| --- | --- | --- |
| 각자 로컬 실행 | 각 PC의 localhost | 각 PC의 별도 저장소 |
| 공용 PC 한 대 실행 | 공용 PC 주소 | 공용 PC의 한 저장소 |
| 외부 서버 실행 | 서버에 연결한 주소 | 서버의 영구 저장소 |

공동 자료는 같은 공용 URL에서 등록한다. 가상화·Docker 설치만으로 외부에서 접속 가능한 주소가 생기지는 않는다.

## 2. 실행 설정

저장소 루트의 `.env.example`을 참고해 `.env`를 만든다. 실제 값은 Git에 올리지 않는다.

| 설정 | 기본값 | 의미 |
| --- | --- | --- |
| DASHBOARD_BIND_ADDRESS | 127.0.0.1 | 호스트에서 접속을 받을 IP |
| DASHBOARD_PORT | 8501 | 호스트 접속 포트 |
| DASHBOARD_PASSWORD | 빈 값 | 공용 접속 비밀번호. 빈 값이면 앱 로그인 없음 |

컨테이너 내부 포트는 8501이다. 호스트 포트를 바꿔도 내부 포트는 그대로 둔다. 비밀번호는 팀 단위 공용 접속용이며 사용자별 권한·수정 감사 기능은 없다.

## 3. 시작·종료·업데이트

```powershell
# 설정 검사와 실행
docker compose -f compose.dashboard.yml config --quiet
docker compose -f compose.dashboard.yml up --build -d

# 상태·로그
docker compose -f compose.dashboard.yml ps
docker compose -f compose.dashboard.yml logs --tail 100 dashboard

# 잠시 중지 / 재개
docker compose -f compose.dashboard.yml stop
docker compose -f compose.dashboard.yml start

# 컨테이너 종료·제거. 기본적으로 영구 볼륨은 유지
docker compose -f compose.dashboard.yml down
```

코드 업데이트는 본인 변경사항을 먼저 확인한 뒤 진행한다.

```powershell
git status
git pull --ff-only origin part5-dashboard
docker compose -f compose.dashboard.yml up --build -d
```

이 실행 구성은 대시보드 하나를 띄운다. 별도 모델 서버나 워크플로 서비스를 함께 실행하지 않는다.

## 4. 같은 네트워크에서 공동 접속

1. 공용 실행 PC에서 `ipconfig`로 실제 네트워크 IPv4 주소를 확인한다.
2. `.env`의 `DASHBOARD_BIND_ADDRESS`를 그 IP로 바꾼다. `DASHBOARD_PASSWORD`도 지정한다.
3. `docker compose -f compose.dashboard.yml up --build -d`로 설정을 적용한다.
4. 필요한 포트가 해당 팀 네트워크에서 허용되는지 Windows 방화벽·네트워크 관리자와 확인한다. 방화벽 전체를 끄지 않는다.
5. 다른 PC에서 실제 IP·포트로 접속해 확인한다. 예를 들어 실제 IP가 `192.168.0.20`이면 주소는 `http://192.168.0.20:8501`이다. 이 IP는 설명용이다.
6. 접속 주소와 비밀번호를 팀원에게 전달한다. 비밀번호는 별도로 전달한다.

다른 집·네트워크에서 접속하려면 VPN·터널 또는 외부 서버 접속 경로가 추가로 필요하다. 현재 구성은 외부 인터넷 접속을 자동 제공하지 않는다. 실제 공개 환경에서는 인증·HTTPS·접속 범위를 배포 환경에 맞게 설정한다.

실행 PC가 꺼지거나 절전 상태에 들어가거나 Docker가 종료되면 이용할 수 없다. PC 네트워크가 바뀌면 IP·접속 주소도 다시 확인한다.

## 5. 저장 위치와 보존

| 항목 | 위치 |
| --- | --- |
| 등록 정보·열 설정 DB | catalog.sqlite3 |
| 등록 원본 파일 | uploads/ |
| Docker 내부 저장 루트 | /app/storage/dashboard |
| Compose 영구 볼륨 키 | dashboard-data |
| Python 직접 실행 기본 저장 루트 | storage/dashboard/ |

DB에는 이름·종류·원본 파일명·등록 시각·해시·행 수·열 대응·참/거짓 설정을 보존한다. 원본은 서버가 만든 고유 파일명으로 저장한다. 파일명 중복은 기존 파일을 덮어쓰지 않는다.

Compose는 프로젝트 이름에 따라 실제 볼륨 이름에 접두사를 붙일 수 있다. 다른 폴더에서 실행하거나 프로젝트 이름을 바꾸면 기존 볼륨과 다른 볼륨을 사용할 수 있다. 업데이트 때는 같은 실행 위치·프로젝트를 유지한다.

`docker compose down -v`는 데이터 볼륨까지 지우므로 일반 종료에 사용하지 않는다. Docker Desktop의 Volumes에서 해당 볼륨을 삭제해도 자료가 사라진다. Python 직접 실행과 Docker 실행은 별도 저장소이므로 자료가 자동 이전되지 않는다.

백업할 때는 업로드 쓰기를 중지하고 **DB 파일과 uploads 폴더를 함께** 보관한다. 실행 중인 SQLite 파일만 따로 복사하지 않는다. 복원할 때도 같은 세트로 복원한다.

### 옛 일차 DB 가 있을 때

배치 4개 구조로 바꾸기 전에 만든 `db/ops.db` 는 이어서 쓸 수 없다. 옛 3일차와 배치 3 은 서로 다른 데이터라서다. 옛 DB 를 두고 켜면 "옛 일차(day) 구조의 DB 입니다" 라는 오류를 내고 멈추며, 파일은 바꾸지 않는다.

1. 서비스를 끈다.
2. `db/ops.db` 와 같은 폴더의 `ops.db-wal`, `ops.db-shm` 을 다른 폴더로 옮긴다.
3. 다시 켜면 배치 구조의 새 DB 가 만들어진다.

2번은 스크립트로 할 수 있다. 옛 DB 와 `data/` 의 `day_*.csv` 를 찾아 저장소 옆 `old_day_data_<시각>/` 폴더로 옮긴다. 지우지 않고, 배치 파일과 배치 구조 DB 는 건드리지 않는다.

```bash
python dev/retire_day_data.py            # 무엇을 옮길지 보기만
python dev/retire_day_data.py --apply    # 실제로 옮기기
```

옛 일차 구조가 코드에 다시 들어오면 PR 의 "day 구조 검사" 가 실패한다. 직접 볼 때는 `python dev/check_no_day.py` 를 쓴다.

## 6. 현재 지원 범위

- CSV/JSON 등록, 열 연결·형식 검증, 원본·설정 저장, 목록·표·일부 그래프 조회.
- 데이터 상한: 기본 파일당 20MB·100,000행.
- 설정 상한을 바꾸려면 `DASHBOARD_MAX_UPLOAD_MB`, `DASHBOARD_MAX_ROWS`와 Streamlit의 업로드 크기를 함께 맞춘다.
- 실시간 조회: 운영 DB·MLflow·선택한 Airflow API를 15초마다 조회. 파일 간 조인, 등록 수정/삭제, 모델 제어, DAG 실행, 알림 발송은 미제공.
- 등록 파일 화면은 해당 파일 기준이다. 실시간 화면은 서비스 직접 조회 결과이며, 두 방식을 구분해 표시한다.

## 7. Python 직접 실행 (선택)

Docker 실행 대신 코드 확인에 사용할 수 있다. 저장소 루트에서 실행한다.

```powershell
python -m venv .venv
.venv/Scripts/python -m pip install -r dashboard/requirements.txt
.venv/Scripts/python -m streamlit run dashboard/app.py
```

`.env`는 이 Python 명령에서 자동 로드하지 않는다. 직접 실행의 환경 변수는 PowerShell에서 지정한다. 예를 들어 `$env:DASHBOARD_PASSWORD = '본인이 지정한 값'`으로 설정할 수 있다. 같은 포트의 Docker와 동시에 실행하지 않는다.

## 8. 팀원에게 전달할 안내

```text
공용 대시보드 주소: 실제 접속 확인을 마친 URL
접속 비밀번호: 별도 전달

본인 메뉴 → 데이터 추가·설정 → 종류·이름 지정
→ CSV/JSON 선택 → 열 연결·정상/이상 표현 지정
→ 연결 확인 → 서버에 등록 → 등록 데이터 보기

공용 화면 이용만 할 때 Docker/WSL 설치는 필요 없습니다.
개인 localhost와 공용 서버는 별도 저장소입니다.
새 등록 자료가 보이지 않으면 화면을 새로고침해 주세요.
```


## 9. 실시간 그래프·리포트와 공동 접속

모델 성능 비교·평가 이미지·판정 분포·알림 현황·드리프트 추이를 실시간 조회에서 제공한다. 상세 범위와 누락값 처리는 [사용 설명서 9절](../dashboard/README.md#9-실시간-그래프와-평가-자료)을 따른다. HTML 리포트는 통합 Compose의 읽기 전용 reports 마운트에서 읽는다.

같은 네트워크 공동 접속 설정 도구는 [사용 설명서 10절](../dashboard/README.md#10-팀원-공동-접속)을 따른다. `.env.example`에는 공동 주소나 실제 비밀번호를 채워 커밋하지 않는다. `DASHBOARD_DATA_NOTICE`를 설정하면 데이터가 합성·부분 검증 자료임을 화면에 안내할 수 있다.
