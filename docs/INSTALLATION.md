# 가상화 실행 환경 설치

Windows PC에서 대시보드를 직접 실행하기 위한 안내다. 공용 URL에서 등록·조회만 하는 이용자는 설치하지 않는다.

## 1. 필요한 환경

```text
Windows
└─ WSL2: Linux 컨테이너 실행 기반
   └─ Docker Desktop
      └─ 대시보드 컨테이너 + 영구 저장 볼륨
```

이 안내는 WSL2 기반 Docker Desktop을 사용한다. 별도 VMware·VirtualBox VM은 필요 없다. 별도 Ubuntu 배포판도 Windows PowerShell에서 Docker를 실행하는 데 필수는 아니다.

Linux 서버에는 WSL2 없이 Docker Engine·Compose를 준비한다. macOS는 해당 OS용 Docker Desktop을 설치한다. 아래 명령은 Windows PowerShell 기준이다.

## 2. 설치 전 확인

1. `Win + R` → `winver`로 Windows 버전·빌드를 확인한다.
2. [Docker 공식 Windows 요구사항](https://docs.docker.com/desktop/setup/install/windows-install/)에서 현재 OS·메모리·CPU 지원 조건을 확인한다.
3. 작업 관리자 → 성능 → CPU → **가상화: 사용**인지 확인한다.
4. 가상화가 꺼져 있으면 PC 제조사 또는 관리자의 안내에 따라 BIOS/UEFI의 Intel VT-x / AMD-V / SVM 설정을 확인한다. 메뉴 이름은 PC마다 다르다.
5. 이미 Docker가 정상 동작하는 PC라면 재설치하지 않고 5절의 설치 검증부터 진행한다.

## 3. WSL 준비

시작 메뉴에서 PowerShell을 **관리자 권한으로 실행**한다. 먼저 조회한다.

```powershell
wsl --version
wsl --status
```

WSL이 없으면 설치한다. 아래 옵션은 별도 Ubuntu 배포판을 함께 설치하지 않는다.

```powershell
wsl --install --no-distribution
```

재부팅 안내가 나오면 재부팅 후 PowerShell을 다시 열고 진행한다.

```powershell
wsl --update
wsl --set-default-version 2
wsl --version
```

이미 설치했다면 상태·업데이트만 확인한다. Docker 공식 안내상 WSL 최소 2.1.5 이상이 필요하며 현재 지원 버전을 사용한다. 관리자 정책으로 설치가 막히면 PC 관리자에게 요청한다.

### 선택: Ubuntu 터미널에서도 개발할 때

Windows PowerShell에서 Docker를 사용하는 이용자는 이 단계를 건너뛴다.

```powershell
wsl --install -d Ubuntu
wsl --list --verbose
# Ubuntu가 VERSION 1인 경우에만 실행
wsl --set-version Ubuntu 2
```

Ubuntu 첫 실행 시 Linux 사용자 이름·비밀번호를 설정한다. 비밀번호 입력 중 화면에 문자가 보이지 않는 것은 정상이다. Ubuntu 안에 Docker Engine을 별도로 중복 설치할 필요는 없다.

## 4. Docker Desktop 설치

1. [공식 Windows 설치 페이지](https://docs.docker.com/desktop/setup/install/windows-install/)에서 PC CPU에 맞는 설치 파일을 받는다. 일반적인 Intel/AMD PC는 x86_64다.
2. 설치 중 WSL2 사용 선택지가 나오면 선택한다. 설치하는 사용자가 약관·권한을 확인한다.
3. 필요한 재부팅을 마치고 Docker Desktop을 실행한다.
4. Settings → General → **Use WSL 2 based engine**을 확인한다. 자동 적용된 환경에서는 옵션이 표시되지 않을 수 있다.
5. 이 대시보드는 Linux 컨테이너다. Windows container mode라면 Docker 메뉴에서 **Switch to Linux containers**로 전환한다.
6. Ubuntu 터미널에서도 Docker를 쓸 사람만 Settings → Resources → WSL Integration에서 Ubuntu 통합을 설정한다.
7. Docker 엔진 시작이 완료될 때까지 기다린다.

## 5. 설치 검증

새 일반 PowerShell에서 실행한다.

```powershell
docker --version
docker compose version
docker info
docker run --rm hello-world
```

| 확인 항목 | 정상 기준 |
| --- | --- |
| docker --version | CLI 버전 표시 |
| docker compose version | Compose 버전 표시 |
| docker info | Server 정보까지 정상 조회 |
| hello-world | 이미지 다운로드 후 테스트 성공 메시지 |

CLI 버전만 표시되는 것으로 엔진 정상 여부를 판단하지 않는다. `docker_engine` 연결 오류는 Docker Desktop 실행과 Linux 엔진 시작부터 확인한다.

## 6. 저장소 받기

GitHub Desktop에서:

1. File → Clone repository → URL에 `https://github.com/jobless-fish/mlo2_P4_connected`를 입력한다.
2. 로컬 저장 위치를 고르고 Clone한다.
3. Fetch origin 후 **Current branch → part5-dashboard**를 선택한다.
4. 이미 로컬 저장소가 있다면 중복 Clone하지 않고 기존 저장소에서 변경사항을 확인한 뒤 브랜치를 전환한다.
5. Repository → Show in Explorer로 폴더를 연다. 주소창에 `powershell`을 입력해 저장소 루트에서 터미널을 연다.

CLI로 새로 받을 경우:

```powershell
git clone --branch part5-dashboard https://github.com/jobless-fish/mlo2_P4_connected.git
Set-Location mlo2_P4_connected
```

## 7. 설정하고 실행

MLflow·API·대시보드를 함께 실행하려면 [통합 실행 README](INTEGRATION.md)를 따른다. 아래는 파일 등록용 대시보드 단독 실행이며, 실시간 조회 대상은 별도로 설정해야 한다.

`compose.dashboard.yml`이 있는 저장소 루트에서 실행한다.

```powershell
if (-not (Test-Path -LiteralPath .env)) { Copy-Item -LiteralPath .env.example -Destination .env }
notepad .env
```

기존 `.env`가 있으면 덮어쓰지 않고 필요한 항목만 편집한다.

```dotenv
DASHBOARD_BIND_ADDRESS=127.0.0.1
DASHBOARD_PORT=8501
DASHBOARD_PASSWORD=
```

개인 확인은 기본값으로 실행한다. 공용 실행의 접속 주소·비밀번호는 [운영 설명서](OPERATIONS.md)를 따른다.

```powershell
docker compose -f compose.dashboard.yml config --quiet
docker compose -f compose.dashboard.yml up --build -d
docker compose -f compose.dashboard.yml ps
docker compose -f compose.dashboard.yml logs --tail 100 dashboard
```

브라우저에서 `http://localhost:8501`을 연다. 포트를 바꿨다면 그 포트를 사용한다. 최초 빌드는 다운로드 시간이 필요하다. 이 경로에서는 PC에 Python·Streamlit을 따로 설치하지 않는다.

## 8. 문제 해결

| 증상 | 확인 순서 |
| --- | --- |
| Docker 명령 없음 | 설치 완료 → 새 PowerShell → 버전 확인 |
| Docker 엔진 연결 실패 | Docker Desktop 실행 → 엔진 시작 → Linux containers → docker info |
| WSL 오류 | 버전 조회 → 업데이트 → 재부팅 → 가상화 상태 → 관리자 문의 |
| Compose 파일 없음 | Get-Location / Get-ChildItem으로 저장소 루트 확인 |
| 포트 사용 중 | 기존 실행 종료 또는 .env의 DASHBOARD_PORT 변경 |
| localhost 연결 거부 | Compose ps → logs → 설정 포트 확인 |

## 공식 자료

- [Docker Desktop WSL2 백엔드](https://docs.docker.com/desktop/features/wsl/)
- [Microsoft WSL 설치](https://learn.microsoft.com/en-us/windows/wsl/install)
- [Microsoft WSL 명령과 no-distribution 옵션](https://learn.microsoft.com/en-us/windows/wsl/basic-commands)
