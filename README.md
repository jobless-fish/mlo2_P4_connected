# MLOps C주제: IT 운영 시스템 로그 장애

운영팀이 분산시스템 로그의 이상 징후를 판단하도록 돕고, 장애 감지 모델의 학습·버전 관리·API 제공·모니터링·복구를 연결한 MLOps 운영 흐름을 QA 관점에서 검증한다.

현재 단계는 데이터 확인과 구현·QA 기준 정리다. 모델 학습과 MLOps 기능 구현·운영 성능 검증은 아직 수행하지 않았다.

대시보드의 별도 진행 상태: 파트별 4개 메뉴와 파일 종류·열 연결 설정, 서버 저장을 지원하는 Streamlit 틀을 추가했다. 실행과 서버 배포 구성은 [대시보드 가이드](dashboard/README.md)를 참고한다. 외부 서버 배포와 다른 파트 서비스 연동은 아직 하지 않았다.

팀원은 대시보드 가이드의 **공통 설치 → 실행 → ①~④ 본인 파트 → ⑤ 공용 통합** 순서로 읽는다. 공용 URL에서 등록·조회만 할 때는 Docker·WSL 설치가 필요 없다. 직접 실행하는 Windows 개발 환경은 계획서의 Docker Desktop(WSL2) 기준을 따른다.

- [프로젝트 가이드](docs/PROJECT_GUIDE.md): 주제 요구사항, 전달받은 강사 의견, 범위, 분석·QA 기준
- [MLOps 구현·검증 기준](docs/MLOPS_REQUIREMENTS.md): 사용자 제공 7개 구현 항목, 산출물, 완료 증거와 실패 시나리오
- [데이터 확인](docs/DATA_REVIEW.md): 파일 구조, 라벨 단위, 전체 집계 및 해석 주의점
- [진행 기록](docs/STATUS.md): 완료 사항과 다음 작업
- [원본 검사 결과](reports/data_inventory.json): 재현 가능한 체크섬·전체 로그 집계

원본은 각자 [Zenodo 지정 v8](https://zenodo.org/records/8196385)에서 `HDFS_v1.zip`, `BGL.zip`을 받는다. 다운로드한 ZIP을 기본 Downloads 폴더에 둔 뒤 아래 명령으로 검사한다. Python 표준 라이브러리만 사용하고 대용량 로그를 풀지 않는다.

```powershell
python scripts/inspect_data.py
# 다운로드 위치가 다를 때
python scripts/inspect_data.py --source-dir 'D:/datasets'
```

원본 및 임시 PDF 렌더는 Git에서 제외한다. 출처와 논문을 결과물에 표기하며, 데이터 복사본 배포 시 원문의 라이선스 고지를 보존한다.
