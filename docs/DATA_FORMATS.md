# 데이터 형식 안내

실시간 조회는 [통합 실행 안내](INTEGRATION.md)를 따른다. 아래는 보조 기능이던 CSV/JSON 등록의 형식이다. 등록 파일 탭은 12/22에 빠져 지금 화면에서는 올리지 않으며, 열 이름과 값을 확인하는 참고용으로 남긴다.

## 파일 공통 규칙

- CSV 또는 JSON 파일을 등록한다. 기본 상한은 20MB·100,000행이다.
- CSV 첫 행에 서로 다른 열 이름이 있어야 한다. 빈 열 이름은 허용하지 않는다.
- CSV 인코딩은 UTF-8 또는 CP949, 구분자는 쉼표·탭·세미콜론 중 선택한다.
- JSON은 행 객체 배열이다. 중첩 객체·배열과 JSON Lines는 지원하지 않는다.
- 원본 파일 열 이름과 아래 항목 이름이 달라도 화면에서 연결할 수 있다.
- 필수 항목은 모든 행에 값이 있어야 한다. 선택 항목은 연결하지 않거나 빈 값으로 둘 수 있다.
- 연결하지 않은 원본 열도 파일에는 보존되지만 화면의 연결 항목 표에는 표시하지 않는다.
- 같은 원본 열을 두 항목에 중복 연결할 수 없다.

JSON 예:

```json
[
  {"block_id": "EXAMPLE_blk_1", "anomaly_prob": 0.9, "is_anomaly": 1},
  {"block_id": "EXAMPLE_blk_2", "anomaly_prob": 0.1, "is_anomaly": 0}
]
```

위 값과 `dashboard/examples/`의 파일은 모두 등록 형식 확인용 가상 데이터다.

## 종류별 항목

| 메뉴 | 데이터 종류 | 필수 항목 | 선택 항목 |
| --- | --- | --- | --- |
| 데이터·모델 | 학습·분할 데이터 | block_id | batch, label |
| 데이터·모델 | 모델 실험 비교 | model_name | model_version, f1, precision, recall, pr_auc, alerts_per_1k |
| 데이터·모델 | 모델 변경 이력 | model_version, action | ts, alias, reason, f1 |
| API·송신 | 블록 판정 결과 | block_id, anomaly_prob, is_anomaly | ts, batch, model_version |
| API·송신 | 지연 도착 정답 | block_id, label | batch, arrived_ts |
| 자동화 | 알림 이력 | kind, message | ts, sent_to |
| 자동화 | DAG 실행 상태 | dag_id, state | run_id, ts, try_number, reason |
| 드리프트 | 드리프트·성능 관측 | batch, drift_share | ts, detected, recall, pred_rate, true_rate, report_path |

## 값 설정

### 숫자

`anomaly_prob`, `drift_share`, `f1`, `precision`, `recall`, `pr_auc`, `pred_rate`, `true_rate`는 0~1 사이의 유한한 숫자다. 80%는 `0.8`로 입력한다. 범위를 벗어나거나 숫자가 아니면 등록하지 않는다.

`alerts_per_1k`는 1,000건당 이상 판정 수로 0~1,000의 유한한 숫자다. 예를 들어 `368.4`를 `0.3684`로 바꾸지 않는다.

### 정상·이상과 감지 여부

`label`, `is_anomaly`, `detected`를 연결하면 해당 파일의 참·거짓 표현을 지정한다.

| 파일 표현 | 이상/감지 값 | 정상/미감지 값 |
| --- | --- | --- |
| 1과 0 | 1 | 0 |
| true와 false | true | false |
| Anomaly와 Normal | Anomaly | Normal |
| Fail과 Success | Fail | Success |

선택한 항목마다 실제 의미를 확인한다. 앞뒤 공백과 대소문자는 무시해 비교한다. 설정과 다른 표현이 있으면 등록 오류가 나온다. 정상과 이상에 같은 값을 넣을 수 없다.

### 시각·버전·상태

- `ts`, `arrived_ts`는 원본 값을 표시한다. 가능한 경우 `2026-12-10T09:00:00+09:00`처럼 시간대를 포함해 전달한다. 등록 파일은 원본 시각을 유지한다. 실시간 DB 조회는 시간대 없는 값을 UTC로 해석하고 ISO의 Z·+00:00·오프셋 시각을 읽어 KST(+09:00)로 표시한다(허브 결정 #14). 기존 DB 값은 다시 쓰지 않는다.
- 서버 등록 시각은 UTC로 저장하고 등록 안내에서는 KST로 표시한다. 원본 데이터의 관측 시각과 별개다.
- `batch`는 배치 번호(1~4)다. 배치에 속하지 않는 행은 비워 둔다. 옛 일차(`day`)로 등록한 자료는 배치와 다른 값이라 열리지 않는다. 배치 기준 파일로 다시 등록한다(원본 파일은 보관된다).
- `model_version`, `alias`, `action`, `state`, `kind`는 파일 내용이다. 등록했다고 실제 모델·DAG·알림이 변경되지는 않는다.
- 등록 파일의 `report_path`는 문자열 표시만 한다. 실시간 드리프트 화면은 별도 공유 reports 폴더의 `drift_<batch>.html`을 읽어 격리된 리포트 영역에 표시한다.

## 표시 방식

- 판정 결과: 선택한 파일의 판정·이상 건수와 비율, 배치 열이 있으면 배치별 이상 건수.
- 실험 비교: 연결한 지표의 비교 그래프와 표.
- 드리프트: 파일에 담긴 비율 추이. 같은 배치가 중복되면 표로 표시.
- 나머지 종류: 연결한 항목을 표로 표시.
- 표는 최대 100행을 표시하며 파일 전체 행 수를 함께 안내한다.
- 여러 등록 파일과 판정/정답 파일을 자동 병합하지 않는다. 등록 파일을 선택해 각각 조회한다.

지금 화면이 읽는 자료는 [사용 설명서](../dashboard/README.md)에 있다.
