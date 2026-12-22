# ② 시연 대조: 정상 → 실제 이상 → 미지 템플릿 → 깨진 입력 (피드백 2)

- 실행: 2026-12-22 10:43 KST · `python streamer/demo_sequence.py`
- 최종 모델: hdfs-anomaly v2 (champion, mlflow) · 기준값 0.4
- 감시 주기 (③ monitor_dag): 30초 (시연 모드, 판정 창 30초)
- 데이터: 배치 1 의 실제 블록. 미지 템플릿 = 정상 블록 + E30, 깨진 입력 = 정상 블록의 E5 = -1
  (실제 HDFS 데이터에는 E1~E29 밖 템플릿이 없어 만들어 넣음). 시연 블록은 `demo-` id 로 재학습·배치 지표와 분리
- 결과: 12/12 건이 기대와 같음

| 단계 | 기대 (HTTP · 응답 → DB) | 결과 | 일치 |
| --- | --- | --- | --- |
| 1 정상 | 200 ok → predictions | 200 ok → predictions (이상=0, v2) | ✅✅✅ |
| 2 실제 이상 | 200 ok → predictions | 200 ok → predictions (이상=1, v2) | ✅✅✅ |
| 3 미지 템플릿 | 202 held → quarantine unknown_template | 202 held → quarantine unknown_template | ✅✅✅ |
| 4 깨진 입력 | 422 rejected → quarantine invalid_input | 422 rejected → quarantine invalid_input | ✅✅✅ |

## 블록별

| 단계 | block_id | 정답 | HTTP | 응답 | 이상 판정 | 확률 | 미지 템플릿 | 모델 | 보낸 시각(KST) | 응답 시각(KST) | 응답 ms | DB 기록 | 일치 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 정상 | demo-blk_-5039185843194803543 | Success | 200 | ok | False | 0.0 |  | 2 | 10:43:19.696 | 10:43:19.850 | 154.4 | predictions (이상=0, v2) | ✅ |
| 1 정상 | demo-blk_9105673137515277081 | Success | 200 | ok | False | 0.0 |  | 2 | 10:43:20.150 | 10:43:20.339 | 188.7 | predictions (이상=0, v2) | ✅ |
| 1 정상 | demo-blk_3641135714559467247 | Success | 200 | ok | False | 0.0 |  | 2 | 10:43:20.640 | 10:43:20.824 | 184.1 | predictions (이상=0, v2) | ✅ |
| 2 실제 이상 | demo-blk_3714164441243136257 | Fail | 200 | ok | True | 1.0 |  | 2 | 10:43:21.127 | 10:43:21.318 | 190.8 | predictions (이상=1, v2) | ✅ |
| 2 실제 이상 | demo-blk_-5057408869195318440 | Fail | 200 | ok | True | 1.0 |  | 2 | 10:43:21.618 | 10:43:21.826 | 207.9 | predictions (이상=1, v2) | ✅ |
| 2 실제 이상 | demo-blk_-4992124487297454271 | Fail | 200 | ok | True | 1.0 |  | 2 | 10:43:22.127 | 10:43:22.270 | 143.3 | predictions (이상=1, v2) | ✅ |
| 3 미지 템플릿 | demo-blk_6075940081299045771 | Success | 202 | held |  | 0.0 | E30 | 2 | 10:43:22.573 | 10:43:22.758 | 186.0 | quarantine unknown_template | ✅ |
| 3 미지 템플릿 | demo-blk_-4059334154086455104 | Success | 202 | held |  | 0.0 | E30 | 2 | 10:43:23.059 | 10:43:23.224 | 165.1 | quarantine unknown_template | ✅ |
| 3 미지 템플릿 | demo-blk_-4387744812772876263 | Success | 202 | held |  | 0.0 | E30 | 2 | 10:43:23.524 | 10:43:23.723 | 198.3 | quarantine unknown_template | ✅ |
| 4 깨진 입력 | demo-blk_-2129645626864843337 | Success | 422 | rejected |  |  |  | 2 | 10:43:24.027 | 10:43:24.047 | 20.4 | quarantine invalid_input | ✅ |
| 4 깨진 입력 | demo-blk_5705487347060551496 | Success | 422 | rejected |  |  |  | 2 | 10:43:24.348 | 10:43:24.365 | 17.3 | quarantine invalid_input | ✅ |
| 4 깨진 입력 | demo-blk_-5466398306769382744 | Success | 422 | rejected |  |  |  | 2 | 10:43:24.665 | 10:43:24.673 | 7.8 | quarantine invalid_input | ✅ |
