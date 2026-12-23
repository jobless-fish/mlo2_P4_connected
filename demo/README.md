# 시연 서버 (demo/server.py, 8600)

① 유성원이 12/22 에 전달한 시연 서버를 배치 기준(batch)으로 고친 판입니다 (허브 채팅 #84 요청).
대시보드 '시연' 탭이 `DEMO_URL` 로 이 서버의 `/state` 를 읽고 버튼은 `POST /run/<이름>` 을 부릅니다.

- 읽는 파일: `data/batches/batches.json`, `data/batches/batch_01~04.csv`(송신은 `streamer/send.py --batch N`)
- 읽는 표: ops.db 의 `predictions`·`labels`·`drift`·`drift_items`·`retrain_runs`(모두 `batch` 칸), Airflow train_dag conf `batch`
- 띄우기: `docker compose -f compose.yml -f compose.demo.yml --profile automation up -d` (시연 전용 DB 볼륨 `ops-db`)
- **'처음으로'(reset) 는 붙어 있는 DB 의 기록을 모두 지웁니다.** 운영 DB 에 붙이지 마세요.
- `demo/logs.json` 은 화면에 흘릴 실제 로그 줄입니다. 다시 만들 때: `python demo/prepare.py <HDFS.log>`
