"""③ 자동화 설정 한곳 (WBS 3.4).

값은 환경 변수(.env)로 바꿀 수 있고, 없으면 아래 기본값을 쓴다.
DEMO_MODE=1 이면 시연용 짧은 주기를 쓴다.

    from common import settings as cfg
    cfg.S.alert_rate      # 0.04

기획서 5장 + WBS 수정안 기준 (평소)
- 5분마다 점검 (*/5 * * * *, catchup=False). 집계 구간은 실행 구간에 고정한다 (멱등성).
- 재시도 3회, 지수 백오프 30 → 60 → 120초. 재시도를 다 쓴 뒤에만 실패 알림.
- 알림: 구간 이상 비율 ≥ 4% 그리고 이상 10건 이상 (WBS 3.4 수정안: 5% → 4%).
- 롤백: 경보 비율 ≥ 15% 가 2주기 연속이면 champion 을 previous 로.
- 기준값은 Day 4 에 실제 결과를 보고 조정한다 → 코드 대신 .env 만 고치면 된다.
- ② 송신기는 --file 로 보낸 변형 배치(data/day_drift.csv)를 day 없이(NULL) 저장한다 (part2-api 1차 구현).
  day 없는 판정이 NODAY_MIN_ROWS 건 이상 모이면 그 묶음을 NODAY_AS 일차("drift")로 보고 드리프트 검사한다.
  Swagger 로 몇 건 시험한 판정은 이 수에 못 미쳐서 검사 대상이 되지 않는다.
- 운영 DB 경로는 OPS_DB(③) → DB_PATH(②) → db/ops.db 순서로 찾는다 (팀 공통 명세서 12장·16장 #7).
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta, timezone
from pathlib import Path

# dags/common/settings.py → 저장소 루트
_ROOT = Path(__file__).resolve().parents[2]

ALERT_KINDS = ("anomaly", "pipeline", "rollback", "drift", "model")
KST = timezone(timedelta(hours=9), "KST")  # 사람이 읽는 문구의 시각
LOG_FORMAT = "%(asctime)s %(levelname)s %(message)s"  # 팀 공통 명세서 15장 (CLI 결과는 JSON 으로 print)


def _flag(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _num(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return float(default)
    try:
        return float(raw)
    except ValueError as error:
        raise ValueError(f"환경 변수 {name} 는 숫자여야 합니다: {raw!r}") from error


def _int(name: str, default: int) -> int:
    return int(_num(name, default))


def _text(name: str, default: str = "") -> str:
    raw = os.getenv(name)
    return default if raw is None or raw.strip() == "" else raw.strip()


def _sec(name: str, default: int) -> timedelta:
    return timedelta(seconds=_int(name, default))


def _db_path(root: Path) -> Path:
    """운영 DB 경로. ③ 은 OPS_DB, ② 는 DB_PATH 를 쓴다 (명세서 16장 #7 합의 전까지 둘 다 받는다).

    OPS_DB 가 먼저, 없으면 DB_PATH, 둘 다 없으면 <저장소>/db/ops.db.
    상대 경로(② 기본값 db/ops.db 등)는 작업 폴더가 아니라 저장소 루트 기준으로 푼다:
    Airflow 는 /opt/airflow 에서 돌기 때문에 작업 폴더 기준이면 다른 파일을 열게 된다.
    """
    raw = _text("OPS_DB") or _text("DB_PATH")
    if not raw:
        return root / "db" / "ops.db"
    path = Path(raw).expanduser()
    return path if path.is_absolute() else root / path


@dataclass(frozen=True)
class Settings:
    demo: bool
    project_dir: Path
    ops_db: Path
    data_dir: Path
    api_url: str
    http_timeout: float
    model_name: str
    # 감시 (monitor_dag)
    monitor_every: timedelta
    alert_rate: float
    alert_min: int
    alert_cooldown: timedelta
    # 재시도·실패 콜백
    retries: int
    retry_delay: timedelta
    retry_max_delay: timedelta
    # 자동 롤백
    rollback_rate: float
    rollback_cycles: int
    # 드리프트 (drift_dag)
    drift_every: timedelta | None
    drift_quiet: timedelta
    drift_threshold: float
    noday_as: str        # day 없이 들어온 판정 묶음을 이 일차로 본다 ("" 이면 보지 않음)
    noday_min: int       # 그 묶음이 이 건수 이상일 때만
    # 알림 보낼 곳
    slack_alerts: str
    slack_pipeline: str
    smtp_host: str
    smtp_port: int
    mail_from: str
    mail_to: tuple[str, ...]

    @property
    def schedule(self):
        """monitor_dag 스케줄: 분 단위로 나누어떨어지면 cron(*/5 * * * *), 아니면 간격."""
        sec = int(self.monitor_every.total_seconds())
        if sec % 60 == 0 and 60 % (sec // 60) == 0:
            return f"*/{sec // 60} * * * *" if sec > 60 else "* * * * *"
        return self.monitor_every

    def summary(self) -> str:
        """비밀(웹훅 주소)은 빼고 한 줄로."""
        sec = lambda t: int(t.total_seconds())  # noqa: E731
        return (f"모드={'시연' if self.demo else '평소'} · 감시 {sec(self.monitor_every)}초마다"
                f" · 알림 {self.alert_rate * 100:g}% 이상·이상 {self.alert_min}건 이상"
                f" · 재시도 {self.retries}회 {sec(self.retry_delay)}초부터(최대 {sec(self.retry_max_delay)}초)"
                f" · 롤백 {self.rollback_cycles}주기 연속 {self.rollback_rate * 100:g}% 이상"
                f" · API {self.api_url} · DB {self.ops_db}"
                f" · Slack #alerts {'켜짐' if self.slack_alerts else '꺼짐'}"
                f" · Slack #pipeline {'켜짐' if self.slack_pipeline else '꺼짐'}"
                f" · 메일 {f'{self.smtp_host}:{self.smtp_port}' if self.smtp_host else '꺼짐'}")


def load() -> Settings:
    demo = _flag("DEMO_MODE")
    root = Path(_text("PROJECT_DIR") or _ROOT)
    if demo:
        # 30초 주기, 재시도 10초 뒤 1번, 쿨다운 3분.
        #   API 를 멈추면 1분 안에 실패 알림 1건 (WBS 3.4): 다음 주기까지 ≤30초 + 대기 5초×2 + 10초
        #   나쁜 모델을 넣으면 2주기(약 1분) 안에 롤백 (WBS 3.5)
        d = dict(every=30, cooldown=180, retries=1, retry_delay=10, retry_max=10, drift_every=60, quiet=20)
    else:
        d = dict(every=300, cooldown=0, retries=3, retry_delay=30, retry_max=120, drift_every=600, quiet=300)
    drift_every = _int("DRIFT_EVERY_SEC", d["drift_every"])
    shared_hook = _text("SLACK_WEBHOOK_URL")  # 채널을 나누지 않을 때 하나만 넣어도 된다
    s = Settings(
        demo=demo,
        project_dir=root,
        ops_db=_db_path(root),
        data_dir=Path(_text("DATA_DIR") or root / "data"),
        api_url=_text("API_URL", "http://api:8000").rstrip("/"),
        http_timeout=_num("HTTP_TIMEOUT_SEC", 5),
        model_name=_text("MODEL_NAME", "hdfs-anomaly"),
        monitor_every=_sec("MONITOR_EVERY_SEC", d["every"]),
        alert_rate=_num("ALERT_RATE", 0.04),
        alert_min=_int("ALERT_MIN_ANOMALIES", 10),
        alert_cooldown=_sec("ALERT_COOLDOWN_SEC", d["cooldown"]),
        retries=_int("TASK_RETRIES", d["retries"]),
        retry_delay=_sec("TASK_RETRY_DELAY_SEC", d["retry_delay"]),
        retry_max_delay=_sec("TASK_RETRY_MAX_DELAY_SEC", d["retry_max"]),
        rollback_rate=_num("ROLLBACK_RATE", 0.15),
        rollback_cycles=_int("ROLLBACK_CYCLES", 2),
        drift_every=timedelta(seconds=drift_every) if drift_every > 0 else None,
        drift_quiet=_sec("DRIFT_QUIET_SEC", d["quiet"]),
        drift_threshold=_num("DRIFT_SHARE_THRESHOLD", 0.25),
        noday_as="" if _text("NODAY_AS", "drift").lower() in ("off", "none", "-") else _text("NODAY_AS", "drift"),
        noday_min=_int("NODAY_MIN_ROWS", 100),
        slack_alerts=_text("SLACK_WEBHOOK_ALERTS") or shared_hook,
        slack_pipeline=_text("SLACK_WEBHOOK_PIPELINE") or shared_hook,
        smtp_host=_text("SMTP_HOST", "mailhog"),
        smtp_port=_int("SMTP_PORT", 1025),
        mail_from=_text("ALERT_EMAIL_FROM", "airflow@hdfs-ops.local"),
        mail_to=tuple(x.strip() for x in _text("ALERT_EMAIL_TO", "team@hdfs-ops.local").split(",") if x.strip()),
    )
    for name, value in (("ALERT_RATE", s.alert_rate), ("ROLLBACK_RATE", s.rollback_rate),
                        ("DRIFT_SHARE_THRESHOLD", s.drift_threshold)):
        if not 0 < value <= 1:
            raise ValueError(f"{name} 는 0 보다 크고 1 이하인 비율이어야 합니다 (4% → 0.04): {value}")
    if s.rollback_rate <= s.alert_rate:
        raise ValueError("ROLLBACK_RATE 는 ALERT_RATE 보다 커야 합니다 (롤백은 알림보다 훨씬 나쁜 경우)")
    if s.monitor_every.total_seconds() < 30:
        raise ValueError("MONITOR_EVERY_SEC 는 30초 이상이어야 합니다")
    if s.rollback_cycles < 1 or s.retries < 0 or s.alert_min < 1 or s.noday_min < 1:
        raise ValueError("ROLLBACK_CYCLES·ALERT_MIN_ANOMALIES·NODAY_MIN_ROWS 는 1 이상, TASK_RETRIES 는 0 이상이어야 합니다")
    return s


S = load()


def reload() -> Settings:
    """환경 변수를 다시 읽는다 (테스트·명령줄에서 사용). 다른 모듈은 settings.S 를 그때그때 읽는다."""
    global S
    S = load()
    return S
