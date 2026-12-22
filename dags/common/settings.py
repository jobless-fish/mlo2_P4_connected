"""③ 자동화 설정 한곳 (WBS 3.4).

값은 환경 변수(.env)로 바꿀 수 있고, 없으면 아래 기본값을 쓴다.
DEMO_MODE=1 이면 시연용 짧은 주기를 쓴다.
ALWAYS_ON=1 이면 24시간 운영 서버(k3s 한 대 + Airflow compose)용 값을 쓴다 (아래 "24시간 운영").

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
- 태스크 시간 제한(Airflow execution_timeout): 멈춘 작업도 실패로 바꿔 재시도·실패 알림이 가게 한다.
  monitor_dag 는 MONITOR_TIMEOUT_SEC(평소 300초, 시연 60초, 24시간 120초), 나머지 DAG 는 TASK_TIMEOUT_SEC(1800초). 0 이면 없음.
- 메일: 기본은 MailHog(로그인·암호화 없음). 실제 메일함으로 보내려면 SMTP_HOST·SMTP_PORT 에 메일 서버를,
  SMTP_USER·SMTP_PASSWORD(앱 비밀번호)를 넣는다. SMTP_SECURITY=auto 면 465 → ssl, 587 → starttls, 그 밖은 none.
  비밀번호는 .env 에만 두고 로그·요약·기록에 남기지 않는다.

24시간 운영 (ALWAYS_ON=1, 팀 합의 12.10: k3s 한 대, 적은 데이터로 하루 종일 도는 시연)
- 재생: k3s CronJob 이 매시 정각 dags/common/replay.py 를 부른다. 1시간 = 1칸, 칸마다 1~10일차와 변형 배치(drift)를
  차례로 ② 송신기로 5초에 1건(REPLAY_RATE=0.2) 보낸다. 칸이 돌 때마다 일차 파일의 다음 조각을 보낸다.
- 감시 1분마다: 정상 판정(이상 3~5%)은 1분 12건으로는 알림 기준(이상 10건)에 닿지 않고,
  나쁜 모델(모든 블록 경보)은 2분 안에 롤백된다. 같은 알림은 30분에 한 번.
- 같은 일차가 다음 바퀴에 다시 들어오면(새 판정 DRIFT_RECHECK_MIN_ROWS 건 이상) 드리프트를 다시 잰다.
- 정리(cleanup_dag, 매일 03:30 KST): predictions·labels 는 KEEP_DAYS(7)일, Airflow 로그는 AIRFLOW_LOG_KEEP_DAYS(3)일.
  alerts·drift 는 작아서 지우지 않는다.
- D1 요약(export_dag, 10분마다): CF_ACCOUNT_ID·D1_DATABASE_ID·CF_API_TOKEN 이 있을 때만. 토큰은 비밀이라 .env 에만.

허브 사본 (모드와 상관없이, hubpush_dag): HUB_URL·HUB_DASH_KEY 가 있으면 HUB_PUSH_EVERY_SEC(600)초마다 운영 DB·재생 상태·
  드리프트 리포트를 뷰엉이 허브로 보내, PC 가 꺼져도 허브 대시보드 주소에서 마지막 운영 기록이 보인다. 열쇠는 비밀이라 .env 에만.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import timedelta, timezone
from pathlib import Path

# dags/common/settings.py → 저장소 루트
_ROOT = Path(__file__).resolve().parents[2]

ALERT_KINDS = ("anomaly", "pipeline", "rollback", "drift", "model")
SMTP_SECURITY = ("none", "starttls", "ssl")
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


def _timeout(name: str, default: int) -> timedelta | None:
    """초. 0 이하면 시간 제한 없음(None)."""
    sec = _int(name, default)
    return timedelta(seconds=sec) if sec > 0 else None


def _smtp_security(port: int) -> str:
    """SMTP_SECURITY: auto(기본) 면 465 → ssl, 587 → starttls, 그 밖(MailHog 1025 등) → none."""
    raw = _text("SMTP_SECURITY", "auto").lower()
    if raw == "auto":
        return {465: "ssl", 587: "starttls"}.get(port, "none")
    if raw not in SMTP_SECURITY:
        raise ValueError(f"SMTP_SECURITY 는 auto, {', '.join(SMTP_SECURITY)} 중 하나여야 합니다: {raw!r}")
    return raw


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
    alert_window: timedelta     # [이상] 판정 창: 감시 시각부터 이만큼 거슬러 센다 (감시 주기와 따로)
    alert_group_gap: timedelta  # 0 이 아니면 묶음 알림: 조건이 이 간격 안에서 다시 채워지면 같은 장애로 보고 새로 알리지 않는다
    alert_remind: timedelta     # 묶음 중 '[이상 지속]' 을 다시 보내는 간격 (0 이면 장애가 끝날 때까지 다시 안 보냄)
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
    drift_threshold: float   # ③ 은 쓰지 않는다: 감지는 ④ 가 정함 (주요 묶음 4개 중 2개 이상). ⑤ 화면 기준선·예전 .env 호환용
    noday_as: str        # day 없이 들어온 판정 묶음을 이 일차로 본다 ("" 이면 보지 않음)
    noday_min: int       # 그 묶음이 이 건수 이상일 때만
    # 알림 보낼 곳
    slack_alerts: str
    slack_pipeline: str
    smtp_host: str
    smtp_port: int
    mail_from: str
    mail_to: tuple[str, ...]
    smtp_user: str = ""             # 있으면 로그인한다 (실제 메일함으로 보낼 때)
    smtp_password: str = field(default="", repr=False)   # 비밀: 로그·요약·기록에 남기지 않는다
    smtp_security: str = "none"     # none | starttls | ssl
    # 태스크 시간 제한 (Airflow execution_timeout, None 이면 없음)
    monitor_timeout: timedelta | None = None   # monitor_dag
    task_timeout: timedelta | None = None      # drift·train·cleanup·export·hubpush_dag
    # 24시간 운영
    always_on: bool = False
    keep_days: int = 7              # predictions·labels 를 남기는 날 수 (0 이면 지우지 않음)
    log_keep_days: int = 3          # Airflow 작업 로그를 남기는 날 수 (0 이면 지우지 않음)
    airflow_log_dir: Path = Path("/opt/airflow/logs")
    airflow_db_clean: bool = True   # cleanup_dag 가 'airflow db clean' 으로 Airflow 메타DB 의 옛 실행 기록도 지운다
    recheck_min: int = 100          # 이미 잰 일차에 새 판정이 이만큼 쌓이면 드리프트를 다시 잰다
    keep_batches: int = 3           # 정리할 때 날짜와 상관없이 남기는 최근 배치 수 (④ 재학습이 최근 3배치의 판정·정답을 읽는다)
    # 재학습 검수 정답 기다리기 (④ ReviewNotReady → 실패가 아니라 나중에 다시)
    review_wait: timedelta = timedelta(minutes=10)    # 다시 확인하는 간격
    review_timeout: timedelta = timedelta(hours=24)   # 이만큼 기다려도 안 오면 이번 재학습은 건너뜀 (실패 아님)
    # Cloudflare D1 (운영 요약 바깥 사본)
    d1_account: str = ""
    d1_database: str = ""
    d1_token: str = field(default="", repr=False)        # 비밀: 로그·요약·기록에 남기지 않는다
    d1_api: str = "https://api.cloudflare.com/client/v4"
    d1_every: timedelta = timedelta(minutes=10)
    # 뷰엉이 허브 서버 사본 (PC 가 꺼져도 허브에서 ⑤ 대시보드가 보이게)
    hub_url: str = ""
    hub_key: str = field(default="", repr=False)   # 비밀(전송 열쇠): 로그·요약·기록·repr 에 남기지 않는다
    hub_every: timedelta = timedelta(minutes=10)
    # 재생 (k3s CronJob → replay.py → ② 송신기)
    replay_slot: timedelta = timedelta(hours=1)
    replay_rate: float = 0.2
    replay_fill: float = 0.9        # 칸 길이의 이만큼만 보낸다 (다음 칸 전에 끝나도록)
    replay_items: tuple[str, ...] = tuple(str(i) for i in range(1, 11)) + ("drift",)
    replay_label_delay: float = 60.0

    @property
    def d1_on(self) -> bool:
        return bool(self.d1_account and self.d1_database and self.d1_token)

    @property
    def export_every(self) -> timedelta | None:
        """export_dag 스케줄: D1 설정이 없으면 돌지 않는다(손 실행만)."""
        return self.d1_every if self.d1_on else None

    @property
    def hub_on(self) -> bool:
        return bool(self.hub_url and self.hub_key)

    @property
    def hub_schedule(self) -> timedelta | None:
        """hubpush_dag 스케줄: 허브 설정이 없으면 돌지 않는다(손 실행만)."""
        return self.hub_every if self.hub_on else None

    @property
    def cleanup_schedule(self) -> str | None:
        """cleanup_dag 스케줄: 24시간 운영일 때만 매일 03:30 KST(18:30 UTC). 아니면 손 실행만."""
        return "30 18 * * *" if self.always_on else None

    @property
    def replay_rows(self) -> int:
        """한 칸에 보낼 건수: 칸 길이 × 초당 건수 × fill."""
        return max(1, int(self.replay_slot.total_seconds() * self.replay_rate * self.replay_fill))

    @property
    def schedule(self):
        """monitor_dag 스케줄: 분 단위로 나누어떨어지면 cron(*/5 * * * *), 아니면 간격."""
        sec = int(self.monitor_every.total_seconds())
        if sec % 60 == 0 and 60 % (sec // 60) == 0:
            return f"*/{sec // 60} * * * *" if sec > 60 else "* * * * *"
        return self.monitor_every

    def mail_summary(self) -> str:
        """메일 설정 한 줄. 계정·비밀번호는 빼고 로그인 여부만."""
        if not self.smtp_host:
            return "꺼짐"
        extra = [x for x in (self.smtp_security if self.smtp_security != "none" else "",
                             "로그인" if self.smtp_user else "") if x]
        return f"{self.smtp_host}:{self.smtp_port}" + (f" ({', '.join(extra)})" if extra else "")

    def summary(self) -> str:
        """비밀(웹훅 주소·메일 비밀번호)은 빼고 한 줄로."""
        sec = lambda t: int(t.total_seconds())  # noqa: E731
        limit = lambda t: f"{sec(t)}초" if t else "없음"  # noqa: E731
        mode = "시연" if self.demo else "24시간" if self.always_on else "평소"
        return (f"모드={mode} · 감시 {sec(self.monitor_every)}초마다"
                f" · 알림 {self.alert_rate * 100:g}% 이상·이상 {self.alert_min}건 이상(최근 {sec(self.alert_window)}초)"
                + (f" · 묶음 {sec(self.alert_group_gap)}초 안에 다시 채우면 같은 장애"
                   + (f"·{sec(self.alert_remind)}초마다 지속 알림" if self.alert_remind else "")
                   if self.alert_group_gap else f" · 같은 알림 {sec(self.alert_cooldown)}초에 한 번")
                + f" · 재시도 {self.retries}회 {sec(self.retry_delay)}초부터(최대 {sec(self.retry_max_delay)}초)"
                f" · 시간 제한 감시 {limit(self.monitor_timeout)}·그 밖 {limit(self.task_timeout)}"
                f" · 롤백 {self.rollback_cycles}주기 연속 {self.rollback_rate * 100:g}% 이상"
                f" · API {self.api_url} · DB {self.ops_db}"
                f" · Slack #alerts {'켜짐' if self.slack_alerts else '꺼짐'}"
                f" · Slack #pipeline {'켜짐' if self.slack_pipeline else '꺼짐'}"
                f" · 메일 {self.mail_summary()}"
                f" · D1 {'켜짐' if self.d1_on else '꺼짐'}"
                f" · 허브 사본 {'켜짐' if self.hub_on else '꺼짐'}"
                f" · 정답 대기 {sec(self.review_wait)}초마다·최대 {sec(self.review_timeout)}초"
                + (f" · 보관 {self.keep_days}일(최근 {self.keep_batches}배치는 계속)" if self.always_on else ""))


def replay_items(text: str) -> tuple[str, ...]:
    """"1-10,drift" → ("1", …, "10", "drift"). 숫자 범위와 이름을 쉼표로 섞어 쓴다."""
    out: list[str] = []
    for part in (x.strip() for x in text.split(",")):
        if not part:
            continue
        a, sep, b = part.partition("-")
        if sep and a.strip().isdigit() and b.strip().isdigit():
            lo, hi = int(a), int(b)
            if lo > hi:
                raise ValueError(f"REPLAY_ITEMS 범위가 거꾸로입니다: {part!r}")
            out.extend(str(i) for i in range(lo, hi + 1))
        elif part.isdigit() or part.replace("_", "").isalnum():
            out.append(str(int(part)) if part.isdigit() else part)
        else:
            raise ValueError(f"REPLAY_ITEMS 는 1-10,drift 처럼 씁니다: {part!r}")
    if not out:
        raise ValueError("REPLAY_ITEMS 가 비었습니다")
    return tuple(out)


def load() -> Settings:
    demo = _flag("DEMO_MODE")
    always = _flag("ALWAYS_ON")
    root = Path(_text("PROJECT_DIR") or _ROOT)
    if demo:
        # 30초 주기, 재시도 10초 뒤 1번, 쿨다운 3분.
        #   API 를 멈추면 1분 안에 실패 알림 1건 (WBS 3.4): 다음 주기까지 ≤30초 + 대기 5초×2 + 10초
        #   나쁜 모델을 넣으면 2주기(약 1분) 안에 롤백 (WBS 3.5)
        #   태스크 시간 제한: 감시 60초 (다음 주기가 30초 뒤라 멈춘 감시를 오래 두지 않는다)
        d = dict(every=30, cooldown=180, retries=1, retry_delay=10, retry_max=10, drift_every=60, quiet=20,
                 monitor_timeout=60, review_wait=30, window=30, group=0, remind=0)
    elif always:
        # 24시간: 1분마다 감시(적은 데이터로도 나쁜 모델은 2분 안에 롤백), 같은 알림은 30분에 한 번,
        #   재시도는 짧게 2번 (다음 감시가 1분 뒤라 오래 기다리지 않는다)
        # [이상] 은 최근 50분(0.2건/초 × 50분 = 600블록, ① 운영 평가의 판정 창)을 세고,
        #   조건이 30분 안에 다시 채워지면 같은 장애로 묶어 4시간마다 '[이상 지속]' 만 보낸다
        #   (① 평가 5일차: 50분 창마다 알리면 24시간 27.8건 → 묶음 6.0건, 예산 12건. docs/evidence/part3_alert_budget.md)
        d = dict(every=60, cooldown=1800, retries=2, retry_delay=15, retry_max=30, drift_every=600, quiet=300,
                 monitor_timeout=120, review_wait=600, window=3000, group=1800, remind=14400)
    else:
        d = dict(every=300, cooldown=0, retries=3, retry_delay=30, retry_max=120, drift_every=600, quiet=300,
                 monitor_timeout=300, review_wait=600, window=300, group=0, remind=0)
    drift_every = _int("DRIFT_EVERY_SEC", d["drift_every"])
    every = _int("MONITOR_EVERY_SEC", d["every"])
    shared_hook = _text("SLACK_WEBHOOK_URL")  # 채널을 나누지 않을 때 하나만 넣어도 된다
    smtp_port = _int("SMTP_PORT", 1025)
    smtp_user = _text("SMTP_USER")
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
        # 감시 주기만 바꾸면 판정 창도 따라간다 (ALERT_WINDOW_SEC 를 따로 주지 않은 시연·평소 모드)
        alert_window=_sec("ALERT_WINDOW_SEC", d["window"] if d["window"] != d["every"] else every),
        alert_group_gap=_sec("ALERT_GROUP_GAP_SEC", d["group"]),
        alert_remind=_sec("ALERT_REMIND_SEC", d["remind"]),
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
        smtp_host="" if _text("SMTP_HOST", "mailhog").lower() in ("-", "none", "off") else _text("SMTP_HOST", "mailhog"),
        smtp_port=smtp_port,
        # 실제 메일 서버(Gmail 등)는 보내는 사람이 로그인 계정과 같아야 해서, 따로 안 정하면 SMTP_USER 를 쓴다
        mail_from=_text("ALERT_EMAIL_FROM", smtp_user or "airflow@hdfs-ops.local"),
        mail_to=tuple(x.strip() for x in _text("ALERT_EMAIL_TO", "team@hdfs-ops.local").split(",") if x.strip()),
        smtp_user=smtp_user,
        smtp_password=os.environ.get("SMTP_PASSWORD", "").strip(),  # Windows .env 의 줄 끝 \r 등
        smtp_security=_smtp_security(smtp_port),
        monitor_timeout=_timeout("MONITOR_TIMEOUT_SEC", d["monitor_timeout"]),
        task_timeout=_timeout("TASK_TIMEOUT_SEC", 1800),
        always_on=always,
        keep_days=_int("KEEP_DAYS", 7),
        log_keep_days=_int("AIRFLOW_LOG_KEEP_DAYS", 3),
        airflow_log_dir=Path(_text("AIRFLOW_LOG_DIR", "/opt/airflow/logs")),
        airflow_db_clean=_flag("AIRFLOW_DB_CLEAN", True),
        recheck_min=_int("DRIFT_RECHECK_MIN_ROWS", _int("NODAY_MIN_ROWS", 100)),
        keep_batches=_int("KEEP_BATCHES", 3),
        review_wait=_sec("REVIEW_WAIT_SEC", d["review_wait"]),
        review_timeout=_sec("REVIEW_TIMEOUT_SEC", 86400),
        d1_account=_text("CF_ACCOUNT_ID"),
        d1_database=_text("D1_DATABASE_ID"),
        d1_token=_text("CF_API_TOKEN"),
        d1_api=_text("CF_API_BASE", "https://api.cloudflare.com/client/v4").rstrip("/"),
        d1_every=_sec("D1_EXPORT_EVERY_SEC", 600),
        hub_url=_text("HUB_URL").rstrip("/"),
        hub_key=_text("HUB_DASH_KEY"),
        hub_every=_sec("HUB_PUSH_EVERY_SEC", 600),
        replay_slot=_sec("REPLAY_SLOT_SEC", 3600),
        replay_rate=_num("REPLAY_RATE", 0.2),
        replay_fill=_num("REPLAY_FILL", 0.9),
        replay_items=replay_items(_text("REPLAY_ITEMS", "1-10,drift")),
        replay_label_delay=_num("REPLAY_LABEL_DELAY_SEC", 60),
    )
    for name, value in (("ALERT_RATE", s.alert_rate), ("ROLLBACK_RATE", s.rollback_rate),
                        ("DRIFT_SHARE_THRESHOLD", s.drift_threshold)):
        if not 0 < value <= 1:
            raise ValueError(f"{name} 는 0 보다 크고 1 이하인 비율이어야 합니다 (4% → 0.04): {value}")
    if s.rollback_rate <= s.alert_rate:
        raise ValueError("ROLLBACK_RATE 는 ALERT_RATE 보다 커야 합니다 (롤백은 알림보다 훨씬 나쁜 경우)")
    if s.monitor_every.total_seconds() < 30:
        raise ValueError("MONITOR_EVERY_SEC 는 30초 이상이어야 합니다")
    if s.alert_window < s.monitor_every:
        raise ValueError("ALERT_WINDOW_SEC 는 MONITOR_EVERY_SEC 이상이어야 합니다 (판정 창이 감시 주기보다 짧으면 빈 구간이 생김)")
    if s.alert_group_gap.total_seconds() < 0 or s.alert_remind.total_seconds() < 0:
        raise ValueError("ALERT_GROUP_GAP_SEC·ALERT_REMIND_SEC 는 0(끔) 이상이어야 합니다")
    if s.alert_group_gap and s.alert_group_gap < s.monitor_every:
        raise ValueError("ALERT_GROUP_GAP_SEC 는 0(끔) 또는 MONITOR_EVERY_SEC 이상이어야 합니다")
    if s.rollback_cycles < 1 or s.retries < 0 or s.alert_min < 1 or s.noday_min < 1:
        raise ValueError("ROLLBACK_CYCLES·ALERT_MIN_ANOMALIES·NODAY_MIN_ROWS 는 1 이상, TASK_RETRIES 는 0 이상이어야 합니다")
    if s.keep_days < 0 or s.log_keep_days < 0 or s.recheck_min < 1 or s.keep_batches < 0:
        raise ValueError("KEEP_DAYS·AIRFLOW_LOG_KEEP_DAYS·KEEP_BATCHES 는 0 이상, DRIFT_RECHECK_MIN_ROWS 는 1 이상이어야 합니다")
    if s.review_wait.total_seconds() < 10 or s.review_timeout < s.review_wait:
        raise ValueError("REVIEW_WAIT_SEC 는 10 이상, REVIEW_TIMEOUT_SEC 는 REVIEW_WAIT_SEC 이상이어야 합니다")
    if not (s.replay_rate > 0 and 0 < s.replay_fill <= 1 and s.replay_slot.total_seconds() >= 60):
        raise ValueError("REPLAY_RATE 는 0 보다 크고, REPLAY_FILL 은 0~1, REPLAY_SLOT_SEC 는 60 이상이어야 합니다")
    if s.d1_every.total_seconds() < 60:
        raise ValueError("D1_EXPORT_EVERY_SEC 는 60 이상이어야 합니다")
    if s.hub_every.total_seconds() < 60:
        raise ValueError("HUB_PUSH_EVERY_SEC 는 60 이상이어야 합니다")
    if s.hub_url and not s.hub_url.startswith(("https://", "http://")):
        raise ValueError("HUB_URL 은 https:// 로 시작하는 허브 주소여야 합니다 (예: https://viewops-team.duckdns.org)")
    for name, limit in (("MONITOR_TIMEOUT_SEC", s.monitor_timeout), ("TASK_TIMEOUT_SEC", s.task_timeout)):
        if limit is not None and limit.total_seconds() < max(5, s.http_timeout):
            raise ValueError(f"{name} 는 0(없음) 또는 HTTP_TIMEOUT_SEC·5초 이상이어야 합니다: {int(limit.total_seconds())}")
    if s.smtp_password and not s.smtp_user:
        raise ValueError("SMTP_PASSWORD 를 쓰려면 SMTP_USER(로그인 계정)도 넣어야 합니다")
    return s


S = load()


def reload() -> Settings:
    """환경 변수를 다시 읽는다 (테스트·명령줄에서 사용). 다른 모듈은 settings.S 를 그때그때 읽는다."""
    global S
    S = load()
    return S
