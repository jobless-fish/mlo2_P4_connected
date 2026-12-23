"""알림 한곳 (WBS 3.2, 기획서 5-1·5-6): Slack 웹훅 · MailHog 메일 · ops.db `alerts` 기록 · 실패 콜백.

    from common.notify import notify
    notify("anomaly", "[이상] 최근 5분 2,000건 중 112건(5.6%) · 모델 v3 · 예: blk_…", tag="구간 14:00~14:05")

종류별 보낼 곳 (기획서 5-6)
    anomaly  이상 감지      Slack #alerts + 메일
    pipeline 파이프라인 실패 Slack #pipeline + 메일
    rollback 롤백          Slack #alerts + #pipeline + 메일
    model    승격·거부      Slack #pipeline
    drift    드리프트       Slack #alerts

중복 알림 방지
- tag: 같은 종류에 같은 tag(실행·구간)가 이미 alerts 에 있으면 다시 보내지 않는다 → "같은 DAG 실행·같은 종류 알림은 1번만".
- cooldown: 같은 종류·같은 제목(첫 " · " 앞)이 쿨다운 안에 있으면 건너뛴다. 시연 모드 기본 3분 (API 를 멈춘 동안 30초마다 알림이 쌓이지 않게).
보내기에 실패해도 기록은 남기고, 실제로 간 곳을 sent_to 에 적는다 (아무 데도 못 가면 "-").
채널마다 결과와 응답 시각은 alert_delivery 표에 따로 남긴다: delivered(Slack 2xx·SMTP 수락) · failed · not_configured
(발송처 설정이 없어도 '안 보냈다'는 줄이 남는다). Slack 은 웹훅이 받은 시각, 메일은 메일 서버가 받은 시각이다.
Slack 웹훅 주소·메일 비밀번호는 비밀이라 로그·기록에 남기지 않는다.
수신 환경 (피드백 2차 1): 보내는 글 끝줄에 모드·감시 주기·판정 창·받는 곳·보낸 시각을 적고, 받는 곳은 alert_delivery.detail 에도 남긴다.
받는 곳은 주소로 가린다: 실제 Slack · 실제 메일 서버 · 로컬 수신기 · 시험 메일함 (주소 자체는 적지 않는다). alerts.message 는 그대로다.

메일 (settings: SMTP_HOST·SMTP_PORT·SMTP_SECURITY·SMTP_USER·SMTP_PASSWORD)
- 기본은 MailHog(mailhog:1025, 로그인·암호화 없음). 받은 메일은 http://localhost:8025 에서 본다.
- 실제 메일함: 예) Gmail smtp.gmail.com:587 (starttls) + 계정 + 앱 비밀번호. 465 면 ssl 로 바로 암호화한다.

시험 (WBS 3.2 완료 기준 "테스트 메시지가 두 곳에 도착"):
    python dags/common/notify.py --test
"""
from __future__ import annotations

import json
import logging
import smtplib
import sqlite3
import ssl
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from email.message import EmailMessage
from pathlib import Path

if __package__ in (None, ""):  # 파일을 직접 실행할 때
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import settings as cfg  # noqa: E402
from common.opsdb import connect, ensure_alerts, iso, log_deliveries, utcnow  # noqa: E402

log = logging.getLogger("hdfs.notify")
SEP = " · "
ROUTES = {
    "anomaly": ("alerts", "email"),
    "pipeline": ("pipeline", "email"),
    "rollback": ("alerts", "pipeline", "email"),
    "model": ("pipeline",),
    "drift": ("alerts",),
}


LOCAL_HOSTS = ("localhost", "127.0.0.1", "::1", "host.docker.internal")
TEST_MAILBOXES = ("mailhog", "mailpit")


def receiver(route: str, s: cfg.Settings | None = None) -> str:
    """알림을 받는 곳의 종류. 웹훅 주소는 비밀이라 종류만 돌려준다. route 는 ROUTES 의 값(alerts·pipeline·email)."""
    s = s or cfg.S
    if route == "email":
        if not s.smtp_host:
            return "설정 없음"
        host = s.smtp_host.lower()
        return "시험 메일함" if host in LOCAL_HOSTS or host in TEST_MAILBOXES else "실제 메일 서버"
    url = s.slack_alerts if route == "alerts" else s.slack_pipeline
    if not url:
        return "설정 없음"
    host = (urllib.parse.urlsplit(url).hostname or "").lower()
    if host == "slack.com" or host.endswith(".slack.com"):
        return "실제 Slack"
    return "로컬 수신기" if host in LOCAL_HOSTS else "Slack 이 아닌 주소"


def environment_line(route: str, at: datetime, s: cfg.Settings | None = None) -> str:
    """수신 환경: 시연 모드 · 감시 30초마다 · 판정 창 30초 · 받는 곳 로컬 수신기 · 보낸 시각 12-22 10:32:36 KST"""
    s = s or cfg.S
    mode = "시연 모드" if s.demo else "24시간 운영" if s.always_on else "평소 운영"
    return SEP.join([f"수신 환경: {mode}", f"감시 {_span(s.monitor_every)}마다", f"판정 창 {_span(s.alert_window)}",
                     f"받는 곳 {receiver(route, s)}", f"보낸 시각 {at.astimezone(cfg.KST):%m-%d %H:%M:%S} KST"])


def _span(td: timedelta) -> str:
    sec = int(td.total_seconds())
    return f"{sec // 60}분" if sec % 60 == 0 else f"{sec}초"


def slack_result(text: str, channel: str = "alerts", s: cfg.Settings | None = None) -> tuple[str, str]:
    """Slack Incoming Webhook 으로 보낸다 → (상태, 자세히). 상태는 delivered · failed · not_configured."""
    s = s or cfg.S
    url = s.slack_alerts if channel == "alerts" else s.slack_pipeline
    if not url:
        return "not_configured", "웹훅 없음"
    body = json.dumps({"text": text}, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers={"Content-Type": "application/json; charset=utf-8"})
    try:
        with urllib.request.urlopen(req, timeout=s.http_timeout) as res:
            if 200 <= res.status < 300:
                return "delivered", f"HTTP {res.status}"
            log.warning("Slack #%s 전송 실패: 응답 %s", channel, res.status)
            return "failed", f"HTTP {res.status}"
    except Exception as error:  # 오류 문구에 웹훅 주소가 섞일 수 있어 종류만 남긴다
        log.warning("Slack #%s 전송 실패: %s", channel, type(error).__name__)
        code = getattr(error, "code", None)
        return "failed", f"HTTP {code}" if code else type(error).__name__


def send_slack(text: str, channel: str = "alerts", s: cfg.Settings | None = None) -> bool:
    """Slack Incoming Webhook 으로 보낸다. channel 은 alerts 또는 pipeline (웹훅이 채널마다 하나)."""
    return slack_result(text, channel, s)[0] == "delivered"


def send_email(subject: str, text: str, s: cfg.Settings | None = None) -> bool:
    """SMTP 로 보낸다. 시연·개발에서는 MailHog(1025)가 받고 localhost:8025 에서 본다.
    실제 메일 서버는 smtp_security(starttls·ssl)로 암호화하고 smtp_user 가 있으면 로그인한다 (인증서도 확인)."""
    return email_result(subject, text, s)[0] == "delivered"


def email_result(subject: str, text: str, s: cfg.Settings | None = None) -> tuple[str, str]:
    """메일을 보낸다 → (상태, 자세히). 메일 서버가 받으면(send_message 성공) delivered."""
    s = s or cfg.S
    if not s.smtp_host or not s.mail_to:
        return "not_configured", "SMTP_HOST 없음" if not s.smtp_host else "ALERT_EMAIL_TO 없음"
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = s.mail_from
    msg["To"] = ", ".join(s.mail_to)
    msg.set_content(text)
    try:
        if s.smtp_security == "ssl":
            smtp = smtplib.SMTP_SSL(s.smtp_host, s.smtp_port, timeout=s.http_timeout,
                                    context=ssl.create_default_context())
        else:
            smtp = smtplib.SMTP(s.smtp_host, s.smtp_port, timeout=s.http_timeout)
        with smtp:
            if s.smtp_security == "starttls":
                smtp.starttls(context=ssl.create_default_context())
            if s.smtp_user:
                smtp.login(s.smtp_user, s.smtp_password)
            smtp.send_message(msg)
        return "delivered", f"{s.smtp_host}:{s.smtp_port} 수락"
    except smtplib.SMTPAuthenticationError as error:  # 서버 응답 코드만 (계정·비밀번호는 남기지 않는다)
        log.warning("메일 로그인 실패 (%s:%s): 응답 %s · SMTP_USER·SMTP_PASSWORD(앱 비밀번호)를 확인하세요",
                    s.smtp_host, s.smtp_port, error.smtp_code)
        return "failed", f"로그인 실패 {error.smtp_code}"
    except Exception as error:
        log.warning("메일 전송 실패 (%s:%s, %s): %s: %s", s.smtp_host, s.smtp_port, s.smtp_security,
                    type(error).__name__, error)
        return "failed", type(error).__name__


def log_alert(con: sqlite3.Connection, kind: str, message: str, sent_to: str, ts: datetime | None = None) -> None:
    """alerts 표에 한 줄 (⑤ 대시보드가 읽는다)."""
    ensure_alerts(con)
    with con:
        con.execute("INSERT INTO alerts (ts, kind, message, sent_to) VALUES (?,?,?,?)",
                    (iso(ts or utcnow()), kind, message, sent_to))


def already_sent(con: sqlite3.Connection, kind: str, tag: str) -> bool:
    return con.execute("SELECT 1 FROM alerts WHERE kind=? AND instr(message, ?) > 0 LIMIT 1",
                       (kind, tag)).fetchone() is not None


def in_cooldown(con: sqlite3.Connection, kind: str, key: str, cooldown: timedelta,
                now: datetime | None = None) -> bool:
    if cooldown.total_seconds() <= 0:
        return False
    since = iso((now or utcnow()) - cooldown)
    return con.execute("SELECT 1 FROM alerts WHERE kind=? AND ts>=? AND substr(message, 1, ?)=? LIMIT 1",
                       (kind, since, len(key), key)).fetchone() is not None


def notify(kind: str, message: str, *, tag: str | None = None, cooldown: timedelta | None = None,
           cooldown_key: str | None = None, con: sqlite3.Connection | None = None,
           s: cfg.Settings | None = None) -> dict:
    """알림을 보내고 alerts 에 기록한다. 중복이면 보내지 않고 skipped 에 이유를 적어 돌려준다.
    ts 는 보냈으면 그 알림의 alerts.ts, 건너뛰었으면 건너뛴 시각."""
    s = s or cfg.S
    if kind not in ROUTES:
        raise ValueError(f"알림 종류는 {', '.join(cfg.ALERT_KINDS)} 중 하나여야 합니다: {kind!r}")
    message = " ".join(str(message).split())  # 한 줄로
    if not message:
        raise ValueError("알림 내용이 비었습니다")
    if tag and tag not in message:
        message = f"{message}{SEP}{tag}"
    own = con is None
    con = con or connect(s.ops_db)
    try:
        ensure_alerts(con)
        if tag and already_sent(con, kind, tag):
            log.info("같은 실행에서 이미 보낸 알림이라 건너뜀: [%s] %s", kind, tag)
            return {"kind": kind, "message": message, "sent_to": "", "skipped": "같은 실행", "ts": iso(utcnow())}
        key = cooldown_key or message.split(SEP, 1)[0]
        if cooldown is not None and in_cooldown(con, kind, key, cooldown):
            log.info("쿨다운 중이라 건너뜀: [%s] %s", kind, key)
            return {"kind": kind, "message": message, "sent_to": "", "skipped": "쿨다운", "ts": iso(utcnow())}
        text = f"(시연) {message}" if s.demo else message
        title = message.split(SEP, 1)[0]
        sent, tries = [], []
        for route in ROUTES[kind]:
            channel = "email" if route == "email" else f"slack#{route}"
            began = utcnow()
            body = f"{text}\n{environment_line(route, began, s)}"
            if route == "email":
                status, detail = email_result(f"[HDFS 운영] {title}", body, s)
            else:
                status, detail = slack_result(body, route, s)
            done = utcnow()
            if status == "delivered":
                sent.append(channel)
            if status != "not_configured":
                detail = f"{detail}{SEP}{receiver(route, s)}"
            tries.append({"kind": kind, "title": title[:120], "channel": channel, "status": status,
                          "at": None if status == "not_configured" else done.isoformat(timespec="milliseconds"),
                          "elapsed_ms": int((done - began).total_seconds() * 1000), "detail": detail})
        sent_to = ",".join(sent) or "-"
        at = utcnow()   # 보내기를 마친 시각 = alerts.ts
        log_alert(con, kind, message, sent_to, at)
        try:   # 채널별 결과 (기록 실패가 알림을 실패시키지 않게)
            log_deliveries(con, [{**t, "alert_ts": iso(at)} for t in tries])
        except sqlite3.Error as error:
            log.warning("알림 채널별 기록(alert_delivery)에 실패했습니다: %s", error)
        log.info("알림 [%s] %s → %s", kind, message, sent_to)
        return {"kind": kind, "message": message, "sent_to": sent_to, "skipped": "", "ts": iso(at),
                "delivery": [{"channel": t["channel"], "status": t["status"], "at": t["at"]} for t in tries]}
    finally:
        if own:
            con.close()


def on_failure(context: dict) -> None:
    """Airflow on_failure_callback: 재시도를 다 쓰고도 실패한 작업만 #pipeline + 메일로 한 번 알린다 (기획서 5-2).

    문구: [실패] monitor_dag.check_api_health · 1회 재시도 후 실패 · 원인 · 로그 링크 · 실행 monitor_dag/<run_id>
    멈춘 작업(execution_timeout)은 원인이 "시간 제한 60초 초과" 로 나온다.
    """
    ti = context.get("task_instance") or context.get("ti")
    dag_id = getattr(ti, "dag_id", None) or getattr(context.get("dag"), "dag_id", "?")
    task_id = getattr(ti, "task_id", "?")
    run_id = getattr(ti, "run_id", None) or getattr(context.get("dag_run"), "run_id", "?")
    retries = getattr(ti, "max_tries", None)
    if retries is None:
        retries = getattr(getattr(ti, "task", None), "retries", "?")
    error = context.get("exception")
    reason = f"{type(error).__name__}: {error}" if error else "원인 미상"
    if type(error).__name__ == "AirflowTaskTimeout":  # execution_timeout: 멈춘 작업
        limit = getattr(getattr(ti, "task", None), "execution_timeout", None)
        reason = f"시간 제한 {int(limit.total_seconds())}초 초과" if limit else "시간 제한 초과"
    reason = " ".join(reason.split())
    if len(reason) > 200:
        reason = reason[:200] + "…"
    parts = [f"[실패] {dag_id}.{task_id}", f"{retries}회 재시도 후 실패", reason]
    url = getattr(ti, "log_url", "")
    if url:
        parts.append(f"로그 {url}")
    try:
        notify("pipeline", SEP.join(parts), tag=f"실행 {dag_id}/{run_id}",
               cooldown=cfg.S.alert_cooldown, cooldown_key=parts[0])
    except Exception:  # 콜백 안의 오류가 원래 실패를 가리지 않게
        log.exception("실패 알림을 보내지 못했습니다")


def send_test(s: cfg.Settings | None = None) -> dict:
    stamp = utcnow().astimezone(cfg.KST).strftime("%m-%d %H:%M:%S")
    return notify("pipeline", f"[시험] 알림 연결 확인{SEP}Slack 과 메일 두 곳에 도착하면 정상입니다{SEP}{stamp} KST", s=s)


def main(argv: list[str] | None = None) -> int:
    """설정 한 줄 요약(비밀 제외)과 시험 결과를 JSON 으로 출력한다 (팀 공통 명세서 15장)."""
    import argparse

    logging.basicConfig(level=logging.INFO, format=cfg.LOG_FORMAT)
    p = argparse.ArgumentParser(description="③ 자동화 알림 도구")
    p.add_argument("--test", action="store_true", help="Slack #pipeline·메일 두 곳에 시험 메시지를 보낸다")
    a = p.parse_args(argv)
    out: dict = {"settings": cfg.S.summary(), "ops_db": str(cfg.S.ops_db)}
    code = 0
    if a.test:
        r = send_test()
        out["sent_to"] = r["sent_to"]
        out["ok"] = r["sent_to"] == "slack#pipeline,email"
        if not out["ok"]:
            out["hint"] = ("두 곳 중 빠진 곳이 있습니다. .env 의 SLACK_WEBHOOK_PIPELINE(또는 SLACK_WEBHOOK_URL)·SMTP_HOST 를,"
                           " 실제 메일함이면 SMTP_PORT·SMTP_USER·SMTP_PASSWORD 도 확인하세요 (자세한 원인은 위 경고 로그).")
            code = 1
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
