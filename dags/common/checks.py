"""판단과 알림 문구만 (입출력 없음 → Airflow 없이 시험한다)."""
from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from common import settings as cfg
from common.opsdb import Bucket, iso, parse_ts

SEP = " · "


def pct(x: float) -> str:
    return f"{x * 100:.1f}%"


def vtag(ver) -> str:
    text = "?" if ver in (None, "") else str(ver)
    return text if text.lower().startswith("v") else f"v{text}"


def minutes(td: timedelta) -> str:
    sec = int(td.total_seconds())
    return f"{sec // 60}분" if sec % 60 == 0 else f"{sec}초"


def kst_range(start: datetime, end: datetime) -> str:
    a, b = start.astimezone(cfg.KST), end.astimezone(cfg.KST)
    fmt = "%H:%M:%S" if a.second or b.second else "%H:%M"
    return f"구간 {a.strftime('%m-%d ')}{a.strftime(fmt)}~{b.strftime(fmt)} KST"


# ── monitor_dag ────────────────────────────────────────────────

def decide_alert(b: Bucket, s: cfg.Settings | None = None) -> bool:
    """구간 이상 비율 ≥ 알림 기준(4%) 그리고 이상 건수 ≥ 10 이면 알림 (경보 예산, 알림 피로 줄이기)."""
    s = s or cfg.S
    return b.total > 0 and b.anomalies >= s.alert_min and b.rate >= s.alert_rate


def alert_message(b: Bucket, version: str | None, s: cfg.Settings | None = None) -> str:
    """[이상] 최근 5분 2,000건 중 112건(5.6%) · 모델 v3 · 감시 주기 5분 · 예: blk_…"""
    s = s or cfg.S
    parts = [f"[이상] 최근 {minutes(b.end - b.start)} {b.total:,}건 중 {b.anomalies:,}건({pct(b.rate)})",
             f"모델 {vtag(version or b.main_version())}", f"감시 주기 {minutes(s.monitor_every)}"]
    examples = b.examples(3)
    if examples:
        parts.append("예: " + ", ".join(examples))
    return SEP.join(parts)


def incident(prev: list[tuple[datetime, datetime | None]], now: datetime, s: cfg.Settings | None = None) -> dict:
    """묶음 알림 판단 (피드백 1: 같은 장애가 이어지는 동안 알림을 쏟지 않기).

    prev 는 앞서 [이상] 조건을 채운 감시들의 (판정 창 끝, 보냈으면 그 창 끝 아니면 None), now 는 이번 창 끝.
    조건이 ALERT_GROUP_GAP_SEC 안에서 다시 채워지면 같은 장애로 본다.

    state  new      새 장애 → [이상] 을 보낸다 (묶음이 꺼져 있으면 늘 new, 쿨다운만 적용)
           remind   같은 장애가 ALERT_REMIND_SEC 넘게 이어짐 → [이상 지속] 을 보낸다
           ongoing  같은 장애 → 보내지 않고 alert_timing 에 '묶음' 으로만 남긴다
    since  이 장애에서 처음 조건을 채운 창 끝, checks 그 뒤 조건을 채운 감시 횟수(이번 포함)
    """
    s = s or cfg.S
    gap, remind = s.alert_group_gap, s.alert_remind
    earlier = sorted((p for p in prev if p[0] < now), key=lambda p: p[0])
    if not gap or not earlier or now - earlier[-1][0] > gap:
        return {"state": "new", "since": now, "checks": 1, "last_sent": None}
    chain = [earlier[-1]]
    for p in reversed(earlier[:-1]):
        if chain[-1][0] - p[0] > gap:
            break
        chain.append(p)
    sent = [p[1] for p in chain if p[1] is not None]
    last_sent = max(sent) if sent else None
    since = chain[-1][0]
    if last_sent is None:   # 장애 첫 알림이 아직 안 나감 (쿨다운 등) → 계속 새 장애로 보내 본다
        return {"state": "new", "since": since, "checks": len(chain) + 1, "last_sent": None}
    state = "remind" if remind and now - last_sent >= remind else "ongoing"
    return {"state": state, "since": since, "checks": len(chain) + 1, "last_sent": last_sent}


def duration(t: timedelta) -> str:
    """3시간 5분 / 50분 / 0분"""
    m = max(int(t.total_seconds()) // 60, 0)
    return f"{m // 60}시간 {m % 60}분" if m >= 60 and m % 60 else f"{m // 60}시간" if m >= 60 else f"{m}분"


def remind_message(b: Bucket, version: str | None, inc: dict, s: cfg.Settings | None = None) -> str:
    """[이상 지속] 12-21 09:00 KST 부터 4시간 계속 · 조건 충족 240번 · 최근 50분 600건 중 31건(5.2%) · 모델 v3 · …"""
    s = s or cfg.S
    since = inc["since"].astimezone(cfg.KST).strftime("%m-%d %H:%M")
    head = (f"[이상 지속] {since} KST 부터 {duration(b.end - inc['since'])} 계속{SEP}조건 충족 {inc['checks']}번"
            f"{SEP}다음 지속 알림 {span_text(s.alert_remind)} 뒤")
    return head + SEP + alert_message(b, version, s).removeprefix("[이상] ")


def window_timing(rows, s: cfg.Settings | None = None) -> dict:
    """판정 창 안의 시각 두 개 (평가 2-4 탐지 지연). rows 는 시각 순서의 (시각, 블록, 이상 여부, 버전).

    first_anomaly_ts  창 안 첫 이상 판정 시각 (그 블록 first_anomaly_block → ② 송신 시각과 맞추면 도착→판정)
    rule_met_ts       창 처음부터 세어 알림 조건(이상 ≥ 10건 · 비율 ≥ 4%)을 처음 채운 판정 시각.
                      쉬지 않고 감시했다면 이때 알릴 수 있었다는 뜻이고, 그 뒤 발송까지는 감시 주기를 기다린 시간이다.
    """
    s = s or cfg.S
    n = k = 0
    first = met = None
    for ts, block, flag, _ in rows:
        n += 1
        if flag:
            k += 1
            if first is None:
                first = (ts, block)
        if met is None and k >= s.alert_min and k / n >= s.alert_rate:
            met = ts
    return {"first_anomaly_ts": iso(first[0]) if first else None, "first_anomaly_block": first[1] if first else None,
            "rule_met_ts": iso(met) if met else None}


LATENCY = (("first_to_sent", "first_anomaly_ts"), ("rule_to_sent", "rule_met_ts"),
           ("end_to_sent", "window_end"), ("decided_to_sent", "decided_at"))


def latency(timing: dict) -> dict:
    """alert_timing 한 줄 → 발송까지 걸린 초. 보내지 않은(건너뛴) 줄이나 시각이 빈 칸은 None.

    first_to_sent    첫 이상 판정 → 발송 (③ 이 보는 탐지 지연 전체)
    rule_to_sent     조건 충족 → 발송 (감시 주기를 기다린 시간 + 처리)
    end_to_sent      창 끝 → 발송 (스케줄러가 늦게 돈 시간 + 집계·발송)
    decided_to_sent  판단 → 발송 (Slack·메일 보내는 데 걸린 시간)
    """
    sent = parse_ts(timing.get("sent_at"))
    out = {}
    for name, key in LATENCY:
        at = parse_ts(timing.get(key))
        out[name] = None if sent is None or at is None else round((sent - at).total_seconds(), 1)
    return out


def is_spike(b: Bucket, version: str | None, s: cfg.Settings | None = None) -> bool:
    """한 주기의 경보 급증: 그 버전 판정 중 이상 비율 ≥ 15% 그리고 이상 10건 이상.

    지금 champion 버전의 판정만 센다. 롤백하면 champion 이 바뀌므로 나쁜 버전의 옛 판정으로 다시 롤백하지 않는다.
    """
    s = s or cfg.S
    n, k = b.version(version)
    return n > 0 and k >= s.alert_min and k / n >= s.rollback_rate


def check_spike(recent: list[Bucket], version: str | None, s: cfg.Settings | None = None) -> bool:
    """최근 N주기(기본 2)가 모두 급증이면 롤백."""
    s = s or cfg.S
    if len(recent) < s.rollback_cycles:
        return False
    return all(is_spike(b, version, s) for b in recent[-s.rollback_cycles:])


def rollback_message(recent: list[Bucket], bad: str | None, back: str | None, s: cfg.Settings | None = None,
                     api_version: str | None = None) -> str:
    """[롤백] 경보 비율 18% 2주기 연속 → champion v4 → v3 · API v3 확인"""
    s = s or cfg.S
    rates = []
    for b in recent[-s.rollback_cycles:]:
        n, k = b.version(bad)
        rates.append(k / n if n else 0.0)
    low = min(rates) if rates else 0.0
    head = f"[롤백] 경보 비율 {pct(low)} 이상 {s.rollback_cycles}주기 연속 → champion {vtag(bad)} → {vtag(back)}"
    return head + (f"{SEP}API {vtag(api_version)} 확인" if api_version else "")


# ── train_dag ──────────────────────────────────────────────────

def until_day(day, activity: list[tuple[str, datetime | None]], now: datetime, quiet: timedelta) -> int | None:
    """재학습할 배치 번호 (블록 단위 운영: 일차 = ④ 배치 번호).

    ① 은 송신이 끝난 배치를 모르므로 ③ 이 정한다 (아직 안 보낸 배치가 학습에 섞이면 미래 데이터 누수).
    - day 가 숫자(1, "01")면 그 배치 — drift_dag 가 검사한 배치를 그대로 넘긴다.
    - 비었거나 숫자가 아니면("drift" 변형 배치) 송신이 끝난(마지막 판정 뒤 quiet 만큼 조용한) 숫자 배치 중
      가장 최근에 끝난 것. 변형 배치를 보내기 직전 배치가 된다.
    - 그런 배치가 없으면 None → 재학습 폴더 없이 run(model_type) (최초 학습과 같음).
    """
    text = "" if day is None else str(day).strip()
    if text.isdigit():
        return int(text)
    done = [(ts, int(d)) for d, ts in activity
            if str(d).strip().isdigit() and ts is not None and now - ts >= quiet]
    return max(done)[1] if done else None


def until_text(until: int | None, folder=None) -> str:
    """로그·결과용: 배치 3 재학습 폴더 data/retrain/batch_03 / 재학습 폴더 없음 (최초 학습과 같은 데이터)."""
    if until is None:
        return "재학습 폴더 없음 (최초 학습과 같은 데이터)"
    return f"배치 {until} 재학습 폴더 {folder}" if folder else f"배치 {until}"


def span_text(t: timedelta) -> str:
    """24시간 / 10분 / 30초"""
    sec = int(t.total_seconds())
    return f"{sec // 3600}시간" if sec and sec % 3600 == 0 else f"{sec // 60}분" if sec and sec % 60 == 0 else f"{sec}초"


def review_wait_message(batch: int, reason: str, every: timedelta, limit: timedelta) -> str:
    """[재학습 대기] 배치 1 · 검수 정답이 덜 옴 → 10분마다 다시 확인 (24시간 넘으면 이번 재학습은 건너뜀) · ④ 사유"""
    span = span_text
    detail = " ".join(str(reason).split())[:160]
    return (f"[재학습 대기] 배치 {batch}{SEP}검수 정답이 덜 옴 → {span(every)}마다 다시 확인 "
            f"({span(limit)} 넘으면 이번 재학습은 건너뜀)" + (f"{SEP}{detail}" if detail else ""))


def review_timeout_message(batch, limit: timedelta) -> str:
    """[재학습 건너뜀] 배치 1 · 24시간 기다려도 검수 정답이 덜 옴 → champion 유지"""
    return f"[재학습 건너뜀] 배치 {batch}{SEP}{span_text(limit)} 기다려도 검수 정답이 덜 옴 → champion 유지"


def gate_choice(result) -> str:
    """① gate() 결과를 "promote" / "reject" 로. (값, 사유) 묶음이 와도 받는다."""
    if isinstance(result, (tuple, list)) and result:
        result = result[0]
    if isinstance(result, bool):
        return "promote" if result else "reject"
    text = str(result).strip().lower()
    if text in ("promote", "promoted", "pass", "passed"):
        return "promote"
    if text in ("reject", "rejected", "fail", "failed"):
        return "reject"
    raise ValueError(f"gate() 결과는 'promote' 또는 'reject' 여야 합니다: {result!r}")


def promote_message(old: str | None, new: str, f1: float | None = None, api_version: str | None = None) -> str:
    """[승격] v3 → v4 champion · F1 0.91 · API v4 확인"""
    head = f"[승격] {vtag(old)} → {vtag(new)} champion" if old and str(old) != str(new) else f"[승격] {vtag(new)} champion"
    return (head + (f"{SEP}F1 {f1:.3f}" if isinstance(f1, (int, float)) else "")
            + (f"{SEP}API {vtag(api_version)} 확인" if api_version else ""))


def reject_message(ver: str, reason: str | None) -> str:
    """[거부] v6 · F1 0.85 < 0.91"""
    return f"[거부] {vtag(ver)}{SEP}{reason or '사유는 MLflow 버전 태그 gate_reason 참고'}"


# ── drift_dag ──────────────────────────────────────────────────

def day_file(data_dir: Path, day: str) -> Path:
    """일차 → ② 가 보내는 파일 (24시간 재생). 5 → data/day_05.csv, drift → data/day_drift.csv."""
    day = str(day).strip()
    name = f"day_{int(day):02d}.csv" if day.isdigit() else f"day_{day}.csv"
    return Path(data_dir) / name


def day_label(day: str) -> str:
    return f"{int(day)}일차" if str(day).isdigit() else f"day_{day}"


def next_drift_day(activity: list[tuple[str, datetime | None]], checked, data_dir: Path,
                   now: datetime, quiet: timedelta, fresh=None) -> tuple[str, Path] | None:
    """송신이 끝난(마지막 판정 뒤 quiet 만큼 조용한) 일차 중 아직 드리프트를 재지 않은 가장 이른 것.

    "일차를 마칠 때" 검사한다 (기획서 5-5). 파일이 없는 일차는 건너뛴다.
    checked 가 {일차: 마지막으로 잰 시각} 이면, 잰 뒤에 그 일차가 다시 들어온 경우(24시간 재생의 다음 바퀴)
    fresh(일차, 잰 시각) 가 참일 때(새 판정이 충분할 때) 다시 잰다. 집합이면 한 번 잰 일차는 다시 재지 않는다.
    """
    for day, last_ts in activity:
        if last_ts is None or now - last_ts < quiet:
            continue
        if day in checked:
            at = checked.get(day) if isinstance(checked, dict) else None
            if at is None or last_ts <= at or fresh is None or not fresh(day, at):
                continue
        path = batch_file(data_dir, day)
        if path.exists():
            return day, path
    return None


def batch_file(data_dir: Path, day: str) -> Path:
    """드리프트 검사 파일 (블록 단위 운영, ④ monitoring.batches 와 같은 이름).
    1 → data/batches/batch_01.csv, drift → data/batches/batch_drift.csv."""
    day = str(day).strip()
    name = f"batch_{int(day):02d}.csv" if day.isdigit() else f"batch_{day}.csv"
    return Path(data_dir) / "batches" / name


def drift_message(day: str, share, judged: list[tuple[str, bool]] | None = None) -> str:
    """감지 여부는 ④ 가 정한다 (주요 묶음 4개 중 2개 이상). ③ 은 그 결과를 옮겨 적는다.

    ④ 가 항목별 결과를 남겼으면: [드리프트] 5일차 · 주요 항목 2/4 넘음 (쓰기 멈춤, 삭제 오류) → 재학습 시작
    없으면 drift_share 만:          [드리프트] day_drift · 넘은 항목 비율 0.50 → 재학습 시작
    """
    if judged:
        over = [name for name, exceeded in judged if exceeded]
        names = f" ({', '.join(over)})" if over else ""
        return f"[드리프트] {day_label(day)}{SEP}주요 항목 {len(over)}/{len(judged)} 넘음{names} → 재학습 시작"
    share_text = f"{float(share):.2f}" if isinstance(share, (int, float)) else "?"
    return f"[드리프트] {day_label(day)}{SEP}넘은 항목 비율 {share_text} → 재학습 시작"
