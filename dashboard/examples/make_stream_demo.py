"""로그 단위(STREAM) 화면 확인용 가상 운영 DB를 만든다. 모든 블록 ID는 EXAMPLE_ 로 시작한다.

실제 결과가 아니다. 블록 수명(할당→쓰기→읽기→삭제)과 기획안의 판정 분담(규칙·모델·무로그)을
흉내 낸 값으로, 화면 배치와 집계 질의를 확인하는 데만 쓴다.

    python -m dashboard.examples.make_stream_demo --out db/stream_demo.db
"""
from __future__ import annotations

import argparse
import random
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dashboard.stream_schema import initialize_stream

FMT = '%Y-%m-%d %H:%M:%S'
LOG_START = datetime(2008, 11, 9, 20, 35, tzinfo=timezone.utc)   # 원본 HDFS_v1 로그 첫 줄 무렵
RULE_EVENTS = ('E7', 'E13', 'E27')


def block_lines(rng, kind, t0):
    """(초, 이벤트) 목록과 경보 정보(줄 번째, 근거, 확률)를 돌려준다."""
    lines = [(t0, 'E22')]
    t = t0 + rng.uniform(.2, 1)
    for event in ('E5', 'E11', 'E9', 'E26'):
        for _ in range(3):
            lines.append((t, event)); t += rng.uniform(.05, 2)
            if kind == 'silence' and event == 'E11' and len(lines) >= 6:
                return lines, (None, 'silence', .2)
            if kind == 'rule' and event == 'E11' and len(lines) == 5:
                rule = rng.choice(RULE_EVENTS)
                lines.append((t, rule))
                return lines + [(t + rng.uniform(1, 30), 'E9')], (len(lines), f'rule:{rule}', None)
    if rng.random() < .5:
        t += rng.uniform(300, 3600)
        for _ in range(rng.randint(1, 3)):
            lines.append((t, rng.choice(('E3', 'E4', 'E2')))); t += rng.uniform(1, 60)
    t = t0 + rng.uniform(2 * 3600, 5.5 * 3600)
    alert = (None, None, None)
    if kind == 'model':
        lines.append((t, 'E28')); t += rng.uniform(1, 5)
        alert = (len(lines), 'model', rng.uniform(.55, .97))
    for event in ('E23', 'E21'):
        for _ in range(3):
            lines.append((t, event)); t += rng.uniform(.1, 10)
    if kind == 'false_alarm':
        alert = (rng.randint(6, len(lines)), 'model', rng.uniform(.4, .6))
    return lines, alert


def build(out, blocks=4000, hours=6.0, speed=10.0, seed=7, now=None):
    rng = random.Random(seed)
    now = now or datetime.now(timezone.utc).replace(microsecond=0)
    log_end = LOG_START + timedelta(hours=hours)
    to_server = lambda log_t: now - timedelta(seconds=(log_end - log_t).total_seconds() / speed + 3)
    path = Path(out)
    if path.exists():
        path.unlink()
    initialize_stream(path)
    rows, quarantine, predictions, labels, alerts = [], [], [], [], []
    state, events = {}, {}
    for index in range(blocks):
        block = f'EXAMPLE_blk_{index:05d}'
        draw = rng.random()
        kind = ('rule' if draw < .014 else 'silence' if draw < .026 else 'model' if draw < .04
                else 'false_alarm' if draw < .043 else 'normal')
        t0 = LOG_START + timedelta(seconds=rng.uniform(0, (hours - .05) * 3600))
        offsets, alert = block_lines(rng, kind, 0)
        seen = [(t0 + timedelta(seconds=s), e) for s, e in offsets if t0 + timedelta(seconds=s) <= log_end]
        if not seen:
            continue
        for log_t, event in seen:
            if rng.random() < .002:
                event = 'E_UNK'
            rows.append((log_t, block, event))
        counts = {}
        for _, event in seen:
            counts[event] = counts.get(event, 0) + 1
        events[block] = counts
        state[block] = dict(first=seen[0][0], last=seen[-1][0], n=len(seen), kind=kind, alert=alert)
    rows.sort(key=lambda r: r[0])
    raw = []
    for line_no, (log_t, block, event) in enumerate(rows, start=1):
        raw.append((log_t.strftime(FMT), line_no * 3, block, event, 'tdict-1', to_server(log_t).strftime(FMT)))
        if event == 'E_UNK':
            quarantine.append((to_server(log_t).strftime(FMT), line_no, line_no * 3, 'E_UNK', 'EXAMPLE 템플릿에 맞지 않는 줄'))
        if rng.random() < .0008:
            quarantine.append((to_server(log_t).strftime(FMT), line_no, line_no * 3 + 1, 'no_block_id', 'EXAMPLE 블록 ID 없는 줄'))
    # 블록별 n번째 줄의 시각을 찾기 위해 블록 줄 목록을 만든다.
    by_block = {}
    for log_t, block, _ in rows:
        by_block.setdefault(block, []).append(log_t)
    final_rows = []
    for block, info in state.items():
        times = by_block[block]
        at, reason, prob = info['alert']
        alerted = False
        version = '7' if times[0] < LOG_START + timedelta(hours=hours * .6) else '8'
        if at is not None and at <= len(times):
            log_t = times[at - 1]
            predictions.append((to_server(log_t).strftime(FMT), block, None, prob if prob is not None else 1.0, 1, version, at, reason))
            alerted = True
        counts = events[block]
        silent = (log_end - info['last']).total_seconds()
        status, close = 'open', None
        if counts.get('E26', 0) < 3 and silent >= 600:
            status, close = 'predicted', 'silence'
        elif counts.get('E21', 0) >= 3 and silent >= 1800:
            status, close = 'predicted', 'after_delete'
        elif silent >= 24 * 3600:
            status, close = 'predicted', 'idle'
        info['status'] = status
        if close:
            close_t = info['last'] + timedelta(seconds=600 if close == 'silence' else 1800)
            anomaly = 1 if alerted or close == 'silence' else 0
            last_prob = prob if prob is not None else rng.uniform(.0, .12)
            final_rows.append((to_server(close_t).strftime(FMT), block, None, round(last_prob, 4), anomaly, version, info['n'], close))
            truth = 1 if info['kind'] in ('rule', 'silence', 'model') else 0
            labels.append((block, None, truth, to_server(close_t + timedelta(seconds=5)).strftime(FMT)))
    predictions += final_rows
    predictions.sort(key=lambda r: r[0])
    # 알림 표: 종류별 예시
    def alert_at(frac, kind, message):
        alerts.append((to_server(LOG_START + timedelta(hours=hours * frac)).strftime(FMT), kind, message, None))
    for frac in (.1, .2, .35, .5, .62, .75, .9, .97):
        alert_at(frac, 'anomaly', 'EXAMPLE [업무 이상] 1시간 요약')
    alert_at(.3, 'ingest_gap', 'EXAMPLE [파이프라인 실패] seq 1201~1203 누락')
    alert_at(.45, 'feed_stale', 'EXAMPLE [파이프라인 실패] 5분간 수신 없음')
    alert_at(.46, 'pipeline', 'EXAMPLE [파이프라인 실패] 송신기 재개')
    alert_at(.6, 'promote', 'EXAMPLE [모델] v8 승격')
    alert_at(.8, 'drift', 'EXAMPLE [모델] 드리프트 감지')
    drift = [(to_server(LOG_START + timedelta(hours=h + 1)).strftime(FMT), str(h + 1), share, int(share >= .25), None,
              recall, pred, true) for h, (share, recall, pred, true) in enumerate(
                  [(.08, .97, .041, .040), (.11, .96, .043, .041), (.14, .95, .044, .043), (.31, .9, .052, .047), (.18, .93, .046, .045)])]
    with closing(sqlite3.connect(path)) as db, db:
        db.executemany('INSERT INTO raw_logs VALUES (?,?,?,?,?,?)', raw)
        db.executemany('INSERT INTO block_state VALUES (?,?,?,?,?,?)', [
            (b, i['first'].strftime(FMT), i['last'].strftime(FMT), i['n'], i['status'], 'tdict-1') for b, i in state.items()])
        db.executemany('INSERT INTO block_events VALUES (?,?,?)', [
            (b, e, c) for b, counts in events.items() for e, c in counts.items()])
        db.executemany('INSERT INTO quarantine VALUES (?,?,?,?,?)', quarantine)
        db.executemany('INSERT INTO predictions (ts, block_id, batch, anomaly_prob, is_anomaly, model_version, n_events, reason) '
                       'VALUES (?,?,?,?,?,?,?,?)', predictions)
        db.executemany('INSERT INTO labels VALUES (?,?,?,?)', labels)
        db.executemany('INSERT INTO alerts VALUES (?,?,?,?)', sorted(alerts))
        db.executemany('INSERT INTO drift VALUES (?,?,?,?,?,?,?,?)', drift)
    return {'lines': len(raw), 'blocks': len(state), 'predictions': len(predictions), 'labels': len(labels)}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--out', default='db/stream_demo.db')
    parser.add_argument('--blocks', type=int, default=4000)
    parser.add_argument('--hours', type=float, default=6.0)
    parser.add_argument('--speed', type=float, default=10.0, help='재생 배속 (로그 시각 / 서버 시각)')
    args = parser.parse_args()
    print(build(args.out, args.blocks, args.hours, args.speed))
