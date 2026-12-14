"""운영 기록을 뷰엉이 허브에 보낸다 (서버 사본 대시보드, hubpush_dag 가 10분마다).

왜: 시연 PC·운영 서버가 꺼져도 허브 대시보드 주소(dash.<허브 주소>)에서 마지막 운영 기록을 ⑤ 대시보드 그대로 볼 수 있게.
    허브는 받은 ops.db 를 그대로 쓰지 않고, ⑤ 가 읽는 표 4개(predictions·labels·alerts·drift)의 알려진 열만
    새 파일에 다시 담아 서버의 대시보드 사본(읽기 전용)에 보여 준다. PC 가 켜져 있으면 PC 쪽 대시보드가 먼저 보인다.
무엇을:
    운영 DB        쓰는 중이어도 일관된 사본(sqlite backup) → gzip → PUT /api/dash/local/db.  표 모양이 그대로면 안 보냄.
    재생 상태      reports/replay/state.json 중 대시보드가 읽는 열쇠만 → PUT /api/dash/local/replay
    드리프트 리포트 reports/drift_*.html 중 허브에 있는 것과 내용이 다른 것만(최근 40개) → PUT /api/dash/local/reports/<이름>

연결: HUB_URL(예: https://viewops-team.duckdns.org) + HUB_DASH_KEY(허브 [운영 대시보드] 관리 카드에서 관리자·리더가 만든 전송 열쇠).
      열쇠로는 사본 보내기만 된다. 열쇠는 X-Dash-Key 머리에만 싣고 로그·알림·기록·오류 문구에 남기지 않는다 (.env 에만).
어디까지 보냈는지는 ops.db 옆의 .hub_push.json 에 적는다 (표마다 행 수·마지막 rowid 의 서명).

    python dags/common/jobs.py hub-push      # 한 번 보내기 (설정이 없으면 건너뜀)
"""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
import re
import shutil
import sqlite3
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from common import settings as cfg

log = logging.getLogger("hdfs.hubpush")

TABLES = ("predictions", "labels", "alerts", "drift")          # 허브가 다시 담는 표 (⑤ 대시보드가 읽는 것)
REPORT_RE = re.compile(r"^drift_[A-Za-z0-9_-]{1,80}\.html$")   # 허브가 받는 리포트 이름
REPLAY_KEYS = ("label", "status", "slot_start", "slot_end", "rows", "next_drift_at")
MAX_REPORTS = 40


class HubError(RuntimeError):
    def __init__(self, status: int, detail: str):
        super().__init__(f"허브 {status}: {detail}" if status else detail)
        self.status = status
        self.detail = detail


class Hub:
    def __init__(self, s: cfg.Settings | None = None):
        s = s or cfg.S
        if not s.hub_on:
            raise HubError(0, "허브 설정이 없습니다 (HUB_URL·HUB_DASH_KEY)")
        self.url = s.hub_url
        self._key = s.hub_key
        self.timeout = max(30.0, s.http_timeout)   # 운영 DB 는 수 MB 라 API 점검보다 넉넉히

    def _clean(self, text: str) -> str:
        return text.replace(self._key, "***") if self._key else text

    def call(self, method: str, path: str, data=None, size: int | None = None,
             ctype: str = "application/octet-stream") -> dict:
        headers = {"X-Dash-Key": self._key}
        if data is not None:
            headers["Content-Type"] = ctype
            headers["Content-Length"] = str(size if size is not None else len(data))
        req = urllib.request.Request(self.url + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as error:
            raw = error.read().decode("utf-8", "replace")
            try:
                detail = json.loads(raw).get("detail", raw)
            except (ValueError, AttributeError):
                detail = raw[:200]
            raise HubError(error.code, self._clean(str(detail) or str(error.reason))) from None
        except (urllib.error.URLError, TimeoutError, OSError) as error:
            raise HubError(0, self._clean(f"허브에 닿지 못함({self.url}): {getattr(error, 'reason', error)}")) from None
        try:
            return json.loads(raw) if raw else {}
        except ValueError:
            raise HubError(0, "허브 응답이 JSON 이 아닙니다 (HUB_URL 이 허브 주소인지 확인)") from None

    # ── 운영 DB ──────────────────────────────────────────────
    def push_db(self, path: Path, state: dict, force: bool = False) -> dict:
        path = Path(path)
        if not path.is_file():
            return {"skipped": "운영 DB 없음"}
        sig = signature(path)
        if not force and state.get("db") == sig and state.get("url") == self.url:
            return {"skipped": "바뀐 기록 없음"}
        tmp = Path(tempfile.mkdtemp(prefix="hub_push_"))
        try:
            snap, gz = tmp / "ops.db", tmp / "ops.db.gz"
            rows = snapshot(path, snap)
            with open(snap, "rb") as f, gzip.open(gz, "wb", compresslevel=6) as g:
                shutil.copyfileobj(f, g, 1024 * 1024)
            size = gz.stat().st_size
            with open(gz, "rb") as f:
                res = self.call("PUT", "/api/dash/local/db", f, size, "application/gzip")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
        state.update(db=sig, url=self.url)
        return {"rows": res.get("rows") or rows, "gz_bytes": size}

    # ── 재생 상태 ────────────────────────────────────────────
    def push_replay(self, path: Path) -> dict:
        try:
            raw = json.loads(Path(path).read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {"skipped": "재생 상태 없음"}
        except (OSError, ValueError) as error:
            raise HubError(0, f"재생 상태를 읽지 못함: {error}") from None
        if not isinstance(raw, dict):
            raise HubError(0, "재생 상태는 JSON 객체여야 합니다")
        body = {k: raw[k] for k in REPLAY_KEYS if raw.get(k) is not None}
        self.call("PUT", "/api/dash/local/replay", json.dumps(body, ensure_ascii=False).encode("utf-8"),
                  ctype="application/json")
        return {"label": body.get("label"), "status": body.get("status")}

    # ── 드리프트 리포트 ──────────────────────────────────────
    def push_reports(self, folder: Path) -> dict:
        folder = Path(folder)
        if not folder.is_dir():
            return {"sent": [], "same": 0, "skipped": "리포트 폴더 없음"}
        files = sorted((p for p in folder.iterdir() if p.is_file() and REPORT_RE.match(p.name)),
                       key=lambda p: p.stat().st_mtime, reverse=True)[:MAX_REPORTS]
        have = self.call("GET", "/api/dash/local/reports").get("reports") or {}
        sent, same = [], 0
        for p in reversed(files):   # 오래된 것부터 보내야 허브의 '최근 40개' 가 여기와 같아진다
            data = p.read_bytes()
            if have.get(p.name) == hashlib.sha256(data).hexdigest():
                same += 1
                continue
            self.call("PUT", "/api/dash/local/reports/" + urllib.parse.quote(p.name), data,
                      ctype="text/html; charset=utf-8")
            sent.append(p.name)
        return {"sent": sent, "same": same}


def snapshot(src: Path, dest: Path) -> dict:
    """쓰는 중인 ops.db(WAL)에서 일관된 사본을 한 파일(DELETE 저널)로 뜬다. 표별 행 수를 돌려준다."""
    s = sqlite3.connect(Path(src).resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    d = sqlite3.connect(dest)
    try:
        s.backup(d)
        d.execute("PRAGMA journal_mode=DELETE")
        names = {r[0] for r in d.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        return {t: d.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in TABLES if t in names}
    finally:
        d.close()
        s.close()


def signature(path: Path) -> str:
    """표마다 (행 수, 마지막 rowid). 네 표는 더하기·지우기만 하므로 같으면 대시보드가 볼 내용도 같다."""
    s = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    try:
        names = {r[0] for r in s.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        parts = [f"{t}:{s.execute(f'SELECT COUNT(*), MAX(rowid) FROM {t}').fetchone()}" for t in TABLES if t in names]
    finally:
        s.close()
    return hashlib.sha256("|".join(parts).encode()).hexdigest()


# ── 상태 파일 (.hub_push.json) ─────────────────────────────

def _state_file(s: cfg.Settings) -> Path:
    return Path(s.ops_db).parent / ".hub_push.json"


def _load_state(s: cfg.Settings) -> dict:
    try:
        d = json.loads(_state_file(s).read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


def _save_state(s: cfg.Settings, state: dict) -> None:
    path = _state_file(s)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(state), encoding="utf-8")
    except OSError as error:   # 못 적으면 다음에 한 번 더 보낼 뿐
        log.warning("허브 보내기 상태를 적지 못함: %s", error)


# ── 한 번 보내기 ───────────────────────────────────────────

def push(s: cfg.Settings | None = None, hub: Hub | None = None, force: bool = False) -> dict:
    """운영 DB → 재생 상태 → 리포트 차례로. 한 가지가 실패해도 나머지는 보내고, 끝에 실패를 모아 올린다(재시도·실패 알림)."""
    s = s or cfg.S
    if not s.hub_on:
        return {"skipped": "허브 설정 없음 (HUB_URL·HUB_DASH_KEY)"}
    hub = hub or Hub(s)
    reports = s.project_dir / "reports"
    state = _load_state(s)
    out: dict = {}
    errors: list[HubError] = []
    for name, step in (("db", lambda: hub.push_db(s.ops_db, state, force=force)),
                       ("replay", lambda: hub.push_replay(reports / "replay" / "state.json")),
                       ("reports", lambda: hub.push_reports(reports))):
        try:
            out[name] = step()
        except HubError as error:
            out[name] = {"error": str(error)}
            errors.append(error)
            if error.status in (401, 403):   # 열쇠 문제면 나머지도 같은 답이라 그만
                break
    _save_state(s, state)
    log.info("허브 사본 보냄: %s", describe(out))
    if errors:
        first = errors[0]
        detail = " / ".join(e.detail for e in errors)
        if first.status in (401, 403) and "관리 카드" not in detail:
            detail += " — 허브 [운영 대시보드] 관리 카드에서 전송 열쇠를 확인하세요"
        raise HubError(first.status, detail)
    return out


def describe(out: dict) -> str:
    """로그·CLI 용 한 줄. 열쇠는 들어 있지 않다 (오류 문구는 이미 가려 둠)."""
    def part(name: str, d: dict) -> str:
        if d.get("error"):
            return f"{name} 보내지 못함({d['error']})"
        text = d.get("skipped") or ""
        return text if text.startswith(name) else f"{name} {text}"

    bits = []
    db = out.get("db") or {}
    if "rows" in db:
        bits.append("운영 DB " + ", ".join(f"{k} {v:,}" for k, v in db["rows"].items())
                    + f" ({db.get('gz_bytes', 0) / 1048576:.1f}MB)")
    elif db:
        bits.append(part("운영 DB", db))
    rp = out.get("replay") or {}
    if "label" in rp:
        bits.append("재생 상태 {}·{}".format(rp.get("label"), rp.get("status")))
    elif rp:
        bits.append(part("재생 상태", rp))
    rep = out.get("reports") or {}
    if rep.get("error"):
        bits.append(part("리포트", rep))
    elif rep:
        bits.append(f"리포트 {len(rep.get('sent', []))}개 보냄·{rep.get('same', 0)}개 같음")
    return " · ".join(bits) or "보낸 것 없음"
