"""② 예측 API 호출 (계약 predict_api): ③ 은 /health 로 살아 있는지 보고, 모델을 바꾼 뒤 /reload 한다."""
from __future__ import annotations

import json
import urllib.error
import urllib.request

from common import settings as cfg


class ApiError(RuntimeError):
    """API 가 없거나 응답이 비정상 (예외가 나면 Airflow 가 재시도한다)."""


def _call(method: str, path: str, s: cfg.Settings | None = None) -> dict:
    s = s or cfg.S
    req = urllib.request.Request(f"{s.api_url}{path}", method=method,
                                 data=b"" if method == "POST" else None,
                                 headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=s.http_timeout) as res:
            raw, status = res.read(), res.status
    except urllib.error.HTTPError as error:
        detail = " ".join(error.read()[:200].decode("utf-8", "replace").split())
        raise ApiError(f"{method} {path} 응답 {error.code} {detail}".strip()) from None
    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as error:
        reason = getattr(error, "reason", error)
        raise ApiError(f"{method} {path} 연결 실패 ({s.api_url}): {reason}") from None
    if not 200 <= status < 300:
        raise ApiError(f"{method} {path} 응답 {status}")
    try:
        return json.loads(raw.decode("utf-8")) if raw else {}
    except ValueError:
        return {}


def health(s: cfg.Settings | None = None) -> dict:
    """정상이면 응답 본문, 아니면 ApiError (모델이 없으면 API 는 503)."""
    return _call("GET", "/health", s)


def model_info(s: cfg.Settings | None = None) -> dict:
    """이름·별칭·버전·threshold·로드 시각."""
    return _call("GET", "/model", s)


def reload(s: cfg.Settings | None = None) -> dict:
    """champion 을 다시 불러오게 한다 (재시작 없이). 응답 {"model_version": "4"}."""
    return _call("POST", "/reload", s)


def version_of(info: dict | None) -> str | None:
    """/model·/reload·/health 응답에서 모델 버전을 찾는다 (키 이름이 조금 달라도)."""
    if not isinstance(info, dict):
        return None
    for key in ("model_version", "version"):
        if info.get(key) not in (None, ""):
            return str(info[key])
    return version_of(info.get("model"))


def served_version(s: cfg.Settings | None = None) -> str | None:
    """API 가 지금 쓰는 모델 버전. 알 수 없으면 None (예외를 내지 않는다)."""
    for call in (model_info, health):
        try:
            ver = version_of(call(s))
        except ApiError:
            continue
        if ver:
            return ver
    return None
