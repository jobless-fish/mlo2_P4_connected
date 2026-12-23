"""HDFS 장애 예측 API (② API·송신).

실행 (저장소 루트에서):
    uvicorn api.main:app --host 0.0.0.0 --port 8000
Swagger 문서: http://localhost:8000/docs

엔드포인트
  GET  /health         서버·모델 상태. 모델이 없으면 503 (③ monitor_dag가 호출)
  POST /predict        블록 1건 판정 후 predictions 표에 저장 (송신기, Swagger 시연)
                       미지 템플릿(E1~E29 밖)이 있으면 판정 보류 202 + quarantine 기록
                       깨진 입력은 422 + quarantine 기록 (predict_api v2, 평가서 2-5)
  POST /predict/batch  여러 건 판정 (최대 1,000건). 기본은 저장하지 않음 (④ 점검·테스트)
  GET  /model          현재 모델 이름·별칭·버전·기준값·로드 시각 (⑤ 대시보드)
  POST /reload         champion을 다시 불러옴. 서버 재시작 없이 새 버전 반영 (③ train_dag, 롤백)
"""

import json
import logging
import os
import socket
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from api import db
from api.model_loader import ModelState
from api.schemas import (BatchRequest, BatchResponse, Counts, HealthResponse, HeldResponse, ModelInfo,
                         PredictRequest, PredictResponse, ReloadResponse, split_counts)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("api")

state = ModelState()
HOSTNAME = socket.gethostname()  # 쿠버네티스에서는 파드 이름. 어느 파드가 응답했는지 X-Served-By 로 보여 준다
LOGGED_PATHS = ("/predict", "/predict/batch")   # 판정 요청만 api_requests 에 남긴다 (/health 등은 남기지 않음)
REQUEST_LOG = os.getenv("API_REQUEST_LOG", "1") != "0"


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init_db()
    try:
        state.load()
    except Exception as e:  # 모델이 아직 없어도 서버는 뜬다. /health가 503으로 알려 준다
        log.warning("시작할 때 모델을 불러오지 못했습니다: %s", e)
    yield


app = FastAPI(
    title="HDFS 장애 예측 API",
    version="2.0",
    description="HDFS 블록의 이벤트 개수(E1~E29)로 장애 여부를 판정합니다. "
                "운영 모델은 MLflow Registry의 champion 별칭이 가리키는 버전입니다.",
    lifespan=lifespan,
)


@app.middleware("http")
async def add_process_time(request, call_next):
    """응답시간 측정 (요구사항 R3 완료 증거). 응답 헤더 X-Process-Time-ms로 돌려준다.
    X-Served-By 에는 응답한 서버(쿠버네티스에서는 파드) 이름을 넣는다."""
    start = time.perf_counter()
    try:
        response = await call_next(request)
    except Exception:
        await _log_request(request, 500, (time.perf_counter() - start) * 1000)
        raise
    ms = (time.perf_counter() - start) * 1000
    response.headers["X-Process-Time-ms"] = f"{ms:.2f}"
    response.headers["X-Served-By"] = HOSTNAME
    await _log_request(request, response.status_code, ms)
    return response


async def _log_request(request: Request, status: int, ms: float) -> None:
    """판정 요청마다 결과 코드(200 판정·202 보류·422 거절·503 모델 없음·500)와 응답시간을 api_requests 에 남긴다.
    기록이 실패해도 응답은 그대로 보낸다."""
    if not REQUEST_LOG or request.url.path not in LOGGED_PATHS:
        return
    items = getattr(request.state, "items", None)
    held = getattr(request.state, "held", None)
    version = state.current.version if state.current else None
    try:
        await run_in_threadpool(db.save_request, (request.url.path, status, round(ms, 2), items, held, version, HOSTNAME))
    except Exception:  # noqa: BLE001
        log.exception("api_requests 기록 실패")


def _require_model():
    if not state.is_loaded:
        raise HTTPException(status_code=503, detail="모델이 로드되지 않았습니다. /reload를 호출하거나 champion 별칭을 확인하세요.")


def _judge(items: list[PredictRequest]) -> list[PredictResponse | HeldResponse]:
    """아는 템플릿(E1~E29)으로 점수를 내고, 미지 템플릿이 있는 건은 판정을 보류한다."""
    split = [split_counts(it.counts) for it in items]
    rows = [Counts(**known).model_dump() for known, _ in split]
    probs, used = state.predict(rows)
    out: list[PredictResponse | HeldResponse] = []
    for it, (_, unknown), p in zip(items, split, probs):
        if unknown:
            out.append(HeldResponse(block_id=it.block_id, unknown_templates=list(unknown), anomaly_prob_known=p,
                                    model_version=used.version, threshold=used.threshold))
        else:
            out.append(PredictResponse(block_id=it.block_id, anomaly_prob=p, is_anomaly=p >= used.threshold,
                                       model_version=used.version, threshold=used.threshold))
    return out


def _held_row(it: PredictRequest, res: HeldResponse) -> tuple:
    _, unknown = split_counts(it.counts)
    return (res.block_id, it.batch, "unknown_template", json.dumps({"unknown_templates": unknown}), res.model_version)


@app.exception_handler(RequestValidationError)
async def record_invalid_input(request: Request, exc: RequestValidationError):
    """깨진 입력은 422 로 거절하되, 판정 경로면 quarantine 에 invalid_input 으로 남긴다 (수집 이상 감시용)."""
    if request.url.path in ("/predict", "/predict/batch"):
        try:
            body = exc.body if isinstance(exc.body, dict) else {}
            block_id = body.get("block_id") if request.url.path == "/predict" else None
            batch = body.get("batch") if isinstance(body.get("batch"), int) else None
            errors = [{"loc": [str(x) for x in e.get("loc", [])][1:], "msg": e.get("msg", "")} for e in exc.errors()[:5]]
            detail = json.dumps({"path": request.url.path, "errors": errors, "error_count": len(exc.errors())},
                                ensure_ascii=False)
            version = state.current.version if state.current else None
            db.save_quarantine([(str(block_id) if block_id is not None else None, batch, "invalid_input", detail, version)])
        except Exception:  # 기록이 실패해도 422 응답은 그대로 보낸다
            log.exception("quarantine 기록 실패")
    return await request_validation_exception_handler(request, exc)


@app.get("/health", response_model=HealthResponse, tags=["상태"],
         responses={503: {"model": HealthResponse, "description": "모델 없음"}})
def health():
    cur = state.current
    if cur is None:
        return JSONResponse(status_code=503, content=HealthResponse(status="no_model", model_loaded=False).model_dump())
    return HealthResponse(status="ok", model_loaded=True, model_version=cur.version)


@app.post("/predict", response_model=PredictResponse, tags=["판정"],
          responses={202: {"model": HeldResponse, "description": "미지 템플릿 → 판정 보류, quarantine 기록"},
                     422: {"description": "깨진 입력 → 거절, quarantine 기록"}})
def predict(req: PredictRequest, request: Request):
    request.state.items = 1
    _require_model()
    res = _judge([req])[0]
    request.state.held = int(isinstance(res, HeldResponse))
    if isinstance(res, HeldResponse):
        db.save_quarantine([_held_row(req, res)])
        return JSONResponse(status_code=202, content=res.model_dump())
    db.save_predictions([(res.block_id, req.batch, res.anomaly_prob, res.is_anomaly, res.model_version)])
    return res


@app.post("/predict/batch", response_model=BatchResponse, tags=["판정"])
def predict_batch(req: BatchRequest, request: Request):
    request.state.items = len(req.items)
    _require_model()
    results = _judge(req.items)
    judged = [(r, it) for r, it in zip(results, req.items) if isinstance(r, PredictResponse)]
    held = [(r, it) for r, it in zip(results, req.items) if isinstance(r, HeldResponse)]
    request.state.held = len(held)
    if req.save:
        db.save_predictions([(r.block_id, it.batch, r.anomaly_prob, r.is_anomaly, r.model_version) for r, it in judged])
        if held:
            db.save_quarantine([_held_row(it, r) for r, it in held])
    return BatchResponse(count=len(results), anomalies=sum(r.is_anomaly for r, _ in judged), held=len(held),
                         results=results)


@app.get("/model", response_model=ModelInfo, tags=["모델"])
def model_info():
    _require_model()
    cur = state.current
    return ModelInfo(name=state.name, alias=state.alias, version=cur.version, threshold=cur.threshold,
                     source=cur.source, loaded_at=cur.loaded_at)


@app.post("/reload", response_model=ReloadResponse, tags=["모델"])
def reload_model():
    prev = state.current.version if state.current else None
    try:
        new = state.load()
    except Exception as e:  # 실패하면 이전 모델로 계속 판정
        log.exception("reload 실패")
        raise HTTPException(status_code=503, detail=f"새 모델을 불러오지 못해 이전 모델({prev})을 유지합니다: {e}")
    return ReloadResponse(previous_version=prev, model_version=new.version, threshold=new.threshold,
                          changed=prev != new.version)
