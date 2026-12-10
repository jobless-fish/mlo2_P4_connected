"""HDFS 장애 예측 API (② API·송신).

실행 (저장소 루트에서):
    uvicorn api.main:app --host 0.0.0.0 --port 8000
Swagger 문서: http://localhost:8000/docs

엔드포인트
  GET  /health         서버·모델 상태. 모델이 없으면 503 (③ monitor_dag가 호출)
  POST /predict        블록 1건 판정 후 predictions 표에 저장 (송신기, Swagger 시연)
  POST /predict/batch  여러 건 판정 (최대 1,000건). 기본은 저장하지 않음 (④ 점검·테스트)
  GET  /model          현재 모델 이름·별칭·버전·기준값·로드 시각 (⑤ 대시보드)
  POST /reload         champion을 다시 불러옴. 서버 재시작 없이 새 버전 반영 (③ train_dag, 롤백)
"""

import logging
import socket
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from api import db
from api.model_loader import ModelState
from api.schemas import (BatchRequest, BatchResponse, HealthResponse, ModelInfo,
                         PredictRequest, PredictResponse, ReloadResponse)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("api")

state = ModelState()
HOSTNAME = socket.gethostname()  # 쿠버네티스에서는 파드 이름. 어느 파드가 응답했는지 X-Served-By 로 보여 준다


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
    version="1.0",
    description="HDFS 블록의 이벤트 개수(E1~E29)로 장애 여부를 판정합니다. "
                "운영 모델은 MLflow Registry의 champion 별칭이 가리키는 버전입니다.",
    lifespan=lifespan,
)


@app.middleware("http")
async def add_process_time(request, call_next):
    """응답시간 측정 (요구사항 R3 완료 증거). 응답 헤더 X-Process-Time-ms로 돌려준다.
    X-Served-By 에는 응답한 서버(쿠버네티스에서는 파드) 이름을 넣는다."""
    start = time.perf_counter()
    response = await call_next(request)
    response.headers["X-Process-Time-ms"] = f"{(time.perf_counter() - start) * 1000:.2f}"
    response.headers["X-Served-By"] = HOSTNAME
    return response


def _require_model():
    if not state.is_loaded:
        raise HTTPException(status_code=503, detail="모델이 로드되지 않았습니다. /reload를 호출하거나 champion 별칭을 확인하세요.")


def _judge(items: list[PredictRequest]) -> list[PredictResponse]:
    rows = [it.counts.model_dump() for it in items]
    probs, used = state.predict(rows)
    return [
        PredictResponse(block_id=it.block_id, anomaly_prob=p, is_anomaly=p >= used.threshold,
                        model_version=used.version, threshold=used.threshold)
        for it, p in zip(items, probs)
    ]


@app.get("/health", response_model=HealthResponse, tags=["상태"],
         responses={503: {"model": HealthResponse, "description": "모델 없음"}})
def health():
    cur = state.current
    if cur is None:
        return JSONResponse(status_code=503, content=HealthResponse(status="no_model", model_loaded=False).model_dump())
    return HealthResponse(status="ok", model_loaded=True, model_version=cur.version)


@app.post("/predict", response_model=PredictResponse, tags=["판정"])
def predict(req: PredictRequest):
    _require_model()
    res = _judge([req])[0]
    db.save_predictions([(res.block_id, req.day, res.anomaly_prob, res.is_anomaly, res.model_version)])
    return res


@app.post("/predict/batch", response_model=BatchResponse, tags=["판정"])
def predict_batch(req: BatchRequest):
    _require_model()
    results = _judge(req.items)
    if req.save:
        db.save_predictions([(r.block_id, it.day, r.anomaly_prob, r.is_anomaly, r.model_version)
                             for r, it in zip(results, req.items)])
    return BatchResponse(count=len(results), anomalies=sum(r.is_anomaly for r in results), results=results)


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
