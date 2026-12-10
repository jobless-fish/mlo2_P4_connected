# 빌드: 저장소 루트에서  docker build -f api/Dockerfile -t hdfs-api .
FROM python:3.11-slim

WORKDIR /app
COPY api/requirements.txt /app/api/requirements.txt
RUN pip install --no-cache-dir -r /app/api/requirements.txt

COPY api/ /app/api/

ENV OPS_DB=/app/db/ops.db \
    MLFLOW_DISABLE_AGENT_HINT=1 \
    MODEL_NAME=hdfs-anomaly \
    MODEL_ALIAS=champion
EXPOSE 8000
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
