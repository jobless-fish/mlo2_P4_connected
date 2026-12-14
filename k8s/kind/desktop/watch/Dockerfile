# ② 쿠버네티스 시연 화면. 빌드 (저장소 루트):
#   docker build -t hdfs-demo-watch:local k8s/kind/desktop/watch
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true", "--browser.gatherUsageStats=false", "--client.toolbarMode=minimal"]
