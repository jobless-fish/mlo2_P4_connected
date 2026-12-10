FROM python:3.11-slim
WORKDIR /app
COPY dashboard/requirements.txt /app/dashboard/requirements.txt
RUN pip install --no-cache-dir -r dashboard/requirements.txt
RUN pip check
COPY dashboard /app/dashboard
RUN useradd --create-home dashboard && mkdir -p /app/storage/dashboard && chown -R dashboard:dashboard /app
USER dashboard
ENV DASHBOARD_DATA_DIR=/app/storage/dashboard
EXPOSE 8501
HEALTHCHECK --interval=30s --timeout=5s CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8501/_stcore/health',timeout=3)"
CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true", "--server.maxUploadSize=20", "--browser.gatherUsageStats=false"]
