FROM python:3.12-slim

WORKDIR /app

COPY platform/dashboard/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY platform/dashboard/ ./dashboard/
RUN mkdir -p ./traffic_platform
COPY platform/src/traffic_platform/__init__.py platform/src/traffic_platform/dashboard_data.py ./traffic_platform/

ENV PYTHONUNBUFFERED=1

EXPOSE 8501

HEALTHCHECK --interval=10s --timeout=3s --retries=12 --start-period=20s \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8501/_stcore/health', timeout=2)"

CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true", "--browser.gatherUsageStats=false"]
