FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    "psycopg[binary]>=3.2.0,<4" \
    "prometheus-client>=0.20.0,<1"

RUN mkdir -p /app/traffic_platform
COPY platform/src/traffic_platform/__init__.py /app/traffic_platform/__init__.py
COPY platform/src/traffic_platform/pipeline_metrics.py /app/traffic_platform/pipeline_metrics.py
COPY platform/src/traffic_platform/structured_logging.py /app/traffic_platform/structured_logging.py

ENV PYTHONPATH=/app

EXPOSE 9101

CMD ["python", "-m", "traffic_platform.pipeline_metrics"]
