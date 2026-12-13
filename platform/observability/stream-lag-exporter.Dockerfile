FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    "boto3>=1.35.0,<2" \
    "confluent-kafka>=2.6.0,<3" \
    "prometheus-client>=0.20.0,<1"

RUN mkdir -p /app/traffic_platform
COPY platform/src/traffic_platform/__init__.py /app/traffic_platform/__init__.py
COPY platform/src/traffic_platform/stream_lag_metrics.py /app/traffic_platform/stream_lag_metrics.py
COPY platform/src/traffic_platform/structured_logging.py /app/traffic_platform/structured_logging.py

ENV PYTHONPATH=/app

EXPOSE 9102

CMD ["python", "-m", "traffic_platform.stream_lag_metrics"]
