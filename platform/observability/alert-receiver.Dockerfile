FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    "fastapi>=0.115.0,<1" \
    "uvicorn[standard]>=0.30.0,<1" \
    "psycopg[binary]>=3.2.0,<4" \
    "prometheus-client>=0.20.0,<1"

RUN mkdir -p /app/traffic_platform
COPY platform/src/traffic_platform/__init__.py /app/traffic_platform/__init__.py
COPY platform/src/traffic_platform/alert_receiver.py /app/traffic_platform/alert_receiver.py
COPY platform/src/traffic_platform/structured_logging.py /app/traffic_platform/structured_logging.py

ENV PYTHONPATH=/app

EXPOSE 8000

CMD ["uvicorn", "traffic_platform.alert_receiver:app", "--host", "0.0.0.0", "--port", "8000"]
