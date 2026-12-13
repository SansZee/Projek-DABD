FROM python:3.12-slim

WORKDIR /opt/app/platform

RUN pip install --no-cache-dir \
    "fastapi>=0.115.0,<1" \
    "uvicorn[standard]>=0.30.0,<1" \
    "PyJWT>=2.10.1,<3" \
    "prometheus-client>=0.20.0,<1" \
    "psycopg[binary]>=3.2.0" \
    "python-dotenv>=1.0.1"

COPY platform/src ./src

ENV PYTHONPATH=/opt/app/platform/src

EXPOSE 8000

CMD ["uvicorn", "traffic_platform.api:app", "--host", "0.0.0.0", "--port", "8000"]
