FROM python:3.12-slim

# MLflow tracking & model registry server (C1 / F-11).
RUN pip install --no-cache-dir \
    "mlflow==2.22.0" \
    "psycopg2-binary>=2.9.10" \
    "boto3>=1.35.0"

COPY platform/mlflow/init_db.py /opt/mlflow/init_db.py

EXPOSE 5000
