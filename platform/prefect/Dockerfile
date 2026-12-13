FROM prefecthq/prefect:3.9.5-python3.12

# Dependency untuk flow batch (B3+) dan ML tracking (C1+). Versi mengikuti platform/pyproject.toml.
RUN pip install --no-cache-dir \
    "boto3>=1.35" \
    "psycopg[binary]>=3.2" \
    "deltalake>=0.20" \
    "pyarrow>=17" \
    "pandas>=2.2" \
    "pyyaml>=6" \
    "requests>=2.32" \
    "mlflow==2.22.0" \
    "scikit-learn>=1.5"

WORKDIR /opt/app/platform
