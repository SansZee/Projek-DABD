FROM prefecthq/prefect:3.9.5-python3.12

# Dependency untuk flow batch (B3+). Versi mengikuti platform/pyproject.toml.
RUN pip install --no-cache-dir \
    "boto3>=1.35" \
    "psycopg[binary]>=3.2" \
    "deltalake>=0.20" \
    "pyarrow>=17" \
    "pandas>=2.2" \
    "pyyaml>=6" \
    "requests>=2.32"

WORKDIR /opt/app/platform
