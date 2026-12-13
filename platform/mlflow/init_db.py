"""Pastikan schema/database backend MLflow tersedia di PostgreSQL sebelum server start."""

from __future__ import annotations

import os
import re
import sys

import psycopg2


def main() -> int:
    user = os.getenv("SVC_MLFLOW_USER", "svc_mlflow").strip()
    password = os.getenv("SVC_MLFLOW_PASSWORD", "").strip()
    target_db = os.getenv("MLFLOW_DB_NAME") or os.getenv("POSTGRES_DB", "traffic")
    target_schema = os.getenv("MLFLOW_DB_SCHEMA", "mlflow")
    if not password:
        raise RuntimeError("SVC_MLFLOW_PASSWORD is required")

    for ident in (target_db, target_schema):
        if not re.fullmatch(r"[A-Za-z0-9_]+", ident):
            raise ValueError(f"Identifier PostgreSQL tidak valid: {ident!r}")

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=target_db,
        user=user,
        password=password,
    )
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT n.nspowner = r.oid
                FROM pg_namespace AS n
                JOIN pg_roles AS r ON r.rolname = current_user
                WHERE n.nspname = %s
                """,
                (target_schema,),
            )
            result = cur.fetchone()
            if result is None or not result[0]:
                raise RuntimeError(
                    f"Schema MLflow '{target_schema}' must exist and be owned by {user}"
                )
            print(f"Schema MLflow '{target_schema}' siap di DB '{target_db}'.")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
