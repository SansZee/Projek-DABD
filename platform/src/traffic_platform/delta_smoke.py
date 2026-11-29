"""Smoke test: tulis + baca satu tabel Delta kecil di MinIO, lalu bersihkan.

Contoh:
    uv run delta-smoke          # tulis, baca, hapus prefix _smoke/kayla
    uv run delta-smoke --keep   # sisakan tabelnya untuk diperiksa
"""

from __future__ import annotations

import argparse
import sys

import pandas as pd
from deltalake import DeltaTable, write_deltalake

from .config import Settings
from .storage import delta_uri, storage_options


def cleanup_prefix(settings: Settings, prefix: str) -> int:
    import boto3
    from botocore.config import Config

    client = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", connect_timeout=5, retries={"max_attempts": 1}),
    )
    removed = 0
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=settings.minio_bucket, Prefix=prefix):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if keys:
            client.delete_objects(Bucket=settings.minio_bucket, Delete={"Objects": keys})
            removed += len(keys)
    return removed


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Smoke test Delta di MinIO")
    ap.add_argument("--keep", action="store_true", help="jangan hapus prefix _smoke setelah tes")
    args = ap.parse_args(argv)

    settings = Settings.from_env()
    options = storage_options(settings)
    uri = delta_uri(settings, "_smoke", "kayla")
    data = pd.DataFrame({"camera_id": ["SMOKE-1", "SMOKE-2"], "n": [1, 2]})

    print(f"endpoint : {settings.minio_endpoint}")
    print(f"uri      : {uri}")
    try:
        write_deltalake(uri, data, mode="overwrite", storage_options=options)
        table = DeltaTable(uri, storage_options=options)
        back = table.to_pandas()
    except Exception as exc:  # noqa: BLE001 - tampilkan penyebab apa adanya
        print(f"FAIL {type(exc).__name__}: {exc}")
        return 1

    print(f"version  : {table.version()}")
    print(f"rows     : {len(back)}")
    print(f"columns  : {list(back.columns)}")

    if len(back) != len(data):
        print(f"FAIL jumlah baris {len(back)} != {len(data)}")
        return 1
    if not args.keep:
        removed = cleanup_prefix(settings, "_smoke/kayla/")
        print(f"cleanup  : {removed} objek dihapus")
    else:
        print("keep     : tabel dibiarkan di prefix _smoke/kayla")

    print("PASS delta di MinIO")
    return 0


if __name__ == "__main__":
    sys.exit(main())
