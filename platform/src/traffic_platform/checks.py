"""Cek environment platform: Kafka, MinIO, Postgres.

Contoh:
    uv run check-env                          # semua
    uv run check-env --skip-minio --skip-postgres
"""

from __future__ import annotations

import argparse
import json
import sys

from .config import Settings
from .kafka_probe import consume_sample, summarize


def check_kafka(settings: Settings, max_messages: int, timeout_s: float) -> bool:
    from confluent_kafka import Consumer

    print(f"[kafka] broker {settings.kafka_bootstrap}")
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": "kayla-metadata-check",
            "socket.timeout.ms": 10000,
        }
    )
    try:
        metadata = consumer.list_topics(timeout=10)
    except Exception as exc:  # noqa: BLE001
        print(f"  FAIL metadata: {type(exc).__name__}: {exc}")
        return False
    finally:
        consumer.close()

    advertised = sorted({f"{b.host}:{b.port}" for b in metadata.brokers.values()})
    print(f"  advertised: {', '.join(advertised)}")

    expected = [settings.topic_violation, settings.topic_vehicle, settings.topic_dlq]
    missing = [topic for topic in expected if topic not in metadata.topics]
    for topic in expected:
        info = metadata.topics.get(topic)
        if info is None:
            print(f"  FAIL topik tidak ada: {topic}")
            continue
        partitions = len(info.partitions)
        print(f"  OK   {topic} ({partitions} partisi)")
    if missing:
        return False

    bootstrap_host = settings.kafka_bootstrap.rsplit(":", 1)[0]
    loopback = {"127.0.0.1", "localhost", "::1"}
    if bootstrap_host not in loopback and any(b.host in loopback for b in metadata.brokers.values()):
        print("  FAIL advertised listener menunjuk loopback.")
        print("       Klien remote diarahkan ke 127.0.0.1:9092 miliknya sendiri, jadi")
        print("       metadata terbaca tetapi produce/consume gagal.")
        print(f"       Perbaikan di laptop data: set HOST_IP={bootstrap_host} di .env,")
        print("       lalu `docker compose up -d --force-recreate kafka`.")
        return False

    ok = True
    for topic in (settings.topic_violation, settings.topic_vehicle):
        result = consume_sample(settings, topic, max_messages, timeout_s)
        if result.received == 0:
            print(f"  WARN {topic}: tidak ada pesan dalam {timeout_s:.0f}s")
            continue
        if result.decode_errors:
            ok = False
            print(
                f"  FAIL {topic}: {result.decode_errors}/{result.received} gagal decode "
                f"({result.last_error})"
            )
            continue
        print(f"  OK   {topic}: {result.decoded} pesan terdekode")
        print("       " + json.dumps(summarize(topic, result.records), ensure_ascii=False))
    return ok


def check_minio(settings: Settings) -> bool:
    import boto3
    from botocore.config import Config

    print(f"[minio] {settings.minio_endpoint} bucket={settings.minio_bucket}")
    client = boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        region_name="us-east-1",
        config=Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 1}),
    )
    try:
        buckets = [b["Name"] for b in client.list_buckets().get("Buckets", [])]
    except Exception as exc:  # noqa: BLE001
        print(f"  FAIL {type(exc).__name__}: {exc}")
        print("       Port 9000 tertutup dari laptop ini. Minta Kesan bind service")
        print("       ke IP Tailscale, mis. ports: [\"100.102.224.96:9000:9000\"].")
        return False
    print(f"  OK   bucket terlihat: {buckets}")
    if settings.minio_bucket not in buckets:
        print(f"  WARN bucket {settings.minio_bucket!r} belum ada")
    return True


def check_postgres(settings: Settings) -> bool:
    import psycopg

    print(
        f"[postgres] {settings.postgres_user}@{settings.postgres_host}:"
        f"{settings.postgres_port}/{settings.postgres_db}"
    )
    try:
        with psycopg.connect(settings.postgres_dsn, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute("select current_database(), current_user, version()")
                database, user, version = cur.fetchone()
    except Exception as exc:  # noqa: BLE001
        print(f"  FAIL {type(exc).__name__}: {exc}")
        print("       Port 5432 tertutup dari laptop ini. Minta Kesan bind ke Tailscale,")
        print("       mis. ports: [\"100.102.224.96:5432:5432\"].")
        return False
    print(f"  OK   db={database} user={user} {version.split(',')[0]}")
    return True


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Cek environment platform (Kafka/MinIO/Postgres)")
    ap.add_argument("--max-messages", type=int, default=200)
    ap.add_argument("--timeout", type=float, default=20.0, help="detik per topik")
    ap.add_argument("--skip-kafka", action="store_true")
    ap.add_argument("--skip-minio", action="store_true")
    ap.add_argument("--skip-postgres", action="store_true")
    args = ap.parse_args(argv)

    settings = Settings.from_env()
    results: list[tuple[str, bool]] = []
    if not args.skip_kafka:
        results.append(("kafka", check_kafka(settings, args.max_messages, args.timeout)))
    if not args.skip_minio:
        results.append(("minio", check_minio(settings)))
    if not args.skip_postgres:
        results.append(("postgres", check_postgres(settings)))

    print("\nRingkasan:")
    for name, ok in results:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}")
    return 0 if all(ok for _, ok in results) else 1


if __name__ == "__main__":
    sys.exit(main())
