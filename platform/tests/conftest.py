"""Fake S3/MinIO in-memory untuk unit test tanpa jaringan."""

from __future__ import annotations

import hashlib

import pytest


class Body:
    def __init__(self, data: bytes):
        self.data = data

    def read(self) -> bytes:
        return self.data

    def iter_chunks(self, chunk_size: int = 8192):
        for start in range(0, len(self.data), chunk_size):
            yield self.data[start : start + chunk_size]


class FakePaginator:
    def __init__(self, client: "FakeS3"):
        self.client = client

    def paginate(self, Bucket: str, Prefix: str = "", **_kwargs):
        objects = [
            {
                "Key": key,
                "Size": len(value),
                "ETag": f'"{hashlib.md5(value).hexdigest()}"',
            }
            for key, value in sorted(self.client.store.get(Bucket, {}).items())
            if key.startswith(Prefix)
        ]
        if objects:
            yield {"Contents": objects, "KeyCount": len(objects)}
        else:
            yield {"KeyCount": 0}


class FakeS3:
    def __init__(self):
        self.store: dict[str, dict[str, bytes]] = {}

    def head_bucket(self, Bucket: str):
        if Bucket not in self.store:
            raise RuntimeError("404 NoSuchBucket")

    def create_bucket(self, Bucket: str):
        self.store.setdefault(Bucket, {})

    def get_paginator(self, _name: str):
        return FakePaginator(self)

    def get_object(self, Bucket: str, Key: str):
        return {"Body": Body(self.store[Bucket][Key])}

    def put_object(self, Bucket: str, Key: str, Body, **_kwargs):
        payload = Body if isinstance(Body, bytes) else str(Body).encode()
        self.store.setdefault(Bucket, {})[Key] = payload

    def copy_object(self, Bucket: str, Key: str, CopySource: dict):
        source = self.store[CopySource["Bucket"]][CopySource["Key"]]
        self.store.setdefault(Bucket, {})[Key] = source

    def list_objects_v2(self, Bucket: str, Prefix: str = "", MaxKeys: int | None = None):
        keys = [key for key in self.store.get(Bucket, {}) if key.startswith(Prefix)]
        keys.sort()
        selected = keys if MaxKeys is None else keys[:MaxKeys]
        if not selected:
            return {"KeyCount": 0}
        return {
            "KeyCount": len(selected),
            "Contents": [{"Key": key} for key in selected],
        }


@pytest.fixture
def fake_s3() -> FakeS3:
    return FakeS3()
