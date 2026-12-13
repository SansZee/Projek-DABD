"""Local-only helper to issue short-lived demo JWTs; there is no HTTP issuer."""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import jwt
from dotenv import load_dotenv

from traffic_platform.auth import Role

_ISSUER = "traffic-mesh"
_AUDIENCE = "traffic-api"
_TTL = timedelta(hours=8)
_REPO_ROOT = Path(__file__).resolve().parents[3]


def create_dev_token(secret: str, subject: str, role: Role) -> str:
    if len(secret.encode("utf-8")) < 32:
        raise ValueError("JWT_SECRET harus memiliki sedikitnya 32 byte.")
    if not subject.strip():
        raise ValueError("sub tidak boleh kosong.")

    issued_at = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": subject,
            "role": role,
            "iss": _ISSUER,
            "aud": _AUDIENCE,
            "iat": issued_at,
            "exp": issued_at + _TTL,
        },
        secret,
        algorithm="HS256",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Terbitkan JWT demo lokal selama 8 jam.")
    parser.add_argument("--sub", required=True, help="Identitas demo untuk claim sub.")
    parser.add_argument("--role", required=True, choices=["viewer", "operator", "admin"])
    args = parser.parse_args(argv)

    load_dotenv(_REPO_ROOT / ".env")
    if os.getenv("DEV_TOKEN_SIGNING_ENABLED", "").lower() != "true":
        print(
            "GAGAL: set DEV_TOKEN_SIGNING_ENABLED=true hanya untuk sesi dev lokal.",
            file=sys.stderr,
        )
        return 2

    secret = os.getenv("JWT_SECRET", "").strip()
    try:
        token = create_dev_token(secret, args.sub, args.role)
    except ValueError as exc:
        print(f"GAGAL: {exc}", file=sys.stderr)
        return 2
    print(token)
    return 0


if __name__ == "__main__":
    sys.exit(main())
