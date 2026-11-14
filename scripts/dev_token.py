"""Ключ и токен для локальной разработки без поставщика удостоверений.

При первом запуске создаёт пару ключей в папке ``.dev`` и файл ``.dev/jwks.json``,
на который указывает ``PIER_AUTH__JWKS_FILE``. Каждый запуск печатает новый токен.

    uv run poe dev-token
    uv run poe dev-token --sub bob --groups team-b --roles developer --hours 1

Только для разработки: закрытый ключ лежит на диске рядом с кодом.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

DEV_DIR = Path(".dev")
KEY_FILE = DEV_DIR / "private.pem"
JWKS_FILE = DEV_DIR / "jwks.json"
KID = "pier-dev"


def load_or_create_key() -> rsa.RSAPrivateKey:
    DEV_DIR.mkdir(exist_ok=True)
    if KEY_FILE.exists():
        key = serialization.load_pem_private_key(KEY_FILE.read_bytes(), password=None)
        if not isinstance(key, rsa.RSAPrivateKey):
            raise SystemExit(f"{KEY_FILE}: ожидался ключ RSA")
    else:
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        KEY_FILE.write_bytes(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )
    jwk = jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key(), as_dict=True)
    jwk.update({"kid": KID, "use": "sig", "alg": "RS256"})
    JWKS_FILE.write_text(json.dumps({"keys": [jwk]}, indent=2), encoding="utf-8")
    return key


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sub", default="alice")
    parser.add_argument("--groups", default="team-a", help="через запятую")
    parser.add_argument("--roles", default="admin", help="через запятую")
    parser.add_argument("--issuer", default="pier-dev")
    parser.add_argument("--audience", default="pier")
    parser.add_argument("--hours", type=float, default=8)
    args = parser.parse_args()

    now = int(time.time())
    token = jwt.encode(
        {
            "iss": args.issuer,
            "aud": args.audience,
            "sub": args.sub,
            "iat": now,
            "exp": now + int(args.hours * 3600),
            "groups": [g for g in args.groups.split(",") if g],
            "roles": [r for r in args.roles.split(",") if r],
        },
        load_or_create_key(),
        algorithm="RS256",
        headers={"kid": KID},
    )
    print(token)


if __name__ == "__main__":
    main()
