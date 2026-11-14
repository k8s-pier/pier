"""Выгрузка описания OpenAPI в файл: ``python -m pier.api.openapi openapi/openapi.json``."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from pier.api.main import create_app
from pier.auth import StaticKeySource, TokenVerifier
from pier.authz import RolesAuthorizer
from pier.config import Settings
from pier.container import Container, NullQueue
from pier.db import make_engine, make_session_factory
from pier.providers import ProviderRegistry


def build_schema() -> dict[str, Any]:
    """Собрать описание без подключения к базе и внешним системам."""
    settings = Settings(_env_file=None)
    container = Container(
        settings=settings,
        sessions=make_session_factory(make_engine("postgresql+psycopg://")),
        verifier=TokenVerifier(settings.auth, StaticKeySource({"keys": []})),
        authorizer=RolesAuthorizer(settings.authz),
        providers=ProviderRegistry(),
        queue=NullQueue(),
    )
    return create_app(container).openapi()


def render() -> str:
    return json.dumps(build_schema(), ensure_ascii=False, indent=2, sort_keys=True) + "\n"


def main() -> None:
    target = Path(sys.argv[1] if len(sys.argv) > 1 else "openapi/openapi.json")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(render(), encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
