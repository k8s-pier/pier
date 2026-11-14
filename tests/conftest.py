"""Общие заготовки тестов.

Тестам с пометкой ``db`` нужен PostgreSQL. Адрес берётся из ``PIER_TEST_DATABASE_URL``,
а если переменная не задана, база поднимается в контейнере (нужен Docker).
"""

from __future__ import annotations

import os
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import jwt
import pytest
from alembic import command
from alembic.config import Config
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient
from sqlalchemy import Engine, make_url, text
from sqlalchemy.orm import Session, sessionmaker

from pier.api.main import create_app
from pier.auth import StaticKeySource, TokenVerifier
from pier.authz import AccessRequest, Decision
from pier.config import AuthSettings, Settings
from pier.container import Container
from pier.db import Base, import_models, make_engine, make_session_factory
from pier.providers import ProviderRegistry
from pier.providers.fake import FakeAdapter
from pier.reconcile import Reconciler

ISSUER = "https://idp.test/realms/demo"
AUDIENCE = "pier"
KID = "test-key"


# --- Время ---


class FakeClock:
    """Часы, которые идут только по команде теста."""

    def __init__(self) -> None:
        self.now = datetime(2026, 11, 14, 9, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **kwargs: float) -> None:
        self.now += timedelta(**kwargs)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


# --- База данных ---


@pytest.fixture(scope="session")
def database_url() -> Iterator[str]:
    url = os.environ.get("PIER_TEST_DATABASE_URL")
    if url:
        # Тесты пересоздают схему. Защита от запуска на базе с данными.
        if not make_url(url).database or not str(make_url(url).database).endswith("_test"):
            pytest.exit("PIER_TEST_DATABASE_URL: имя базы должно оканчиваться на _test", 2)
        yield url
        return
    from testcontainers.postgres import PostgresContainer

    with PostgresContainer("postgres:17-alpine", driver="psycopg") as postgres:
        yield postgres.get_connection_url()


def alembic_config(url: str) -> Config:
    config = Config("alembic.ini")
    config.set_main_option("sqlalchemy.url", url)
    config.attributes["configure_logger"] = False
    return config


@pytest.fixture(scope="session")
def engine(database_url: str) -> Iterator[Engine]:
    """База со схемой, созданной миграциями: так миграции проверяются каждым прогоном."""
    engine = make_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text("DROP SCHEMA public CASCADE"))
        connection.execute(text("CREATE SCHEMA public"))
    command.upgrade(alembic_config(database_url), "head")
    yield engine
    engine.dispose()


@pytest.fixture
def sessions(engine: Engine) -> sessionmaker[Session]:
    import_models()
    tables = ", ".join(t.name for t in Base.metadata.sorted_tables)
    with engine.begin() as connection:
        connection.execute(text(f"TRUNCATE {tables} CASCADE"))
    return make_session_factory(engine)


# --- Токены ---


@dataclass
class TokenFactory:
    private_key: rsa.RSAPrivateKey
    jwks: dict[str, Any]

    def __call__(
        self,
        sub: str = "alice",
        *,
        groups: list[str] | None = None,
        roles: list[str] | None = None,
        expires_in: int = 300,
        **claims: Any,
    ) -> str:
        now = int(time.time())
        payload = {
            "iss": ISSUER,
            "aud": AUDIENCE,
            "sub": sub,
            "iat": now,
            "exp": now + expires_in,
            "groups": groups if groups is not None else ["team-a"],
            "roles": roles if roles is not None else ["developer"],
            **claims,
        }
        return jwt.encode(payload, self.private_key, algorithm="RS256", headers={"kid": KID})


@pytest.fixture(scope="session")
def tokens() -> TokenFactory:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key(), as_dict=True)
    jwk.update({"kid": KID, "use": "sig", "alg": "RS256"})
    return TokenFactory(private_key=private_key, jwks={"keys": [jwk]})


@pytest.fixture
def auth_settings() -> AuthSettings:
    return AuthSettings(issuer=ISSUER, audience=AUDIENCE)


@pytest.fixture
def verifier(tokens: TokenFactory, auth_settings: AuthSettings) -> TokenVerifier:
    return TokenVerifier(auth_settings, StaticKeySource(tokens.jwks))


# --- Права и очередь ---


@dataclass
class ScriptedAuthorizer:
    """Точка принятия решений под управлением теста. По умолчанию всё разрешает."""

    default: Decision = Decision.ALLOW
    overrides: dict[str, Decision] = field(default_factory=dict)
    requests: list[AccessRequest] = field(default_factory=list)

    def decide(self, request: AccessRequest) -> Decision:
        self.requests.append(request)
        return self.overrides.get(request.action, self.default)

    def actions(self) -> list[str]:
        return [r.action for r in self.requests]


@dataclass
class RecordingQueue:
    reconciled: list[uuid.UUID] = field(default_factory=list)

    def reconcile(self, cluster_id: uuid.UUID) -> None:
        self.reconciled.append(cluster_id)


# --- Сервис ---


@pytest.fixture
def adapter() -> FakeAdapter:
    return FakeAdapter()


@pytest.fixture
def providers(adapter: FakeAdapter) -> ProviderRegistry:
    return ProviderRegistry([adapter])


@pytest.fixture
def authorizer() -> ScriptedAuthorizer:
    return ScriptedAuthorizer()


@pytest.fixture
def queue() -> RecordingQueue:
    return RecordingQueue()


@pytest.fixture
def container(
    sessions: sessionmaker[Session],
    verifier: TokenVerifier,
    authorizer: ScriptedAuthorizer,
    providers: ProviderRegistry,
    queue: RecordingQueue,
    clock: FakeClock,
    auth_settings: AuthSettings,
) -> Container:
    return Container(
        settings=Settings(_env_file=None, auth=auth_settings),
        sessions=sessions,
        verifier=verifier,
        authorizer=authorizer,
        providers=providers,
        queue=queue,
        clock=clock,
    )


@pytest.fixture
def reconciler(container: Container) -> Reconciler:
    return Reconciler(
        container.sessions,
        container.providers,
        container.settings.reconcile,
        clock=container.clock,
    )


@pytest.fixture
def client(container: Container, tokens: TokenFactory) -> Iterator[TestClient]:
    with TestClient(create_app(container), raise_server_exceptions=False) as test_client:
        test_client.headers["Authorization"] = f"Bearer {tokens()}"
        yield test_client


TEMPLATE_BODY: dict[str, Any] = {
    "name": "small",
    "provider": "fake",
    "k8s_version": "1.31",
    "defaults": {
        "control_plane": {"count": 1, "flavor": "2vcpu-4gb", "disk_gb": 50},
        "node_pools": [{"name": "default", "flavor": "2vcpu-4gb", "disk_gb": 50, "count": 2}],
        "zone": "zone-a",
        "public_api": True,
    },
    "limits": {"min_nodes_per_pool": 0, "max_nodes_per_pool": 5, "max_ttl": "P30D"},
}

# Ресурсы кластера по TEMPLATE_BODY: 1 управляющий и 2 рабочих узла по 2 vCPU и 4 ГБ.
SMALL = {
    "vcpu": 6,
    "ram_gb": 12,
    "disk_gb": 150,
    "load_balancers": 1,
    "public_ips": 1,
    "clusters": 1,
}
ROOMY = {
    "vcpu": 32,
    "ram_gb": 64,
    "disk_gb": 1000,
    "load_balancers": 4,
    "public_ips": 4,
    "clusters": 4,
}


@pytest.fixture
def template_id(client: TestClient) -> str:
    response = client.post("/api/v1/templates", json=TEMPLATE_BODY)
    assert response.status_code == 201, response.text
    return str(response.json()["id"])


@pytest.fixture
def tenant_with_quota(client: TestClient) -> str:
    response = client.put("/api/v1/tenants/team-a/quota", json={"limit": ROOMY})
    assert response.status_code == 200, response.text
    return "team-a"
