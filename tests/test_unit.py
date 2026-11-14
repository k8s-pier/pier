"""Тесты без базы данных: ресурсы, фазы, токен, права."""

from __future__ import annotations

import json
import time
from typing import Any

import httpx
import jwt
import pytest

from pier.auth import Subject, TokenVerifier
from pier.authz import (
    ACTION_NAMES,
    ACTIONS,
    AccessRequest,
    Decision,
    PdpAuthorizer,
    RolesAuthorizer,
)
from pier.config import AuthSettings, AuthzSettings
from pier.errors import QuotaExceeded, Unauthenticated
from pier.events import billable
from pier.phases import STABLE, TERMINAL, TRANSITIONAL, TRANSITIONS, Phase, can_transition
from pier.resources import ResourceVector
from tests.conftest import AUDIENCE, ISSUER, TokenFactory

# --- Ресурсы ---


def test_vector_arithmetic() -> None:
    a = ResourceVector(vcpu=4, ram_gb=8, clusters=1)
    b = ResourceVector(vcpu=1, ram_gb=10)
    assert a + b == ResourceVector(vcpu=5, ram_gb=18, clusters=1)
    assert (a - b).positive_part() == ResourceVector(vcpu=3, clusters=1)
    assert ResourceVector().is_zero()
    assert ResourceVector.from_mapping(a.as_dict()) == a


def test_exceeding_reports_only_lacking_resources() -> None:
    wanted = ResourceVector(vcpu=8, ram_gb=4)
    assert wanted.exceeding(ResourceVector(vcpu=4, ram_gb=4)) == [("vcpu", 8, 4)]
    assert wanted.exceeding(ResourceVector(vcpu=8, ram_gb=4)) == []
    # Квоту опустили ниже занятости: доступно отрицательное число, показывается ноль.
    assert wanted.exceeding(ResourceVector(vcpu=-2, ram_gb=4)) == [("vcpu", 8, 0)]


def test_sleeping_cluster_keeps_paying_for_disks_and_addresses() -> None:
    total = ResourceVector(vcpu=6, ram_gb=12, disk_gb=150, load_balancers=1, public_ips=1)
    split = billable(total, sleeping=True)
    assert split["running"] == {**ResourceVector(disk_gb=150, public_ips=1).as_dict()}
    assert split["stopped"]["vcpu"] == 6
    assert split["stopped"]["load_balancers"] == 1


def test_quota_error_is_a_problem_document() -> None:
    error = QuotaExceeded("Запрошено 8 vcpu, свободно 4", violations=[{"resource": "vcpu"}])
    body = error.to_dict("req-1")
    assert body["status"] == 409
    assert body["code"] == "quota_exceeded"
    assert body["type"].endswith("/quota-exceeded")
    assert body["request_id"] == "req-1"
    assert body["violations"] == [{"resource": "vcpu"}]


# --- Фазы ---


def test_every_phase_is_classified() -> None:
    assert set(Phase) == STABLE | TRANSITIONAL
    assert set(TRANSITIONS) == set(Phase)
    assert all(not TRANSITIONS[p] for p in TERMINAL)


def test_transitions_follow_the_state_diagram() -> None:
    assert can_transition(Phase.PENDING, Phase.PROVISIONING)
    assert can_transition(Phase.CONFIGURING, Phase.CLEANING_UP)
    assert not can_transition(Phase.PENDING, Phase.READY)
    assert not can_transition(Phase.DELETED, Phase.READY)
    # У удаления и очистки нет выхода в ошибку.
    assert Phase.ERROR not in TRANSITIONS[Phase.DELETING]
    assert TRANSITIONS[Phase.CLEANING_UP] == {Phase.FAILED}


def test_delete_is_reachable_from_everything_alive() -> None:
    for phase in set(Phase) - TERMINAL - {Phase.CLEANING_UP, Phase.DELETING}:
        assert can_transition(phase, Phase.DELETING), phase


# --- Токен ---


def test_valid_token_gives_subject(verifier: TokenVerifier, tokens: TokenFactory) -> None:
    subject = verifier.verify(tokens("alice", groups=["/team-a", "devs"], roles=["lead"]))
    assert subject.id == "alice"
    # Ведущая косая черта Keycloak отброшена.
    assert subject.groups == ("team-a", "devs")
    assert subject.tenants == ("team-a", "devs")
    assert subject.roles == ("lead",)


@pytest.mark.parametrize(
    "claims",
    [
        {"expires_in": -60},
        {"aud": "another-service"},
        {"iss": "https://evil.test"},
        {"sub": ""},
    ],
)
def test_bad_token_is_rejected(
    verifier: TokenVerifier, tokens: TokenFactory, claims: dict[str, Any]
) -> None:
    with pytest.raises(Unauthenticated):
        verifier.verify(tokens(**claims))


def test_token_without_expiry_is_rejected(verifier: TokenVerifier, tokens: TokenFactory) -> None:
    token = jwt.encode(
        {"iss": ISSUER, "aud": AUDIENCE, "sub": "alice"},
        tokens.private_key,
        algorithm="RS256",
        headers={"kid": "test-key"},
    )
    with pytest.raises(Unauthenticated):
        verifier.verify(token)


def test_symmetric_signature_is_rejected(verifier: TokenVerifier) -> None:
    """Токен, подписанный общим секретом, не принимается, даже если остальное верно."""
    forged = jwt.encode(
        {"iss": ISSUER, "aud": AUDIENCE, "sub": "mallory", "exp": int(time.time()) + 60},
        "x" * 32,
        algorithm="HS256",
        headers={"kid": "test-key"},
    )
    with pytest.raises(Unauthenticated):
        verifier.verify(forged)


def test_unknown_key_is_rejected(verifier: TokenVerifier, tokens: TokenFactory) -> None:
    token = jwt.encode(
        {"iss": ISSUER, "aud": AUDIENCE, "sub": "alice", "exp": int(time.time()) + 60},
        tokens.private_key,
        algorithm="RS256",
        headers={"kid": "rotated-away"},
    )
    with pytest.raises(Unauthenticated):
        verifier.verify(token)


def test_symmetric_algorithms_cannot_be_configured() -> None:
    with pytest.raises(ValueError, match="асимметричной"):
        AuthSettings(algorithms=["HS256"])


# --- Права ---


def _request(action: str = "cluster.scale", **kwargs: Any) -> AccessRequest:
    defaults: dict[str, Any] = {
        "subject": Subject(
            id="alice", groups=("team-a",), roles=("developer",), tenants=("team-a",), token="t"
        ),
        "action": action,
        "resource_id": "c-1",
        "tenant": "team-a",
        "properties": {"name": "lab-01"},
        "request_id": "req-1",
    }
    return AccessRequest(**{**defaults, **kwargs})


def test_action_list_matches_the_contract() -> None:
    assert len(ACTIONS) == 23
    assert len(ACTION_NAMES) == 23
    assert {"cluster.restore", "cluster.schedule", "tenant.manage"} <= ACTION_NAMES


def test_authzen_body_shape() -> None:
    body = _request().to_authzen()
    assert body["subject"] == {
        "type": "user",
        "id": "alice",
        "properties": {"groups": ["team-a"], "roles": ["developer"]},
    }
    assert body["action"] == {"name": "cluster.scale"}
    assert body["resource"] == {
        "type": "cluster",
        "id": "c-1",
        "properties": {"name": "lab-01", "tenant": "team-a"},
    }
    assert body["context"] == {"request_id": "req-1"}
    assert "token" not in body["context"]
    assert _request().to_authzen(forward_token=True)["context"]["token"] == "t"


def _pdp(handler: Any, **settings: Any) -> PdpAuthorizer:
    config = AuthzSettings(pdp_url="https://pdp.test/decision", pdp_token="svc", **settings)
    return PdpAuthorizer(config, httpx.Client(transport=httpx.MockTransport(handler)))


def test_pdp_allows_only_explicit_true() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"decision": True, "context": {"reason": "ok"}})

    assert _pdp(handler).decide(_request()) is Decision.ALLOW
    assert seen[0].headers["Authorization"] == "Bearer svc"
    assert json.loads(seen[0].content)["action"]["name"] == "cluster.scale"


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, json={"decision": False}),
        httpx.Response(200, json={"decision": "true"}),
        httpx.Response(200, json={}),
        httpx.Response(200, text="not json"),
        httpx.Response(204),
        httpx.Response(403, json={"decision": True}),
    ],
)
def test_pdp_everything_else_is_denial(response: httpx.Response) -> None:
    assert _pdp(lambda request: response).decide(_request()) is Decision.DENY


def test_pdp_unavailable_after_one_retry() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectTimeout("нет ответа")

    assert _pdp(handler).decide(_request()) is Decision.UNAVAILABLE
    assert calls == 2


def test_pdp_recovers_on_retry() -> None:
    responses = iter([httpx.Response(503), httpx.Response(200, json={"decision": True})])
    assert _pdp(lambda request: next(responses)).decide(_request()) is Decision.ALLOW


def test_roles_mode() -> None:
    authorizer = RolesAuthorizer(
        AuthzSettings(
            mode="roles",
            roles={"developer": ["cluster.read", "cluster.scale"], "lead": ["cluster.*"]},
        )
    )
    assert authorizer.decide(_request("cluster.scale")) is Decision.ALLOW
    assert authorizer.decide(_request("cluster.delete")) is Decision.DENY
    assert authorizer.decide(_request("quota.set")) is Decision.DENY
    lead = Subject(id="bob", roles=("lead",), tenants=("team-a",))
    assert authorizer.decide(_request("cluster.delete", subject=lead)) is Decision.ALLOW
    assert authorizer.decide(_request("quota.set", subject=lead)) is Decision.DENY
    # Роль подходит, но пользователь не состоит в тенанте.
    assert authorizer.decide(_request("cluster.scale", tenant="team-b")) is Decision.DENY
