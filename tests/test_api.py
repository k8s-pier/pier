"""Сценарии публичного API: от запроса до базы данных."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from pier.authz import Decision
from pier.container import Container
from pier.models import AuditRecord
from pier.providers.base import TransientError
from pier.providers.fake import FakeAdapter
from pier.reconcile import Reconciler
from tests.conftest import (
    ROOMY,
    SMALL,
    TEMPLATE_BODY,
    RecordingQueue,
    ScriptedAuthorizer,
    TokenFactory,
)

pytestmark = pytest.mark.db

CLUSTERS = "/api/v1/tenants/team-a/clusters"


def create(client: TestClient, template_id: str, **body: Any) -> dict[str, Any]:
    response = client.post(CLUSTERS, json={"name": "lab-01", "template_id": template_id, **body})
    assert response.status_code == 202, response.text
    data: dict[str, Any] = response.json()
    return data


def ready(client: TestClient, template_id: str, reconciler: Reconciler) -> str:
    cluster_id = str(create(client, template_id)["id"])
    reconciler.run_until_settled(uuid.UUID(cluster_id))
    assert client.get(f"{CLUSTERS}/{cluster_id}").json()["phase"] == "ready"
    return cluster_id


def audit_rows(container: Container) -> list[AuditRecord]:
    with container.sessions() as session:
        return list(session.scalars(select(AuditRecord).order_by(AuditRecord.seq)))


# --- Служебные операции и аутентификация ---


def test_service_endpoints_need_no_token(client: TestClient) -> None:
    del client.headers["Authorization"]
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").status_code == 200
    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    assert "pier_clusters" in metrics.text


def test_request_without_token_is_401_problem(client: TestClient) -> None:
    del client.headers["Authorization"]
    response = client.get("/api/v1/me", headers={"X-Request-ID": "req-42"})
    assert response.status_code == 401
    assert response.headers["content-type"].startswith("application/problem+json")
    assert response.headers["WWW-Authenticate"] == "Bearer"
    assert response.headers["X-Request-ID"] == "req-42"
    body = response.json()
    assert body["code"] == "unauthenticated"
    assert body["request_id"] == "req-42"


def test_expired_token_is_401(client: TestClient, tokens: TokenFactory) -> None:
    client.headers["Authorization"] = f"Bearer {tokens(expires_in=-120)}"
    assert client.get("/api/v1/me").status_code == 401


def test_me_and_reference_data(client: TestClient) -> None:
    assert client.get("/api/v1/me").json() == {
        "id": "alice",
        "groups": ["team-a"],
        "roles": ["developer"],
        "tenants": ["team-a"],
    }
    actions = client.get("/api/v1/actions").json()
    assert len(actions) == 23
    assert {"name": "cluster.create", "resource_type": "cluster"}.items() <= actions[2].items()
    providers = client.get("/api/v1/providers").json()
    assert providers[0]["name"] == "fake"
    assert providers[0]["capabilities"]["suspend"] is True
    options = client.get("/api/v1/providers/fake/options").json()
    assert "1.31" in options["k8s_versions"]
    assert client.get("/api/v1/providers/nope/options").status_code == 404


def test_malformed_body_is_400_with_violations(client: TestClient, template_id: str) -> None:
    response = client.post(CLUSTERS, json={"name": "Bad Name", "template_id": template_id})
    assert response.status_code == 400
    body = response.json()
    assert body["code"] == "invalid_request"
    assert body["violations"][0]["field"] == "body.name"
    # Неизвестное поле отклоняется: опечатка не должна пройти незамеченной.
    response = client.post(
        CLUSTERS, json={"name": "lab-01", "template_id": template_id, "tll": "P1D"}
    )
    assert response.status_code == 400


# --- Шаблоны и квота ---


def test_template_must_fit_the_provider(client: TestClient) -> None:
    bad = {
        **TEMPLATE_BODY,
        "k8s_version": "0.1",
        "defaults": {
            **TEMPLATE_BODY["defaults"],
            "control_plane": {"count": 2, "flavor": "huge", "disk_gb": 50},
        },
    }
    response = client.post("/api/v1/templates", json=bad)
    assert response.status_code == 422
    problems = " ".join(response.json()["violations"])
    assert "0.1" in problems
    assert "huge" in problems
    assert "1 или 3" in problems


def test_template_lifecycle(client: TestClient, template_id: str, tenant_with_quota: str) -> None:
    assert client.post("/api/v1/templates", json=TEMPLATE_BODY).status_code == 409
    assert [t["id"] for t in client.get("/api/v1/templates").json()["items"]] == [template_id]

    create(client, template_id)
    # На шаблон ссылается кластер: он выключается, а не удаляется.
    assert client.delete(f"/api/v1/templates/{template_id}").status_code == 204
    assert client.get("/api/v1/templates").json()["items"] == []
    assert client.get(f"/api/v1/templates/{template_id}").json()["active"] is False
    response = client.post(CLUSTERS, json={"name": "lab-02", "template_id": template_id})
    assert response.status_code == 422


def test_quota_roundtrip(client: TestClient) -> None:
    empty = client.get("/api/v1/tenants/team-a/quota").json()
    assert empty["limit"]["vcpu"] == 0
    response = client.put("/api/v1/tenants/team-a/quota", json={"limit": ROOMY})
    assert response.json()["available"] == ROOMY
    assert (
        client.put(
            "/api/v1/tenants/team-a/quota", json={"limit": {**ROOMY, "vcpu": -1}}
        ).status_code
        == 400
    )


# --- Создание ---


def test_create_cluster_flow(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    reconciler: Reconciler,
    queue: RecordingQueue,
    authorizer: ScriptedAuthorizer,
) -> None:
    cluster = create(client, template_id)

    assert cluster["phase"] == "pending"
    assert cluster["desired_state"] == "running"
    assert cluster["tenant"] == "team-a"
    assert cluster["resources"] == SMALL
    assert cluster["node_pools"] == [
        {"name": "default", "flavor": "2vcpu-4gb", "disk_gb": 50, "count": 2, "ready": 0}
    ]
    assert cluster["kubeconfig_issued"] is False
    assert cluster["created_by"] == "alice"
    assert queue.reconciled == [uuid.UUID(cluster["id"])]
    # Платформа получила запрошенные ресурсы и может ввести свои ограничения.
    request = next(r for r in authorizer.requests if r.action == "cluster.create")
    assert request.resource_id == "new"
    assert request.tenant == "team-a"
    assert request.properties["requested"] == SMALL
    assert "cluster.schedule" not in authorizer.actions()

    # Чтение после записи: ресурс виден сразу, квота уже забронирована.
    assert client.get(f"{CLUSTERS}/{cluster['id']}").json()["phase"] == "pending"
    assert client.get("/api/v1/tenants/team-a/quota").json()["reserved"] == SMALL

    reconciler.run_until_settled(uuid.UUID(cluster["id"]))
    current = client.get(f"{CLUSTERS}/{cluster['id']}").json()
    assert current["phase"] == "ready"
    assert current["node_pools"][0]["ready"] == 2
    assert current["api_endpoint"]
    assert client.get("/api/v1/tenants/team-a/quota").json()["committed"] == SMALL
    events = client.get(f"{CLUSTERS}/{cluster['id']}/events").json()["items"]
    assert [e["type"] for e in events] == ["created"]
    assert events[0]["resources"]["running"] == SMALL


def test_create_errors(client: TestClient, template_id: str, tenant_with_quota: str) -> None:
    create(client, template_id)
    conflict = client.post(CLUSTERS, json={"name": "lab-01", "template_id": template_id})
    assert conflict.status_code == 409
    assert conflict.json()["code"] == "name_conflict"

    too_big = client.post(
        CLUSTERS,
        json={
            "name": "lab-02",
            "template_id": template_id,
            "node_pools": [{"name": "default", "count": 9}],
        },
    )
    assert too_big.status_code == 422
    assert too_big.json()["code"] == "validation_failed"

    missing = client.post(CLUSTERS, json={"name": "lab-03", "template_id": str(uuid.uuid4())})
    assert missing.status_code == 404


def test_quota_exceeded_response(client: TestClient, template_id: str) -> None:
    client.put("/api/v1/tenants/team-a/quota", json={"limit": {**SMALL, "vcpu": 4}})
    response = client.post(CLUSTERS, json={"name": "lab-01", "template_id": template_id})
    assert response.status_code == 409
    body = response.json()
    assert body["code"] == "quota_exceeded"
    assert body["violations"] == [{"resource": "vcpu", "requested": 6, "available": 4}]
    assert body["detail"] == "Запрошено 6 vcpu, свободно 4"


def test_tenant_without_quota_gets_quota_exceeded(client: TestClient, template_id: str) -> None:
    response = client.post(CLUSTERS, json={"name": "lab-01", "template_id": template_id})
    assert response.status_code == 409
    assert response.json()["code"] == "quota_exceeded"
    assert client.get(CLUSTERS).json() == {"items": [], "next_cursor": None}


def test_ttl_at_creation_needs_schedule_permission(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    authorizer: ScriptedAuthorizer,
) -> None:
    authorizer.overrides["cluster.schedule"] = Decision.DENY
    denied = client.post(
        CLUSTERS, json={"name": "lab-01", "template_id": template_id, "ttl": "P14D"}
    )
    assert denied.status_code == 403
    assert client.get(CLUSTERS).json()["items"] == []  # кластер не создан

    del authorizer.overrides["cluster.schedule"]
    cluster = create(client, template_id, ttl="P14D")
    assert cluster["ttl_expires_at"] == "2026-11-28T09:00:00Z"


# --- Права и аудит ---


def test_denied_action_is_audited(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    authorizer: ScriptedAuthorizer,
    container: Container,
) -> None:
    authorizer.overrides["cluster.create"] = Decision.DENY
    response = client.post(
        CLUSTERS,
        json={"name": "lab-01", "template_id": template_id},
        headers={"X-Request-ID": "req-7"},
    )
    assert response.status_code == 403
    assert response.json()["code"] == "forbidden"
    entry = audit_rows(container)[-1]
    assert (entry.action, entry.decision, entry.outcome) == ("cluster.create", "deny", "rejected")
    assert entry.subject == "alice"
    assert entry.tenant == "team-a"
    assert entry.request_id == "req-7"


def test_platform_unavailable_means_denial(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    authorizer: ScriptedAuthorizer,
    container: Container,
) -> None:
    authorizer.default = Decision.UNAVAILABLE
    response = client.post(CLUSTERS, json={"name": "lab-01", "template_id": template_id})
    assert response.status_code == 503
    assert response.json()["code"] == "authz_unavailable"
    entry = audit_rows(container)[-1]
    assert (entry.decision, entry.outcome) == ("unavailable", "rejected")
    authorizer.default = Decision.ALLOW
    assert client.get(CLUSTERS).json()["items"] == []


def test_stranger_cannot_probe_for_clusters(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    authorizer: ScriptedAuthorizer,
) -> None:
    """Без прав ответ одинаков для существующего и несуществующего кластера."""
    existing = create(client, template_id)["id"]
    authorizer.default = Decision.DENY
    assert client.get(f"{CLUSTERS}/{existing}").status_code == 403
    assert client.get(f"{CLUSTERS}/{uuid.uuid4()}").status_code == 403
    authorizer.default = Decision.ALLOW
    assert client.get(f"{CLUSTERS}/{uuid.uuid4()}").status_code == 404
    # Кластер из другого тенанта не виден по чужому пути.
    assert client.get(f"/api/v1/tenants/team-b/clusters/{existing}").status_code == 404


def test_audit_log_is_readable(
    client: TestClient, template_id: str, tenant_with_quota: str, reconciler: Reconciler
) -> None:
    cluster_id = ready(client, template_id, reconciler)
    page = client.get("/api/v1/tenants/team-a/audit", params={"limit": 2}).json()
    assert len(page["items"]) == 2
    assert page["next_cursor"]
    # Новые записи первыми: итог создания от цикла согласования, затем сам запрос.
    assert page["items"][0]["subject"] == "system:reconciler"
    assert page["items"][0]["outcome"] == "succeeded"
    assert page["items"][1]["action"] == "cluster.create"
    assert page["items"][1]["resource"] == {"type": "cluster", "id": cluster_id}
    rest = client.get(
        "/api/v1/tenants/team-a/audit", params={"limit": 2, "cursor": page["next_cursor"]}
    ).json()
    assert [i["action"] for i in rest["items"]] == ["quota.set"]
    assert rest["next_cursor"] is None
    assert client.get("/api/v1/tenants/team-a/audit", params={"cursor": "@@"}).status_code == 400


# --- Изменение ---


def test_scale_and_busy(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    reconciler: Reconciler,
    authorizer: ScriptedAuthorizer,
) -> None:
    cluster_id = ready(client, template_id, reconciler)
    patch = {"node_pools": [{"name": "default", "count": 4}]}

    response = client.patch(f"{CLUSTERS}/{cluster_id}", json=patch)
    assert response.status_code == 202
    # Чтение после записи: кластер сразу виден в переходной фазе.
    assert response.json()["phase"] == "updating"
    assert response.json()["resources"]["vcpu"] == 10
    assert authorizer.actions()[-1] == "cluster.scale"

    busy = client.patch(
        f"{CLUSTERS}/{cluster_id}", json={"node_pools": [{"name": "default", "count": 5}]}
    )
    assert busy.status_code == 409
    assert busy.json()["code"] == "cluster_busy"

    reconciler.run_until_settled(uuid.UUID(cluster_id))
    assert client.get(f"{CLUSTERS}/{cluster_id}").json()["node_pools"][0]["ready"] == 4
    # Тот же размер ещё раз: менять нечего, это не долгая операция.
    assert client.patch(f"{CLUSTERS}/{cluster_id}", json=patch).status_code == 200
    assert client.patch(f"{CLUSTERS}/{cluster_id}", json={}).status_code == 400


def test_patch_asks_a_decision_per_action(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    reconciler: Reconciler,
    authorizer: ScriptedAuthorizer,
) -> None:
    cluster_id = ready(client, template_id, reconciler)
    authorizer.requests.clear()
    authorizer.overrides["cluster.schedule"] = Decision.DENY

    both = {"node_pools": [{"name": "default", "count": 3}], "ttl": "P7D"}
    assert client.patch(f"{CLUSTERS}/{cluster_id}", json=both).status_code == 403
    assert authorizer.actions() == ["cluster.scale", "cluster.schedule"]
    # Отказ в одном действии отклоняет запрос целиком.
    assert client.get(f"{CLUSTERS}/{cluster_id}").json()["node_pools"][0]["count"] == 2

    del authorizer.overrides["cluster.schedule"]
    response = client.patch(f"{CLUSTERS}/{cluster_id}", json={"ttl": "P7D"})
    assert response.status_code == 200
    assert response.json()["ttl_expires_at"] == "2026-11-21T09:00:00Z"
    cleared = client.patch(f"{CLUSTERS}/{cluster_id}", json={"ttl": None})
    assert cleared.json()["ttl_expires_at"] is None


def test_sleep_wake_delete(
    client: TestClient, template_id: str, tenant_with_quota: str, reconciler: Reconciler
) -> None:
    cluster_id = ready(client, template_id, reconciler)
    uid = uuid.UUID(cluster_id)

    assert client.post(f"{CLUSTERS}/{cluster_id}/wake").json()["code"] == "invalid_state"
    assert client.post(f"{CLUSTERS}/{cluster_id}/retry").json()["code"] == "invalid_state"

    slept = client.post(f"{CLUSTERS}/{cluster_id}/sleep")
    assert slept.status_code == 202
    assert slept.json()["desired_state"] == "sleeping"
    assert slept.json()["phase"] == "suspending"
    reconciler.run_until_settled(uid)
    assert client.get(f"{CLUSTERS}/{cluster_id}").json()["phase"] == "sleeping"
    assert client.post(f"{CLUSTERS}/{cluster_id}/sleep").json()["code"] == "invalid_state"

    assert client.post(f"{CLUSTERS}/{cluster_id}/wake").status_code == 202
    reconciler.run_until_settled(uid)
    assert client.get(f"{CLUSTERS}/{cluster_id}").json()["phase"] == "ready"

    assert client.delete(f"{CLUSTERS}/{cluster_id}").status_code == 202
    assert client.delete(f"{CLUSTERS}/{cluster_id}").status_code == 202  # повтор безопасен
    reconciler.run_until_settled(uid)
    assert client.get(f"{CLUSTERS}/{cluster_id}").json()["phase"] == "deleted"
    assert client.get(CLUSTERS).json()["items"] == []
    assert len(client.get(CLUSTERS, params={"include_deleted": True}).json()["items"]) == 1
    assert client.delete(f"{CLUSTERS}/{cluster_id}").json()["code"] == "invalid_state"
    assert client.get("/api/v1/tenants/team-a/quota").json()["committed"]["vcpu"] == 0


def test_list_is_paginated(client: TestClient, template_id: str, tenant_with_quota: str) -> None:
    names = ["lab-01", "lab-02", "lab-03"]
    for name in names:
        create(client, template_id, name=name)
    first = client.get(CLUSTERS, params={"limit": 2}).json()
    second = client.get(CLUSTERS, params={"limit": 2, "cursor": first["next_cursor"]}).json()
    seen = [c["name"] for c in first["items"] + second["items"]]
    assert sorted(seen) == names
    assert len(first["items"]) == 2
    assert second["next_cursor"] is None
    assert client.get(CLUSTERS, params={"limit": 500}).status_code == 400


# --- Доступ ---


def test_kubeconfig_is_issued_once(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    reconciler: Reconciler,
    container: Container,
) -> None:
    cluster_id = str(create(client, template_id)["id"])
    early = client.post(f"{CLUSTERS}/{cluster_id}/kubeconfig")
    assert early.json()["code"] == "invalid_state"
    reconciler.run_until_settled(uuid.UUID(cluster_id))

    first = client.post(f"{CLUSTERS}/{cluster_id}/kubeconfig")
    assert first.status_code == 200
    assert first.headers["content-type"].startswith("application/yaml")
    assert first.headers["cache-control"] == "no-store"
    assert "kind: Config" in first.text

    second = client.post(f"{CLUSTERS}/{cluster_id}/kubeconfig")
    assert second.status_code == 409
    assert second.json()["code"] == "already_issued"
    assert client.get(f"{CLUSTERS}/{cluster_id}").json()["kubeconfig_issued"] is True
    issued = [r for r in audit_rows(container) if r.action == "cluster.access"]
    assert [(r.decision, r.outcome) for r in issued] == [("allow", "succeeded")]


def test_failed_read_does_not_spend_the_only_issue(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    reconciler: Reconciler,
    adapter: FakeAdapter,
) -> None:
    cluster_id = ready(client, template_id, reconciler)
    adapter.fail_next("get_kubeconfig", TransientError("MGMT не отвечает"))

    failed = client.post(f"{CLUSTERS}/{cluster_id}/kubeconfig")
    assert failed.status_code == 503
    assert failed.json()["code"] == "provider_unavailable"
    assert client.get(f"{CLUSTERS}/{cluster_id}").json()["kubeconfig_issued"] is False

    assert client.post(f"{CLUSTERS}/{cluster_id}/kubeconfig").status_code == 200
