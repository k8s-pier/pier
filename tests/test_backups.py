"""Резервные копии: политика, копия вручную, восстановление, права."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from pier import backups
from pier.authz import Decision
from pier.backups import FakeBackupEngine
from pier.container import Container
from pier.models import OutboxEvent
from pier.reconcile import Reconciler
from tests.conftest import SMALL, FakeClock, ScriptedAuthorizer

pytestmark = pytest.mark.db

TENANT = "/api/v1/tenants/team-a"
CLUSTERS = f"{TENANT}/clusters"


class Vault:
    """Готовый кластер и короткие команды над его копиями."""

    def __init__(
        self,
        client: TestClient,
        container: Container,
        reconciler: Reconciler,
        clock: FakeClock,
        template_id: str,
    ) -> None:
        self.client = client
        self.container = container
        self.reconciler = reconciler
        self.clock = clock
        self.template_id = template_id
        assert isinstance(container.backups, FakeBackupEngine)
        self.engine = container.backups
        self.cluster_id = self.new_cluster("lab-01")

    def new_cluster(self, name: str) -> str:
        response = self.client.post(CLUSTERS, json={"name": name, "template_id": self.template_id})
        assert response.status_code == 202, response.text
        cluster_id = str(response.json()["id"])
        self.settle(cluster_id)
        return cluster_id

    def settle(self, cluster_id: str) -> None:
        self.reconciler.run_until_settled(uuid.UUID(cluster_id))

    def tick(self) -> backups.Progress:
        return backups.advance(self.container.sessions, self.engine, self.clock())

    def backup(self) -> dict[str, Any]:
        response = self.client.post(f"{CLUSTERS}/{self.cluster_id}/backups")
        assert response.status_code == 202, response.text
        data: dict[str, Any] = response.json()
        return data

    def completed_backup(self) -> str:
        backup_id = str(self.backup()["id"])
        self.tick()
        self.tick()
        assert self.status(backup_id) == "completed"
        return backup_id

    def status(self, backup_id: str) -> str:
        return str(self.client.get(f"{TENANT}/backups/{backup_id}").json()["status"])

    def restore_status(self, restore_id: str) -> str:
        return str(self.client.get(f"{TENANT}/restores/{restore_id}").json()["status"])

    def outbox(self) -> list[str]:
        with self.container.sessions() as session:
            return list(session.scalars(select(OutboxEvent.type).order_by(OutboxEvent.seq)))


@pytest.fixture
def vault(
    client: TestClient,
    container: Container,
    reconciler: Reconciler,
    clock: FakeClock,
    template_id: str,
    tenant_with_quota: str,
) -> Vault:
    return Vault(client, container, reconciler, clock, template_id)


# --- Копия ---


def test_manual_backup_runs_to_completion_and_can_be_deleted(vault: Vault) -> None:
    created = vault.backup()
    assert created["status"] == "pending"
    assert created["origin"] == "manual"
    assert created["expires_at"] == "2026-11-28T09:00:00Z"  # 14 суток по умолчанию
    backup_id = created["id"]

    vault.tick()
    assert vault.status(backup_id) == "in_progress"
    vault.tick()
    assert vault.status(backup_id) == "completed"
    listed = vault.client.get(f"{CLUSTERS}/{vault.cluster_id}/backups").json()["items"]
    assert [b["id"] for b in listed] == [backup_id]

    assert vault.client.delete(f"{TENANT}/backups/{backup_id}").status_code == 202
    assert vault.status(backup_id) == "deleting"
    vault.tick()
    assert vault.client.get(f"{TENANT}/backups/{backup_id}").status_code == 404
    assert vault.engine.deleted == [backup_id]
    assert vault.client.get(f"{CLUSTERS}/{vault.cluster_id}/backups").json()["items"] == []


def test_sleeping_cluster_cannot_be_backed_up(vault: Vault) -> None:
    assert vault.client.post(f"{CLUSTERS}/{vault.cluster_id}/sleep").status_code == 202
    vault.settle(vault.cluster_id)
    response = vault.client.post(f"{CLUSTERS}/{vault.cluster_id}/backups")
    assert response.status_code == 409
    assert response.json()["code"] == "invalid_state"


def test_failed_backup_is_reported_to_the_platform(vault: Vault) -> None:
    backup_id = str(vault.backup()["id"])
    vault.tick()
    vault.engine.fail.add(backup_id)
    vault.tick()
    body = vault.client.get(f"{TENANT}/backups/{backup_id}").json()
    assert body["status"] == "failed"
    assert body["error"]
    assert vault.outbox()[-1] == "backup.failed"
    # Из неудачной копии восстановить нельзя.
    restore = vault.client.post(
        f"{TENANT}/backups/{backup_id}/restore", json={"target": "new", "name": "lab-02"}
    )
    assert restore.status_code == 409


def test_engine_outage_only_delays_the_backup(vault: Vault) -> None:
    backup_id = str(vault.backup()["id"])
    vault.engine.down = True
    assert vault.tick().backups == 0
    assert vault.status(backup_id) == "pending"
    vault.engine.down = False
    vault.tick()
    vault.tick()
    assert vault.status(backup_id) == "completed"


def test_expired_backup_is_removed(vault: Vault) -> None:
    backup_id = vault.completed_backup()
    vault.clock.advance(days=14, minutes=1)
    vault.tick()
    assert vault.client.get(f"{TENANT}/backups/{backup_id}").status_code == 404
    assert vault.engine.deleted == [backup_id]


# --- Восстановление ---


def test_restore_into_a_new_cluster_recreates_the_source(
    vault: Vault, authorizer: ScriptedAuthorizer
) -> None:
    # Исходный кластер увеличен до трёх узлов: новый должен повторить его, а не шаблон.
    scaled = vault.client.patch(
        f"{CLUSTERS}/{vault.cluster_id}", json={"node_pools": [{"name": "default", "count": 3}]}
    )
    assert scaled.status_code == 202
    vault.settle(vault.cluster_id)
    backup_id = vault.completed_backup()

    authorizer.requests.clear()
    response = vault.client.post(
        f"{TENANT}/backups/{backup_id}/restore", json={"target": "new", "name": "lab-02"}
    )
    assert response.status_code == 202, response.text
    restore = response.json()
    # Два решения: над копией и над создаваемым кластером с его ресурсами.
    assert authorizer.actions() == ["backup.restore", "cluster.create"]
    assert authorizer.requests[1].properties["requested"]["vcpu"] == SMALL["vcpu"] + 2
    assert restore["status"] == "pending"
    assert restore["cluster"]["name"] == "lab-02"
    assert restore["cluster"]["node_pools"][0]["count"] == 3

    # Пока новый кластер создаётся, восстановление ждёт.
    assert vault.tick().restores == 0
    vault.settle(restore["cluster_id"])
    vault.tick()
    assert vault.restore_status(restore["id"]) == "in_progress"
    vault.tick()
    assert vault.restore_status(restore["id"]) == "completed"
    assert vault.outbox()[-1] == "restore.completed"
    assert vault.engine.restores[restore["id"]][:2] == (restore["cluster_id"], backup_id)


def test_restore_into_a_new_cluster_obeys_create_permission_and_quota(
    vault: Vault, authorizer: ScriptedAuthorizer
) -> None:
    backup_id = vault.completed_backup()
    url = f"{TENANT}/backups/{backup_id}/restore"
    body = {"target": "new", "name": "lab-02"}

    # Право на восстановление есть, права создавать кластеры нет: отказ целиком.
    authorizer.overrides["cluster.create"] = Decision.DENY
    assert vault.client.post(url, json=body).status_code == 403
    del authorizer.overrides["cluster.create"]
    assert len(vault.client.get(CLUSTERS).json()["items"]) == 1

    # Квоты на второй кластер нет.
    assert vault.client.put(f"{TENANT}/quota", json={"limit": SMALL}).status_code == 200
    denied = vault.client.post(url, json=body)
    assert denied.json()["code"] == "quota_exceeded"
    assert len(vault.client.get(CLUSTERS).json()["items"]) == 1


def test_restore_into_an_existing_cluster(vault: Vault, authorizer: ScriptedAuthorizer) -> None:
    backup_id = vault.completed_backup()
    target = vault.new_cluster("lab-02")
    url = f"{TENANT}/backups/{backup_id}/restore"

    authorizer.overrides["cluster.restore"] = Decision.DENY
    denied = vault.client.post(url, json={"target": "existing", "cluster_id": target})
    assert denied.status_code == 403
    del authorizer.overrides["cluster.restore"]

    missing = vault.client.post(url, json={"target": "existing", "cluster_id": str(uuid.uuid4())})
    assert missing.status_code == 404

    authorizer.requests.clear()
    response = vault.client.post(url, json={"target": "existing", "cluster_id": target})
    assert response.status_code == 202, response.text
    assert authorizer.actions() == ["backup.restore", "cluster.restore"]
    restore_id = response.json()["id"]
    vault.tick()
    vault.tick()
    assert vault.restore_status(restore_id) == "completed"

    # Спящий кластер целью быть не может.
    assert vault.client.post(f"{CLUSTERS}/{target}/sleep").status_code == 202
    vault.settle(target)
    asleep = vault.client.post(url, json={"target": "existing", "cluster_id": target})
    assert asleep.status_code == 409


def test_failed_restore_is_reported(vault: Vault) -> None:
    backup_id = vault.completed_backup()
    target = vault.new_cluster("lab-02")
    restore_id = vault.client.post(
        f"{TENANT}/backups/{backup_id}/restore", json={"target": "existing", "cluster_id": target}
    ).json()["id"]
    vault.tick()
    vault.engine.fail.add(restore_id)
    vault.tick()
    body = vault.client.get(f"{TENANT}/restores/{restore_id}").json()
    assert body["status"] == "failed"
    assert vault.outbox()[-1] == "restore.failed"


def test_restore_request_must_match_its_target(vault: Vault) -> None:
    backup_id = vault.completed_backup()
    url = f"{TENANT}/backups/{backup_id}/restore"
    for body in (
        {"target": "new"},
        {"target": "existing"},
        {"target": "new", "name": "lab-02", "cluster_id": vault.cluster_id},
        {"target": "somewhere", "name": "lab-02"},
    ):
        assert vault.client.post(url, json=body).status_code == 400


# --- Политика ---


def test_policy_is_stored_and_then_applied_in_the_cluster(vault: Vault) -> None:
    url = f"{CLUSTERS}/{vault.cluster_id}/backup-policy"
    assert vault.client.get(url).status_code == 404

    saved = vault.client.put(url, json={"schedule": "0 2 * * *", "retention_days": 7})
    assert saved.status_code == 200, saved.text
    assert saved.json()["applied"] is False
    assert saved.json()["warnings"] == []

    assert vault.tick().policies == 1
    stored = vault.client.get(url).json()
    assert stored["applied"] is True
    assert stored["set_by"] == "alice"
    policy = vault.engine.policies[vault.cluster_id]
    assert (policy.schedule, policy.retention.days) == ("0 2 * * *", 7)

    # Срок хранения из политики действует на новые копии.
    assert vault.backup()["expires_at"] == "2026-11-21T09:00:00Z"


@pytest.mark.parametrize(
    "body",
    [
        {"schedule": "каждую ночь"},
        {"schedule": "0 2 * * * *"},
        {"schedule": "0 2 * * *", "volume_mode": "csi"},
        {"schedule": "0 2 * * *", "verify": {"enabled": True}},
        {"schedule": "0 2 * * *", "backup_before_delete": True},
    ],
)
def test_unsupported_policy_is_rejected(vault: Vault, body: dict[str, Any]) -> None:
    response = vault.client.put(f"{CLUSTERS}/{vault.cluster_id}/backup-policy", json=body)
    assert response.status_code == 422, response.text


def test_policy_warns_when_every_backup_falls_into_sleep(vault: Vault) -> None:
    nights = {
        "timezone": "UTC",
        "windows": [
            {
                "days": ["mon", "tue", "wed", "thu", "fri", "sat", "sun"],
                "from": "20:00",
                "to": "08:00",
            }
        ],
    }
    assert (
        vault.client.put(f"{CLUSTERS}/{vault.cluster_id}/schedule", json=nights).status_code == 200
    )
    url = f"{CLUSTERS}/{vault.cluster_id}/backup-policy"

    at_night = vault.client.put(url, json={"schedule": "0 2 * * *"}).json()
    assert len(at_night["warnings"]) == 1
    assert "после пробуждения" in at_night["warnings"][0]

    at_noon = vault.client.put(url, json={"schedule": "0 12 * * *"}).json()
    assert at_noon["warnings"] == []
    # Хотя бы одна копия в неделю попадает на рабочее время: предупреждения нет.
    mixed = vault.client.put(url, json={"schedule": "0 2,12 * * 1"}).json()
    assert mixed["warnings"] == []


# --- Права ---


def test_backup_operations_ask_the_platform(vault: Vault, authorizer: ScriptedAuthorizer) -> None:
    backup_id = vault.completed_backup()

    authorizer.overrides["backup.read"] = Decision.DENY
    assert vault.client.get(f"{CLUSTERS}/{vault.cluster_id}/backups").status_code == 403
    assert vault.client.get(f"{TENANT}/backups/{backup_id}").status_code == 403
    del authorizer.overrides["backup.read"]

    for action, method, url in (
        ("backup.create", "post", f"{CLUSTERS}/{vault.cluster_id}/backups"),
        ("backup.delete", "delete", f"{TENANT}/backups/{backup_id}"),
        ("backup.configure", "put", f"{CLUSTERS}/{vault.cluster_id}/backup-policy"),
    ):
        authorizer.overrides[action] = Decision.DENY
        response = vault.client.request(method, url, json={"schedule": "0 2 * * *"})
        assert response.status_code == 403, action
        del authorizer.overrides[action]

    # Несуществующая копия и чужой тенант неотличимы.
    unknown = uuid.uuid4()
    assert vault.client.get(f"{TENANT}/backups/{unknown}").status_code == 404
    assert vault.client.delete(f"{TENANT}/backups/{unknown}").status_code == 404
    assert vault.client.get(f"{TENANT}/restores/{unknown}").status_code == 404
