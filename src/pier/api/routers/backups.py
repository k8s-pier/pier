"""Резервные копии: политика, копии, восстановление."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field, model_validator
from sqlalchemy.orm import Session

from pier import backups, clusters, schedules
from pier.api.context import Ctx, get_ctx
from pier.api.schemas import ClusterOut, Strict
from pier.errors import NotFound
from pier.models import Backup, BackupPolicy, Restore
from pier.templates import NAME_PATTERN

router = APIRouter(prefix="/api/v1/tenants/{tenant}", tags=["Резервные копии"])


# --- Форматы ---


class VerifyIn(Strict):
    enabled: bool = False
    schedule: str | None = None


class BackupPolicyIn(Strict):
    # Пять полей cron, время в UTC.
    schedule: str = Field(examples=["0 2 * * *"])
    retention_days: int = Field(default=backups.DEFAULT_RETENTION_DAYS, ge=1, le=365)
    volume_mode: Literal["none", "csi", "files"] = "none"
    verify: VerifyIn = Field(default_factory=VerifyIn)
    backup_before_delete: bool = False


class BackupPolicyOut(BaseModel):
    schedule: str
    retention_days: int
    volume_mode: str
    verify: VerifyIn
    backup_before_delete: bool
    set_by: str
    set_at: datetime
    # Расписание уже задано в кластере.
    applied: bool
    warnings: list[str] = Field(default_factory=list)

    @classmethod
    def of(cls, policy: BackupPolicy, warnings: list[str]) -> BackupPolicyOut:
        return cls(
            schedule=policy.schedule,
            retention_days=policy.retention_days,
            volume_mode=policy.volume_mode,
            verify=VerifyIn(enabled=policy.verify_enabled),
            backup_before_delete=policy.backup_before_delete,
            set_by=policy.set_by,
            set_at=policy.set_at,
            applied=policy.applied_at is not None,
            warnings=warnings,
        )


class BackupOut(BaseModel):
    id: uuid.UUID
    cluster_id: uuid.UUID
    origin: str
    status: str
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    expires_at: datetime
    includes_volumes: bool
    error: str | None
    created_by: str

    @classmethod
    def of(cls, backup: Backup) -> BackupOut:
        return cls(
            id=backup.id,
            cluster_id=backup.cluster_id,
            origin=backup.origin,
            status=backup.status,
            created_at=backup.created_at,
            started_at=backup.started_at,
            finished_at=backup.finished_at,
            expires_at=backup.expires_at,
            includes_volumes=backup.includes_volumes,
            error=backup.error,
            created_by=backup.created_by,
        )


class BackupList(BaseModel):
    items: list[BackupOut]


class RestoreIn(Strict):
    target: Literal["new", "existing"]
    # Имя нового кластера (target: new).
    name: str | None = Field(default=None, pattern=NAME_PATTERN)
    # Целевой кластер (target: existing).
    cluster_id: uuid.UUID | None = None

    @model_validator(mode="after")
    def _fields_match_target(self) -> RestoreIn:
        if self.target == "new" and (self.name is None or self.cluster_id is not None):
            raise ValueError("для target: new нужно поле name и не нужно cluster_id")
        if self.target == "existing" and (self.cluster_id is None or self.name is not None):
            raise ValueError("для target: existing нужно поле cluster_id и не нужно name")
        return self


class RestoreOut(BaseModel):
    id: uuid.UUID
    backup_id: uuid.UUID
    target: str
    cluster_id: uuid.UUID
    status: str
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    error: str | None
    created_by: str
    # Новый кластер, созданный для восстановления (target: new).
    cluster: ClusterOut | None = None

    @classmethod
    def of(cls, restore: Restore, cluster: ClusterOut | None = None) -> RestoreOut:
        return cls(
            id=restore.id,
            backup_id=restore.backup_id,
            target=restore.target,
            cluster_id=restore.target_cluster_id,
            status=restore.status,
            created_at=restore.created_at,
            started_at=restore.started_at,
            finished_at=restore.finished_at,
            error=restore.error,
            created_by=restore.created_by,
            cluster=cluster,
        )


# --- Политика ---


@router.get("/clusters/{cluster_id}/backup-policy", summary="Политика бэкапа")
def get_policy(tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> BackupPolicyOut:
    ctx.authorize_cluster(tenant, cluster_id, "backup.read")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id)
        policy = backups.find_policy(session, cluster.id)
        if policy is None:
            raise NotFound("У кластера нет политики бэкапа")
        return BackupPolicyOut.of(policy, _warnings(session, policy, ctx.now()))


def _warnings(session: Session, policy: BackupPolicy, now: datetime) -> list[str]:
    warning = backups.sleep_conflict(
        policy.schedule, schedules.find(session, policy.cluster_id), now
    )
    return [warning] if warning else []


@router.put(
    "/clusters/{cluster_id}/backup-policy",
    summary="Задать политику бэкапа",
    description=(
        "Расписание копий в формате cron, время в UTC. Если все копии по расписанию "
        "приходятся на окна сна кластера, в ответе есть предупреждение."
    ),
)
def put_policy(
    tenant: str, cluster_id: uuid.UUID, body: BackupPolicyIn, ctx: Ctx = Depends(get_ctx)
) -> BackupPolicyOut:
    ctx.authorize_cluster(tenant, cluster_id, "backup.configure")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id, lock=True)
        policy = backups.set_policy(
            session,
            cluster,
            schedule=body.schedule,
            retention_days=body.retention_days,
            volume_mode=body.volume_mode,
            verify_enabled=body.verify.enabled,
            backup_before_delete=body.backup_before_delete,
            subject=ctx.subject.id,
            now=ctx.now(),
        )
        ctx.audit(
            session,
            "backup.configure",
            tenant=tenant,
            resource_type="cluster",
            resource_id=str(cluster.id),
        )
        return BackupPolicyOut.of(policy, _warnings(session, policy, ctx.now()))


# --- Копии ---


@router.get("/clusters/{cluster_id}/backups", summary="Список копий кластера")
def list_backups(tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> BackupList:
    ctx.authorize_cluster(tenant, cluster_id, "backup.read")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id)
        return BackupList(
            items=[BackupOut.of(b) for b in backups.list_backups(session, cluster.id)]
        )


@router.post("/clusters/{cluster_id}/backups", status_code=202, summary="Сделать копию сейчас")
def create_backup(tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> BackupOut:
    ctx.authorize_cluster(tenant, cluster_id, "backup.create")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id, lock=True)
        backup = backups.request_backup(session, cluster, subject=ctx.subject.id, now=ctx.now())
        ctx.audit(
            session,
            "backup.create",
            tenant=tenant,
            resource_type="backup",
            resource_id=str(backup.id),
        )
        return BackupOut.of(backup)


def _authorize_backup(ctx: Ctx, tenant: str, backup_id: uuid.UUID, action: str) -> None:
    """Решение запрашивается и для несуществующей копии: её наличие в чужом тенанте
    выяснить нельзя."""
    with ctx.transaction() as session:
        backup = backups.find_backup(session, tenant, backup_id)
        properties = (
            {"cluster_id": str(backup.cluster_id), "origin": backup.origin}
            if backup and backup.status != "deleted"
            else None
        )
    ctx.authorize(action, tenant=tenant, resource_id=str(backup_id), properties=properties)
    if properties is None:
        raise NotFound("Копия не найдена")


def _backup_cluster_id(ctx: Ctx, tenant: str, backup_id: uuid.UUID) -> uuid.UUID | None:
    with ctx.transaction() as session:
        backup = backups.find_backup(session, tenant, backup_id)
        return backup.cluster_id if backup and backup.status != "deleted" else None


@router.get("/backups/{backup_id}", summary="Копия")
def get_backup(tenant: str, backup_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> BackupOut:
    # backup.read проверяется над кластером, с которого снята копия.
    cluster_id = _backup_cluster_id(ctx, tenant, backup_id)
    ctx.authorize(
        "backup.read",
        tenant=tenant,
        resource_id=str(cluster_id) if cluster_id else str(backup_id),
    )
    with ctx.transaction() as session:
        return BackupOut.of(backups.get_backup(session, tenant, backup_id))


@router.delete("/backups/{backup_id}", status_code=202, summary="Удалить копию")
def delete_backup(tenant: str, backup_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> BackupOut:
    _authorize_backup(ctx, tenant, backup_id, "backup.delete")
    with ctx.transaction() as session:
        backup = backups.get_backup(session, tenant, backup_id, lock=True)
        if backups.request_delete(backup):
            ctx.audit(
                session,
                "backup.delete",
                tenant=tenant,
                resource_type="backup",
                resource_id=str(backup.id),
            )
        return BackupOut.of(backup)


# --- Восстановление ---


@router.post(
    "/backups/{backup_id}/restore",
    status_code=202,
    summary="Восстановить в новый или существующий кластер",
    description=(
        "Проверяются два права: backup.restore над копией и действие над целью. Для "
        "нового кластера это cluster.create с его ресурсами, для существующего "
        "cluster.restore над целевым кластером."
    ),
)
def restore_backup(
    tenant: str, backup_id: uuid.UUID, body: RestoreIn, ctx: Ctx = Depends(get_ctx)
) -> RestoreOut:
    _authorize_backup(ctx, tenant, backup_id, "backup.restore")

    if body.target == "existing":
        assert body.cluster_id is not None  # noqa: S101  проверено схемой
        # Чужой или несуществующий кластер даёт 404, как и для остальных операций.
        ctx.authorize_cluster(tenant, body.cluster_id, "cluster.restore")
        with ctx.transaction() as session:
            backup = backups.get_backup(session, tenant, backup_id, lock=True)
            target = clusters.get_cluster(session, tenant, body.cluster_id, lock=True)
            restore = backups.request_restore_existing(
                session, backup, target, subject=ctx.subject.id, now=ctx.now()
            )
            _audit_restore(ctx, session, tenant, backup, restore.target_cluster_id)
            return RestoreOut.of(restore)

    assert body.name is not None  # noqa: S101  проверено схемой
    with ctx.transaction() as session:
        backup = backups.get_backup(session, tenant, backup_id)
        plan = backups.plan_new_cluster(session, ctx.container.providers, backup, body.name)
    # Создание кластера при восстановлении проверяется так же, как обычное создание:
    # иначе восстановление обходило бы правило платформы о том, кто создаёт кластеры.
    ctx.authorize(
        "cluster.create",
        tenant=tenant,
        resource_id="new",
        properties={
            "name": body.name,
            "provider": plan.draft.template.provider,
            "requested": plan.draft.resources.as_dict(),
            "restore_from": str(backup_id),
        },
    )
    with ctx.transaction() as session:
        backup = backups.get_backup(session, tenant, backup_id, lock=True)
        restore = backups.request_restore_new(
            session, backup, plan, subject=ctx.subject.id, now=ctx.now()
        )
        cluster = clusters.get_cluster(session, tenant, restore.target_cluster_id)
        ctx.audit(
            session,
            "cluster.create",
            tenant=tenant,
            resource_type="cluster",
            resource_id=str(cluster.id),
            detail=f"восстановление из копии {backup.id}",
        )
        _audit_restore(ctx, session, tenant, backup, cluster.id)
    ctx.container.queue.reconcile(cluster.id)
    return RestoreOut.of(restore, ctx.present_one(cluster))


def _audit_restore(
    ctx: Ctx, session: Session, tenant: str, backup: Backup, target: uuid.UUID
) -> None:
    ctx.audit(
        session,
        "backup.restore",
        tenant=tenant,
        resource_type="backup",
        resource_id=str(backup.id),
        detail=f"в кластер {target}",
    )


@router.get("/restores/{restore_id}", summary="Состояние восстановления")
def get_restore(tenant: str, restore_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> RestoreOut:
    with ctx.transaction() as session:
        try:
            found = backups.get_restore(session, tenant, restore_id)
            cluster_id: uuid.UUID | None = found.target_cluster_id
        except NotFound:
            cluster_id = None
    ctx.authorize(
        "backup.read",
        tenant=tenant,
        resource_id=str(cluster_id) if cluster_id else str(restore_id),
    )
    with ctx.transaction() as session:
        return RestoreOut.of(backups.get_restore(session, tenant, restore_id))
