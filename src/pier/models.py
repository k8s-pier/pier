"""Таблицы базы данных.

Таблицы собраны в одном файле, но у каждой есть модуль-владелец: остальной код
обращается к данным через функции этого модуля, а не напрямую.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    ForeignKey,
    Identity,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from pier.db import Base, utcnow
from pier.phases import DesiredState, Phase
from pier.resources import ResourceVector


def _uuid() -> uuid.UUID:
    return uuid.uuid4()


class Sequenced:
    """Порядковый номер записи: устойчивый порядок, когда время записей совпадает."""

    seq: Mapped[int] = mapped_column(BigInteger, Identity(), unique=True)


class ResourceColumns:
    """Шесть единиц квоты столбцами."""

    vcpu: Mapped[int] = mapped_column(Integer, default=0)
    ram_gb: Mapped[int] = mapped_column(Integer, default=0)
    disk_gb: Mapped[int] = mapped_column(Integer, default=0)
    load_balancers: Mapped[int] = mapped_column(Integer, default=0)
    public_ips: Mapped[int] = mapped_column(Integer, default=0)
    clusters: Mapped[int] = mapped_column(Integer, default=0)

    def vector(self) -> ResourceVector:
        return ResourceVector(
            vcpu=self.vcpu,
            ram_gb=self.ram_gb,
            disk_gb=self.disk_gb,
            load_balancers=self.load_balancers,
            public_ips=self.public_ips,
            clusters=self.clusters,
        )


# --- K-04. Тенанты ---


class Tenant(Base):
    __tablename__ = "tenants"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    external_id: Mapped[str] = mapped_column(String(255), unique=True)
    mode: Mapped[str] = mapped_column(String(16), default="platform")
    group_claim: Mapped[str | None] = mapped_column(String(255))
    display_name: Mapped[str | None] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(default=utcnow)


# --- K-05. Квоты и резервы ---


class Quota(ResourceColumns, Base):
    __tablename__ = "quotas"

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tenants.id", ondelete="CASCADE"), primary_key=True
    )
    updated_at: Mapped[datetime] = mapped_column(default=utcnow, onupdate=utcnow)
    # Когда платформу предупредили, что квота почти исчерпана. Пусто: занято меньше порога.
    warned_at: Mapped[datetime | None]


class QuotaReservation(ResourceColumns, Base):
    __tablename__ = "quota_reservations"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    cluster_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("clusters.id"))
    status: Mapped[str] = mapped_column(String(16))  # reserved | committed | released
    created_at: Mapped[datetime] = mapped_column(default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(default=utcnow, onupdate=utcnow)

    __table_args__ = (
        Index(
            "ix_quota_reservations_active",
            "tenant_id",
            postgresql_where=text("status <> 'released'"),
        ),
        Index("ix_quota_reservations_cluster_id", "cluster_id"),
    )


# --- K-10. Шаблоны ---


class Template(Base):
    __tablename__ = "templates"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    name: Mapped[str] = mapped_column(String(63), unique=True)
    description: Mapped[str | None] = mapped_column(Text)
    provider: Mapped[str] = mapped_column(String(32))
    k8s_version: Mapped[str] = mapped_column(String(32))
    defaults: Mapped[dict[str, Any]]
    limits: Mapped[dict[str, Any]]
    addons: Mapped[list[Any]] = mapped_column(default=list)
    active: Mapped[bool] = mapped_column(default=True)
    created_at: Mapped[datetime] = mapped_column(default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(default=utcnow, onupdate=utcnow)


# --- K-06. Кластеры ---


class Cluster(Base):
    __tablename__ = "clusters"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    template_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("templates.id"))
    name: Mapped[str] = mapped_column(String(63))
    provider: Mapped[str] = mapped_column(String(32))

    # Желаемое состояние: пишут сервер API и планировщик расписаний.
    k8s_version: Mapped[str] = mapped_column(String(32))
    control_plane: Mapped[dict[str, Any]]
    zone: Mapped[str] = mapped_column(String(63))
    public_api: Mapped[bool] = mapped_column(default=False)
    resources: Mapped[dict[str, Any]]
    desired_state: Mapped[str] = mapped_column(String(16), default=DesiredState.RUNNING)
    # Кто вызвал последнюю смену желаемого состояния: user | ttl | schedule.
    desired_reason: Mapped[str] = mapped_column(String(16), default="user")
    generation: Mapped[int] = mapped_column(Integer, default=1)
    ttl_expires_at: Mapped[datetime | None]
    ttl_set_by: Mapped[str | None] = mapped_column(String(255))
    ttl_set_at: Mapped[datetime | None]
    # Когда платформе отправлено предупреждение о скором удалении. Сбрасывается при смене срока.
    ttl_warned_at: Mapped[datetime | None]

    # Фактическое состояние: пишет цикл согласования.
    observed_generation: Mapped[int] = mapped_column(Integer, default=0)
    phase: Mapped[str] = mapped_column(String(16), default=Phase.PENDING)
    phase_since: Mapped[datetime] = mapped_column(default=utcnow)
    last_error: Mapped[str | None] = mapped_column(Text)
    # Фаза, в которой операция не удалась. По ней работает повтор из фазы «ошибка».
    error_phase: Mapped[str | None] = mapped_column(String(16))
    api_endpoint: Mapped[str | None] = mapped_column(String(255))

    # Служебные.
    lease_until: Mapped[datetime | None]
    kubeconfig_issued_at: Mapped[datetime | None]
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(default=utcnow, onupdate=utcnow)

    node_pools: Mapped[list[NodePool]] = relationship(
        back_populates="cluster",
        cascade="all, delete-orphan",
        order_by="NodePool.name",
        lazy="selectin",
    )
    tenant: Mapped[Tenant] = relationship(lazy="joined", innerjoin=True)

    __table_args__ = (
        # Имя уникально в тенанте среди кластеров, которые ещё существуют.
        Index(
            "uq_clusters_tenant_name_alive",
            "tenant_id",
            "name",
            unique=True,
            postgresql_where=text("phase NOT IN ('deleted', 'failed')"),
        ),
        Index("ix_clusters_tenant_created", "tenant_id", "created_at", "id"),
        Index("ix_clusters_phase", "phase"),
    )

    def resource_vector(self) -> ResourceVector:
        return ResourceVector.from_mapping(self.resources)


class NodePool(Base):
    __tablename__ = "node_pools"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    cluster_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("clusters.id", ondelete="CASCADE"))
    name: Mapped[str] = mapped_column(String(63))
    flavor: Mapped[str] = mapped_column(String(63))
    disk_gb: Mapped[int] = mapped_column(Integer)
    desired_count: Mapped[int] = mapped_column(Integer)
    ready_count: Mapped[int] = mapped_column(Integer, default=0)

    cluster: Mapped[Cluster] = relationship(back_populates="node_pools")

    __table_args__ = (Index("uq_node_pools_cluster_name", "cluster_id", "name", unique=True),)


# --- K-13. Расписание сна ---


class SleepSchedule(Base):
    """Окна сна кластера в местном времени. Разбор и границы в ``pier.schedules``."""

    __tablename__ = "sleep_schedules"

    cluster_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("clusters.id", ondelete="CASCADE"), primary_key=True
    )
    timezone: Mapped[str] = mapped_column(String(64))
    windows: Mapped[list[Any]]
    enabled: Mapped[bool] = mapped_column(default=True)
    # Кто и когда настроил: основание в аудите действий по расписанию.
    set_by: Mapped[str] = mapped_column(String(255))
    set_at: Mapped[datetime]
    # До какого момента границы уже обработаны планировщиком.
    checked_until: Mapped[datetime]


# --- K-11. Резервные копии ---


class BackupPolicy(Base):
    __tablename__ = "backup_policies"

    cluster_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("clusters.id", ondelete="CASCADE"), primary_key=True
    )
    schedule: Mapped[str] = mapped_column(String(64))  # cron, время в UTC
    retention_days: Mapped[int] = mapped_column(Integer)
    volume_mode: Mapped[str] = mapped_column(String(16), default="none")  # none|csi|files
    verify_enabled: Mapped[bool] = mapped_column(default=False)
    backup_before_delete: Mapped[bool] = mapped_column(default=False)
    set_by: Mapped[str] = mapped_column(String(255))
    set_at: Mapped[datetime]
    # Когда расписание задано в кластере. Пусто: ещё не задано.
    applied_at: Mapped[datetime | None]


class Backup(Base):
    """Копия объектов кластера. Имя копии у исполнителя совпадает с ``id``."""

    __tablename__ = "backups"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    cluster_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("clusters.id"))
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    origin: Mapped[str] = mapped_column(String(16))  # manual|schedule|pre_delete
    # pending|in_progress|completed|partially_failed|failed|deleting|deleted
    status: Mapped[str] = mapped_column(String(20))
    # Описание кластера на момент копии: по нему создаётся новый при восстановлении.
    cluster_snapshot: Mapped[dict[str, Any]]
    includes_volumes: Mapped[bool] = mapped_column(default=False)
    expires_at: Mapped[datetime]
    error: Mapped[str | None] = mapped_column(Text)
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(default=utcnow)
    started_at: Mapped[datetime | None]
    finished_at: Mapped[datetime | None]

    __table_args__ = (Index("ix_backups_cluster_created", "cluster_id", "created_at"),)


class Restore(Base):
    __tablename__ = "restores"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    backup_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("backups.id"))
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    target_cluster_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("clusters.id"))
    target: Mapped[str] = mapped_column(String(16))  # new|existing
    status: Mapped[str] = mapped_column(String(16))  # pending|in_progress|completed|failed
    error: Mapped[str | None] = mapped_column(Text)
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(default=utcnow)
    started_at: Mapped[datetime | None]
    finished_at: Mapped[datetime | None]


# --- K-12. Учёт стоимости ---


class LifecycleEvent(Sequenced, Base):
    __tablename__ = "lifecycle_events"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    cluster_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("clusters.id"))
    type: Mapped[str] = mapped_column(String(16))  # created|scaled|suspended|resumed|deleted
    at: Mapped[datetime] = mapped_column(default=utcnow)
    resources: Mapped[dict[str, Any]]
    reason: Mapped[str] = mapped_column(String(16), default="user")

    __table_args__ = (Index("ix_lifecycle_events_cluster_at", "cluster_id", "at"),)


class PriceCatalog(Base):
    """Цены провайдера с даты начала действия. При смене цен создаётся новый каталог."""

    __tablename__ = "price_catalogs"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    provider: Mapped[str] = mapped_column(String(32))
    currency: Mapped[str] = mapped_column(String(3))
    valid_from: Mapped[datetime]
    source: Mapped[str] = mapped_column(String(16))  # billing_api | file
    created_at: Mapped[datetime] = mapped_column(default=utcnow)

    items: Mapped[list[PriceItem]] = relationship(cascade="all, delete-orphan", lazy="selectin")

    __table_args__ = (Index("ix_price_catalogs_provider_valid_from", "provider", "valid_from"),)


class PriceItem(Base):
    __tablename__ = "price_items"

    catalog_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("price_catalogs.id", ondelete="CASCADE"), primary_key=True
    )
    resource: Mapped[str] = mapped_column(String(63), primary_key=True)
    unit: Mapped[str] = mapped_column(String(16))
    price: Mapped[Decimal] = mapped_column(Numeric(18, 6))


# --- K-14. Аудит ---


class AuditRecord(Sequenced, Base):
    """Журнал действий. Только пополняется.

    Тенант записан внешним идентификатором, а не ссылкой: отказ нужно записать и для
    тенанта, записи о котором в сервисе ещё нет.
    """

    __tablename__ = "audit_records"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    tenant: Mapped[str | None] = mapped_column(String(255))
    at: Mapped[datetime] = mapped_column(default=utcnow)
    subject: Mapped[str] = mapped_column(String(255))
    action: Mapped[str] = mapped_column(String(63))
    resource_type: Mapped[str] = mapped_column(String(32))
    resource_id: Mapped[str] = mapped_column(String(255))
    decision: Mapped[str] = mapped_column(String(16))  # allow|deny|unavailable|not_required
    outcome: Mapped[str] = mapped_column(String(16))  # accepted|rejected|succeeded|failed
    basis: Mapped[dict[str, Any] | None]
    detail: Mapped[str | None] = mapped_column(Text)
    request_id: Mapped[str | None] = mapped_column(String(64))

    __table_args__ = (Index("ix_audit_records_tenant_seq", "tenant", "seq"),)


# --- K-15. События ---


class OutboxEvent(Sequenced, Base):
    __tablename__ = "outbox_events"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=_uuid)
    tenant: Mapped[str] = mapped_column(String(255))
    type: Mapped[str] = mapped_column(String(63))
    payload: Mapped[dict[str, Any]]
    created_at: Mapped[datetime] = mapped_column(default=utcnow)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    next_attempt_at: Mapped[datetime | None]
    delivered_at: Mapped[datetime | None]
    # Доставка прекращена: событие не удалось отправить за отведённое время.
    failed_at: Mapped[datetime | None]
    last_error: Mapped[str | None] = mapped_column(Text)

    __table_args__ = (
        Index(
            "ix_outbox_events_pending",
            "created_at",
            postgresql_where=text("delivered_at IS NULL AND failed_at IS NULL"),
        ),
    )
