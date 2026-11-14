"""Тенанты, квоты и резервы (K-04, K-05).

Занятость тенанта равна сумме резервов в состояниях ``reserved`` и ``committed``.
Проверка и запись резерва выполняются в одной транзакции с блокировкой строки тенанта,
поэтому одновременные запросы не могут вместе превысить квоту.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from pier.errors import QuotaExceeded
from pier.models import Quota, QuotaReservation, Tenant
from pier.resources import RESOURCE_FIELDS, ResourceVector

RESERVED = "reserved"
COMMITTED = "committed"
RELEASED = "released"


@dataclass(frozen=True)
class Usage:
    limit: ResourceVector
    committed: ResourceVector
    reserved: ResourceVector

    @property
    def available(self) -> ResourceVector:
        return (self.limit - self.committed - self.reserved).positive_part()


# --- Тенанты ---


def find_tenant(session: Session, external_id: str) -> Tenant | None:
    return session.scalar(select(Tenant).where(Tenant.external_id == external_id))


def ensure_tenant(session: Session, external_id: str) -> Tenant:
    """Найти запись о тенанте платформы или создать её."""
    tenant = find_tenant(session, external_id)
    if tenant is None:
        tenant = Tenant(external_id=external_id, mode="platform")
        session.add(tenant)
        session.flush()
    return tenant


def lock_tenant(session: Session, tenant_id: uuid.UUID) -> None:
    """Заблокировать строку тенанта до конца транзакции.

    Блокировка ``FOR NO KEY UPDATE``: она не конфликтует с блокировкой, которую берёт
    вставка строки со ссылкой на тенанта, поэтому два одновременных создания кластера
    выстраиваются в очередь, а не блокируют друг друга намертво.
    """
    session.execute(select(Tenant.id).where(Tenant.id == tenant_id).with_for_update(key_share=True))


# --- Квота ---


def set_limit(session: Session, external_id: str, limit: ResourceVector) -> Tenant:
    """Установить квоту. Создаёт запись о тенанте, если её нет.

    Квоту можно опустить ниже текущей занятости: существующие кластеры не трогаются,
    но новые создать нельзя.
    """
    tenant = ensure_tenant(session, external_id)
    lock_tenant(session, tenant.id)
    quota = session.get(Quota, tenant.id)
    if quota is None:
        quota = Quota(tenant_id=tenant.id)
        session.add(quota)
    for name in RESOURCE_FIELDS:
        setattr(quota, name, getattr(limit, name))
    session.flush()
    return tenant


def usage(session: Session, tenant_id: uuid.UUID | None) -> Usage:
    if tenant_id is None:
        return Usage(ResourceVector(), ResourceVector(), ResourceVector())
    quota = session.get(Quota, tenant_id)
    limit = quota.vector() if quota else ResourceVector()
    rows = session.scalars(
        select(QuotaReservation).where(
            QuotaReservation.tenant_id == tenant_id, QuotaReservation.status != RELEASED
        )
    ).all()
    committed = ResourceVector.sum([r.vector() for r in rows if r.status == COMMITTED])
    reserved = ResourceVector.sum([r.vector() for r in rows if r.status == RESERVED])
    return Usage(limit=limit, committed=committed, reserved=reserved)


# --- Резервы ---


def reserve(
    session: Session, tenant_id: uuid.UUID, cluster_id: uuid.UUID, amount: ResourceVector
) -> QuotaReservation | None:
    """Проверить, что ресурсы помещаются в квоту, и забронировать их.

    Блокирует строку тенанта до конца транзакции. Если места нет, поднимает
    ``QuotaExceeded`` со списком ресурсов, которых не хватает.
    """
    if amount.is_zero():
        return None
    lock_tenant(session, tenant_id)
    current = usage(session, tenant_id)
    lacking = amount.exceeding(current.limit - current.committed - current.reserved)
    if lacking:
        resource, requested, available = lacking[0]
        raise QuotaExceeded(
            f"Запрошено {requested} {resource}, свободно {available}",
            violations=[
                {"resource": r, "requested": req, "available": avail} for r, req, avail in lacking
            ],
        )
    reservation = QuotaReservation(
        tenant_id=tenant_id, cluster_id=cluster_id, status=RESERVED, **amount.as_dict()
    )
    session.add(reservation)
    session.flush()
    return reservation


def settle(
    session: Session, tenant_id: uuid.UUID, cluster_id: uuid.UUID, total: ResourceVector
) -> None:
    """Зафиксировать занятость кластера после успешной операции.

    Все активные строки кластера (брони и прежняя занятость) заменяются одной строкой
    ``committed`` с текущим набором ресурсов. Так же оформляется уменьшение кластера.
    """
    lock_tenant(session, tenant_id)
    release(session, cluster_id)
    if not total.is_zero():
        session.add(
            QuotaReservation(
                tenant_id=tenant_id, cluster_id=cluster_id, status=COMMITTED, **total.as_dict()
            )
        )
    session.flush()


def release(session: Session, cluster_id: uuid.UUID) -> None:
    """Освободить всё, что держит кластер. Вызывается после подтверждённого удаления."""
    session.execute(
        update(QuotaReservation)
        .where(QuotaReservation.cluster_id == cluster_id, QuotaReservation.status != RELEASED)
        .values(status=RELEASED)
    )


def held_by_cluster(session: Session, cluster_id: uuid.UUID) -> ResourceVector:
    rows = session.scalars(
        select(QuotaReservation).where(
            QuotaReservation.cluster_id == cluster_id, QuotaReservation.status != RELEASED
        )
    ).all()
    return ResourceVector.sum([r.vector() for r in rows])
