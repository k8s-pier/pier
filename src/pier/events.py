"""События: история кластера для учёта стоимости (K-12) и исходящие события (K-15).

Обе записи делаются в той же транзакции, что и изменение, о котором они сообщают.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from pier.models import Cluster, LifecycleEvent, OutboxEvent
from pier.resources import ResourceVector

# Что продолжает стоить денег у спящего кластера: диски и адреса.
_KEPT_WHILE_SLEEPING = ("disk_gb", "public_ips")


def billable(total: ResourceVector, *, sleeping: bool) -> dict[str, dict[str, int]]:
    """Разделить ресурсы кластера на работающие и остановленные."""
    if not sleeping:
        return {"running": total.as_dict(), "stopped": ResourceVector().as_dict()}
    data = total.as_dict()
    running = {k: (v if k in _KEPT_WHILE_SLEEPING else 0) for k, v in data.items()}
    stopped = {k: (0 if k in _KEPT_WHILE_SLEEPING else v) for k, v in data.items()}
    return {"running": running, "stopped": stopped}


def record_lifecycle(
    session: Session,
    cluster: Cluster,
    event_type: str,
    *,
    at: datetime,
    reason: str | None = None,
    sleeping: bool = False,
) -> LifecycleEvent:
    """Записать момент, когда изменился набор оплачиваемых ресурсов кластера."""
    total = ResourceVector() if event_type == "deleted" else cluster.resource_vector()
    event = LifecycleEvent(
        cluster_id=cluster.id,
        type=event_type,
        at=at,
        resources=billable(total, sleeping=sleeping),
        reason=reason or cluster.desired_reason,
    )
    session.add(event)
    return event


def has_lifecycle(session: Session, cluster_id: uuid.UUID, event_type: str) -> bool:
    return (
        session.scalar(
            select(LifecycleEvent.id)
            .where(LifecycleEvent.cluster_id == cluster_id, LifecycleEvent.type == event_type)
            .limit(1)
        )
        is not None
    )


def list_lifecycle(session: Session, cluster_id: uuid.UUID) -> Sequence[LifecycleEvent]:
    return session.scalars(
        select(LifecycleEvent)
        .where(LifecycleEvent.cluster_id == cluster_id)
        .order_by(LifecycleEvent.seq)
    ).all()


def emit(
    session: Session, *, tenant: str, event_type: str, data: dict[str, Any], at: datetime
) -> OutboxEvent:
    """Поставить событие для платформы в очередь исходящих."""
    event = OutboxEvent(tenant=tenant, type=event_type, payload=data, created_at=at)
    session.add(event)
    return event


def emit_cluster(session: Session, cluster: Cluster, event_type: str, *, at: datetime) -> None:
    emit(
        session,
        tenant=cluster.tenant.external_id,
        event_type=event_type,
        data={"cluster_id": str(cluster.id), "name": cluster.name, "phase": cluster.phase},
        at=at,
    )
