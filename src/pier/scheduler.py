"""Планировщик расписаний (K-13): действия без участия пользователя.

Планировщик только меняет желаемое состояние. С провайдером работает цикл согласования.
Права проверены при настройке, поэтому в момент выполнения запрос решения не делается,
а в аудит записывается настройка и её автор.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy.orm import Session, sessionmaker

from pier import audit, clusters


def expire_clusters(sessions: sessionmaker[Session], now: datetime) -> list[uuid.UUID]:
    """Запросить удаление кластеров с истёкшим сроком жизни."""
    with sessions.begin() as session:
        expired: list[uuid.UUID] = []
        for cluster in clusters.expired(session, now):
            if not clusters.request_delete(cluster, now=now, reason="ttl"):
                continue
            audit.record(
                session,
                tenant=cluster.tenant.external_id,
                subject=audit.SYSTEM_SCHEDULER,
                action="cluster.delete",
                resource_type="cluster",
                resource_id=str(cluster.id),
                decision="not_required",
                outcome="accepted",
                at=now,
                basis={
                    "type": "ttl",
                    "set_by": cluster.ttl_set_by,
                    "set_at": cluster.ttl_set_at.strftime("%Y-%m-%dT%H:%M:%SZ")
                    if cluster.ttl_set_at
                    else None,
                },
            )
            expired.append(cluster.id)
        return expired
