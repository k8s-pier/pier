"""Планировщик расписаний (K-13): действия без участия пользователя.

Планировщик только меняет желаемое состояние. С провайдером работает цикл согласования.
Права проверены при настройке, поэтому в момент выполнения запрос решения не делается,
а в аудит записывается настройка и её автор.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from pier import audit, clusters, schedules
from pier.models import Cluster, SleepSchedule
from pier.phases import Phase
from pier.providers import ProviderRegistry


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


_STAMP = "%Y-%m-%dT%H:%M:%SZ"
# Фазы, в которых начало окна сна ждёт: операция закончится, и кластер уснёт.
_SLEEP_WAITS = frozenset(
    {Phase.PENDING, Phase.PROVISIONING, Phase.CONFIGURING, Phase.UPDATING, Phase.RESUMING}
)


def apply_sleep_schedules(
    sessions: sessionmaker[Session], providers: ProviderRegistry, now: datetime
) -> list[uuid.UUID]:
    """Усыпить и разбудить кластеры, у которых наступила граница окна сна.

    Возвращает кластеры, желаемое состояние которых изменилось.
    """
    with sessions() as session:
        ids = schedules.active_cluster_ids(session)
    changed: list[uuid.UUID] = []
    for cluster_id in ids:
        # Каждый кластер в своей транзакции: сбой одного не задерживает остальные.
        with sessions.begin() as session:
            if _apply_boundary(session, providers, cluster_id, now):
                changed.append(cluster_id)
    return changed


def _apply_boundary(
    session: Session, providers: ProviderRegistry, cluster_id: uuid.UUID, now: datetime
) -> bool:
    """Обработать последнюю наступившую границу расписания одного кластера.

    Расписание действует только на границах. Граница считается обработанной, когда
    действие выполнено или стало ненужным, и после этого не повторяется: кластер,
    который разбудили вручную внутри окна сна, до следующего начала окна не уснёт.
    Если кластер занят другой операцией, граница ждёт её завершения.
    """
    cluster = session.scalar(
        select(Cluster)
        .where(Cluster.id == cluster_id)
        .with_for_update(of=Cluster)
        .execution_options(populate_existing=True)
    )
    schedule = session.get(SleepSchedule, cluster_id)
    if cluster is None or schedule is None or not schedule.enabled:
        return False
    boundary = schedules.last_transition(
        schedules.parse_windows(schedule.windows),
        schedules.zone(schedule.timezone),
        schedule.checked_until,
        now,
    )
    if boundary is None:
        schedule.checked_until = now
        return False

    phase = Phase(cluster.phase)
    busy = clusters.is_busy(cluster)
    if boundary.kind == "sleep":
        if phase in _SLEEP_WAITS or (phase is Phase.READY and busy):
            return False
        act = phase is Phase.READY
    else:
        by_schedule = cluster.desired_reason == "schedule"
        if by_schedule and (phase is Phase.SUSPENDING or (phase is Phase.SLEEPING and busy)):
            return False
        # Кластер, усыплённый вручную, расписание не будит.
        act = phase is Phase.SLEEPING and by_schedule

    schedule.checked_until = now
    if not act:
        return False
    if boundary.kind == "sleep":
        clusters.request_sleep(providers, cluster, now=now, reason="schedule")
    else:
        clusters.request_wake(cluster, now=now, reason="schedule")
    audit.record(
        session,
        tenant=cluster.tenant.external_id,
        subject=audit.SYSTEM_SCHEDULER,
        action=f"cluster.{boundary.kind}",
        resource_type="cluster",
        resource_id=str(cluster.id),
        decision="not_required",
        outcome="accepted",
        at=now,
        basis={
            "type": "sleep_schedule",
            "set_by": schedule.set_by,
            "set_at": schedule.set_at.strftime(_STAMP),
            "boundary": boundary.at.strftime(_STAMP),
        },
    )
    return True
