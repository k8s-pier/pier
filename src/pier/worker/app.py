"""Исполнители фоновых задач и планировщик (Celery).

Задачи идемпотентны: очередь гарантирует выполнение хотя бы один раз, но не ровно один.
Каждая задача сначала смотрит на текущее состояние и делает только то, чего не хватает.
"""

from __future__ import annotations

import logging
import uuid
from datetime import timedelta
from functools import lru_cache
from typing import Any

from celery import Celery

from pier import backups, clusters, costs, delivery, scheduler
from pier.config import get_settings
from pier.container import Container, build_container
from pier.reconcile import Reconciler

log = logging.getLogger(__name__)

_settings = get_settings()

celery_app = Celery("pier", broker=_settings.broker_url)
celery_app.conf.update(
    task_ignore_result=True,
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    broker_connection_retry_on_startup=True,
    timezone="UTC",
    beat_schedule={
        "sweep-clusters": {
            "task": "pier.sweep_clusters",
            "schedule": float(_settings.reconcile.sweep_interval_seconds),
        },
        "refresh-prices": {
            "task": "pier.refresh_prices",
            "schedule": float(_settings.costs.refresh_interval_seconds),
        },
        "deliver-events": {
            "task": "pier.deliver_events",
            "schedule": float(_settings.events.deliver_interval_seconds),
        },
        "process-backups": {
            "task": "pier.process_backups",
            "schedule": float(_settings.backups.interval_seconds),
        },
        "tick-schedules": {
            "task": "pier.tick_schedules",
            "schedule": float(_settings.reconcile.schedule_interval_seconds),
        },
    },
)


@lru_cache
def _container() -> Container:
    return build_container(get_settings())


@lru_cache
def _sender() -> delivery.HttpSender:
    return delivery.HttpSender(get_settings().events.timeout_seconds)


@lru_cache
def _reconciler() -> Reconciler:
    container = _container()
    return Reconciler(container.sessions, container.providers, container.settings.reconcile)


@celery_app.task(name="pier.reconcile_cluster", bind=True)
def reconcile_cluster(self: Any, cluster_id: str) -> None:
    """Один шаг цикла согласования для кластера."""
    result = _reconciler().reconcile(uuid.UUID(cluster_id))
    if result.worked and result.requeue:
        self.apply_async(
            args=[cluster_id], countdown=_container().settings.reconcile.requeue_seconds
        )


@celery_app.task(name="pier.sweep_clusters")
def sweep_clusters() -> int:
    """Поставить задачи для кластеров, над которыми есть работа.

    Страхует постановку по событию: если задача потерялась, кластер всё равно будет
    обработан.
    """
    with _container().sessions() as session:
        ids = clusters.ids_needing_work(session)
    for cluster_id in ids:
        reconcile_cluster.delay(str(cluster_id))
    return len(ids)


@celery_app.task(name="pier.refresh_prices")
def refresh_prices() -> int:
    """Обновить каталоги цен у всех включённых адаптеров."""
    container = _container()
    with container.sessions.begin() as session:
        for name in container.providers.names():
            costs.refresh_catalog(session, container.providers.get(name), container.clock())
    return len(container.providers.names())


@celery_app.task(name="pier.tick_schedules")
def tick_schedules() -> int:
    """Проверить сроки жизни, границы окон сна, предупреждения о сроке и квоте."""
    container = _container()
    now = container.clock()
    changed = scheduler.expire_clusters(container.sessions, now)
    changed += scheduler.apply_sleep_schedules(container.sessions, container.providers, now)
    events = container.settings.events
    scheduler.warn_expiring(container.sessions, now, timedelta(hours=events.expiring_lead_hours))
    scheduler.warn_quota(container.sessions, now, events.quota_warning_share)
    for cluster_id in changed:
        reconcile_cluster.delay(str(cluster_id))
    return len(changed)


@celery_app.task(name="pier.deliver_events")
def deliver_events() -> int:
    """Отправить платформе события, срок очередной попытки которых наступил."""
    container = _container()
    result = delivery.deliver_pending(
        container.sessions, container.settings.events, _sender(), container.clock()
    )
    return result.delivered


@celery_app.task(name="pier.process_backups")
def process_backups() -> int:
    """Продвинуть копии и восстановления, которые ждут исполнителя."""
    container = _container()
    progress = backups.advance(container.sessions, container.backups, container.clock())
    return progress.backups + progress.restores + progress.policies
