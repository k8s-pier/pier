"""Сборка зависимостей процесса: настройки, база, проверка токена, права, адаптеры."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from sqlalchemy.orm import Session, sessionmaker

from pier.auth import TokenVerifier, build_verifier
from pier.authz import Authorizer, build_authorizer
from pier.backups import BackupEngine, FakeBackupEngine, build_engine
from pier.config import Settings
from pier.db import make_engine, make_session_factory, utcnow
from pier.providers import ProviderRegistry, build_registry

log = logging.getLogger(__name__)


class TaskQueue(Protocol):
    """Постановка фоновых задач."""

    def reconcile(self, cluster_id: uuid.UUID) -> None: ...


class NullQueue:
    """Ничего не ставит. Кластер подберёт периодический обход."""

    def reconcile(self, cluster_id: uuid.UUID) -> None:
        return None


class CeleryQueue:
    """Очередь Celery.

    Сбой постановки не считается ошибкой запроса: изменение уже записано в базу, а
    периодический обход найдёт кластер и поставит задачу сам.
    """

    def reconcile(self, cluster_id: uuid.UUID) -> None:
        from pier.worker.app import celery_app

        try:
            celery_app.send_task("pier.reconcile_cluster", args=[str(cluster_id)])
        except Exception:
            log.exception("не удалось поставить задачу для кластера %s", cluster_id)


@dataclass
class Container:
    settings: Settings
    sessions: sessionmaker[Session]
    verifier: TokenVerifier
    authorizer: Authorizer
    providers: ProviderRegistry
    queue: TaskQueue
    clock: Callable[[], datetime] = utcnow
    backups: BackupEngine = field(default_factory=FakeBackupEngine)


def build_container(settings: Settings) -> Container:
    return Container(
        settings=settings,
        sessions=make_session_factory(make_engine(settings.database_url)),
        verifier=build_verifier(settings.auth),
        authorizer=build_authorizer(settings.authz),
        providers=build_registry(settings.providers, settings.capi),
        queue=CeleryQueue(),
        backups=build_engine(settings.backups.engine),
    )
