"""Контекст запроса: кто спрашивает, как проверить права, как записать в аудит.

Порядок обработки запроса: аутентификация, авторизация, проверка данных, предметная
логика, запись в аудит, ответ.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from fastapi import Depends, Request
from sqlalchemy.orm import Session

from pier import audit, clusters, metrics
from pier.auth import Subject
from pier.authz import AccessRequest, Decision
from pier.container import Container
from pier.errors import AuthzUnavailable, Forbidden, NotFound, Unauthenticated


def get_container(request: Request) -> Container:
    container: Container = request.app.state.container
    return container


def get_subject(request: Request, container: Container = Depends(get_container)) -> Subject:
    header = request.headers.get("Authorization", "")
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise Unauthenticated("Нужен заголовок Authorization: Bearer <токен>")
    return container.verifier.verify(token.strip())


@dataclass
class Ctx:
    container: Container
    subject: Subject
    request_id: str

    def now(self) -> datetime:
        return self.container.clock()

    @contextmanager
    def transaction(self) -> Iterator[Session]:
        """Одна транзакция: фиксируется при выходе, откатывается при ошибке."""
        with self.container.sessions.begin() as session:
            yield session

    # --- Права ---

    def authorize(
        self,
        action: str,
        *,
        tenant: str | None,
        resource_id: str,
        properties: dict[str, Any] | None = None,
    ) -> None:
        """Запросить решение. Отказ и недоступность платформы записываются в аудит."""
        request = AccessRequest(
            subject=self.subject,
            action=action,
            resource_id=resource_id,
            tenant=tenant,
            properties=properties or {},
            request_id=self.request_id,
            time=self.now(),
        )
        decision = self.container.authorizer.decide(request)
        metrics.AUTHZ_DECISIONS.labels(decision.value).inc()
        if decision is Decision.ALLOW:
            return
        unavailable = decision is Decision.UNAVAILABLE
        # Отказ пишется отдельной транзакцией: основная будет отменена.
        with self.transaction() as session:
            audit.record(
                session,
                tenant=tenant,
                subject=self.subject.id,
                action=action,
                resource_type=request.resource_type,
                resource_id=resource_id,
                decision=decision.value,
                outcome="rejected",
                at=self.now(),
                detail="платформа недоступна" if unavailable else None,
                request_id=self.request_id,
            )
        if unavailable:
            raise AuthzUnavailable()
        raise Forbidden()

    def authorize_cluster(
        self,
        tenant: str,
        cluster_id: uuid.UUID,
        *actions: str,
        properties: dict[str, Any] | None = None,
    ) -> None:
        """Проверить права на действия над существующим кластером.

        Решение запрашивается и для несуществующего кластера: субъект без прав получает
        403 в обоих случаях и не может выяснить, есть ли кластер в чужом тенанте.
        Обращение к платформе идёт вне транзакции базы данных.
        """
        with self.transaction() as session:
            cluster = clusters.find_cluster(session, tenant, cluster_id)
            described = clusters.describe(cluster) if cluster else None
        for action in actions:
            self.authorize(
                action,
                tenant=tenant,
                resource_id=str(cluster_id),
                properties={**(described or {}), **(properties or {})},
            )
        if described is None:
            raise NotFound("Кластер не найден")

    # --- Аудит ---

    def audit(
        self,
        session: Session,
        action: str,
        *,
        tenant: str | None,
        resource_type: str,
        resource_id: str,
        outcome: str = "accepted",
        detail: str | None = None,
    ) -> None:
        """Записать разрешённое действие в той же транзакции, что и само изменение."""
        audit.record(
            session,
            tenant=tenant,
            subject=self.subject.id,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            decision="allow",
            outcome=outcome,
            at=self.now(),
            detail=detail,
            request_id=self.request_id,
        )


def get_ctx(
    request: Request,
    container: Container = Depends(get_container),
    subject: Subject = Depends(get_subject),
) -> Ctx:
    return Ctx(container=container, subject=subject, request_id=request.state.request_id)
