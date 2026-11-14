"""Авторизация (K-03): сервис спрашивает решение и подчиняется ответу.

Сервис знает список действий. Кому какие действия разрешены, знает платформа.
Разрешением считается только явный положительный ответ: всё остальное это отказ.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from fnmatch import fnmatchcase
from typing import Any, Protocol

import httpx

from pier.auth import Subject
from pier.config import AuthzSettings

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Action:
    name: str
    resource_type: str
    description: str


# Имена действий стабильны: новые добавляются, существующие не переименовываются.
ACTIONS: tuple[Action, ...] = (
    Action("cluster.list", "tenant", "Видеть список кластеров тенанта"),
    Action("cluster.read", "cluster", "Видеть кластер, его историю и расписание"),
    Action("cluster.create", "cluster", "Создать кластер"),
    Action("cluster.scale", "cluster", "Изменить число узлов"),
    Action("cluster.upgrade", "cluster", "Обновить версию Kubernetes"),
    Action("cluster.sleep", "cluster", "Усыпить вручную"),
    Action("cluster.wake", "cluster", "Разбудить вручную"),
    Action("cluster.schedule", "cluster", "Задать срок жизни и расписание сна"),
    Action("cluster.delete", "cluster", "Удалить кластер"),
    Action("cluster.access", "cluster", "Получить kubeconfig"),
    Action("cluster.restore", "cluster", "Восстановить объекты из копии в этот кластер"),
    Action("backup.read", "cluster", "Видеть политику, копии и восстановления"),
    Action("backup.configure", "cluster", "Задать политику бэкапа"),
    Action("backup.create", "cluster", "Сделать копию вручную"),
    Action("backup.delete", "backup", "Удалить копию"),
    Action("backup.restore", "backup", "Восстановить из копии"),
    Action("quota.read", "tenant", "Видеть квоту и занятость"),
    Action("quota.set", "tenant", "Установить квоту"),
    Action("cost.read", "tenant", "Видеть оценку и отчёт о стоимости"),
    Action("audit.read", "tenant", "Видеть журнал действий"),
    Action("template.read", "template", "Видеть шаблоны"),
    Action("template.manage", "template", "Вести шаблоны"),
    Action("tenant.manage", "tenant", "Вести встроенные тенанты"),
)
ACTION_NAMES: frozenset[str] = frozenset(a.name for a in ACTIONS)
_RESOURCE_TYPE: dict[str, str] = {a.name: a.resource_type for a in ACTIONS}


class Decision(StrEnum):
    ALLOW = "allow"
    DENY = "deny"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True)
class AccessRequest:
    """Вопрос «можно ли субъекту выполнить действие над ресурсом»."""

    subject: Subject
    action: str
    resource_id: str
    # Тенант, в границах которого выполняется действие. У шаблонов тенанта нет.
    tenant: str | None
    properties: dict[str, Any] = field(default_factory=dict)
    request_id: str | None = None
    time: datetime | None = None

    @property
    def resource_type(self) -> str:
        return _RESOURCE_TYPE[self.action]

    def to_authzen(self, *, forward_token: bool = False) -> dict[str, Any]:
        """Тело запроса решения в формате, основанном на OpenID AuthZEN."""
        resource_properties = dict(self.properties)
        if self.tenant is not None:
            resource_properties["tenant"] = self.tenant
        context: dict[str, Any] = {}
        if self.request_id:
            context["request_id"] = self.request_id
        if self.time:
            context["time"] = self.time.strftime("%Y-%m-%dT%H:%M:%SZ")
        if forward_token:
            context["token"] = self.subject.token
        return {
            "subject": {
                "type": "user",
                "id": self.subject.id,
                "properties": {
                    "groups": list(self.subject.groups),
                    "roles": list(self.subject.roles),
                },
            },
            "action": {"name": self.action},
            "resource": {
                "type": self.resource_type,
                "id": self.resource_id,
                "properties": resource_properties,
            },
            "context": context,
        }


class Authorizer(Protocol):
    def decide(self, request: AccessRequest) -> Decision: ...


class PdpAuthorizer:
    """Запрос решения у точки принятия решений платформы.

    Время ожидания ограничено, делается заданное число повторных попыток. Решения не
    запоминаются: каждый запрос спрашивает платформу заново.
    """

    def __init__(self, settings: AuthzSettings, client: httpx.Client | None = None) -> None:
        if not settings.pdp_url:
            raise RuntimeError("Не задан адрес точки принятия решений: PIER_AUTHZ__PDP_URL")
        self._url = settings.pdp_url
        self._settings = settings
        self._client = client or httpx.Client(timeout=settings.timeout_seconds)

    def decide(self, request: AccessRequest) -> Decision:
        headers = {}
        if self._settings.pdp_token:
            headers["Authorization"] = f"Bearer {self._settings.pdp_token}"
        if request.request_id:
            headers["X-Request-ID"] = request.request_id
        body = request.to_authzen(forward_token=self._settings.forward_token)

        for attempt in range(self._settings.retries + 1):
            try:
                response = self._client.post(self._url, json=body, headers=headers)
            except httpx.HTTPError as exc:
                log.warning("запрос решения не удался (попытка %s): %s", attempt + 1, exc)
                continue
            if response.status_code >= 500:
                log.warning("точка принятия решений ответила %s", response.status_code)
                continue
            return self._interpret(response)
        return Decision.UNAVAILABLE

    @staticmethod
    def _interpret(response: httpx.Response) -> Decision:
        """Разрешение это только код 200 и ``"decision": true``. Лишние поля не читаются."""
        if response.status_code != 200:
            return Decision.DENY
        try:
            payload = response.json()
        except ValueError:
            return Decision.DENY
        if isinstance(payload, dict) and payload.get("decision") is True:
            return Decision.ALLOW
        return Decision.DENY


class RolesAuthorizer:
    """Упрощённый режим для платформ без точки принятия решений.

    Роли берутся из токена, соответствие «роль -> действия» задано настройками.
    Принадлежность тенанту проверяется по списку тенантов из токена.
    """

    def __init__(self, settings: AuthzSettings) -> None:
        self._roles = settings.roles

    def decide(self, request: AccessRequest) -> Decision:
        if request.tenant is not None and request.tenant not in request.subject.tenants:
            return Decision.DENY
        for role in request.subject.roles:
            for pattern in self._roles.get(role, ()):
                if fnmatchcase(request.action, pattern):
                    return Decision.ALLOW
        return Decision.DENY


def build_authorizer(settings: AuthzSettings) -> Authorizer:
    if settings.mode == "roles":
        return RolesAuthorizer(settings)
    return PdpAuthorizer(settings)
