"""Ошибки API в формате Problem Details (RFC 9457)."""

from __future__ import annotations

from typing import Any

ERROR_TYPE_BASE = "https://k8s-pier.github.io/errors/"


class ProblemError(Exception):
    """Ошибка, которая превращается в ответ ``application/problem+json``."""

    status: int = 500
    code: str = "internal_error"
    title: str = "Внутренняя ошибка"

    def __init__(self, detail: str | None = None, **extra: Any) -> None:
        super().__init__(detail or self.title)
        self.detail = detail
        self.extra = extra

    def to_dict(self, request_id: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {
            "type": ERROR_TYPE_BASE + self.code.replace("_", "-"),
            "title": self.title,
            "status": self.status,
            "code": self.code,
        }
        if self.detail:
            body["detail"] = self.detail
        if request_id:
            body["request_id"] = request_id
        body.update(self.extra)
        return body


class InvalidRequest(ProblemError):
    status = 400
    code = "invalid_request"
    title = "Запрос не разобран"


class Unauthenticated(ProblemError):
    status = 401
    code = "unauthenticated"
    title = "Требуется действительный токен"


class Forbidden(ProblemError):
    status = 403
    code = "forbidden"
    title = "Действие запрещено"


class NotFound(ProblemError):
    status = 404
    code = "not_found"
    title = "Ресурс не найден"


class QuotaExceeded(ProblemError):
    status = 409
    code = "quota_exceeded"
    title = "Квота превышена"


class NameConflict(ProblemError):
    status = 409
    code = "name_conflict"
    title = "Имя уже занято"


class ClusterBusy(ProblemError):
    status = 409
    code = "cluster_busy"
    title = "Кластер занят"


class InvalidState(ProblemError):
    status = 409
    code = "invalid_state"
    title = "Действие недопустимо в текущей фазе"


class AlreadyIssued(ProblemError):
    status = 409
    code = "already_issued"
    title = "kubeconfig уже выдавался"


class ValidationFailed(ProblemError):
    status = 422
    code = "validation_failed"
    title = "Параметры не соответствуют шаблону или возможностям провайдера"


class AuthzUnavailable(ProblemError):
    status = 503
    code = "authz_unavailable"
    title = "Платформа не ответила на запрос решения"


class ProviderUnavailable(ProblemError):
    status = 503
    code = "provider_unavailable"
    title = "Провайдер временно недоступен"
