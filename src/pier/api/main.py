"""Сервер API (K-01): сборка приложения, служебные операции, ошибки."""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import func, select, text
from starlette.exceptions import HTTPException as StarletteHTTPException

from pier import metrics
from pier.api.routers import backups, catalog, clusters
from pier.api.schemas import Problem
from pier.config import get_settings
from pier.container import Container, build_container
from pier.errors import ERROR_TYPE_BASE, InvalidRequest, ProblemError
from pier.models import Cluster
from pier.phases import Phase

log = logging.getLogger(__name__)

PROBLEM_JSON = "application/problem+json"

DESCRIPTION = """
Сервис создания Kubernetes-кластеров для платформ разработки.

Каждый запрос содержит заголовок `Authorization: Bearer <токен>`. Права на каждое
действие сервис запрашивает у платформы. Операции, которые меняют кластер, отвечают
`202 Accepted`: результат узнаётся повторным чтением ресурса. Ошибки возвращаются в
формате Problem Details (RFC 9457).
"""


def _problem(error: ProblemError, request: Request) -> JSONResponse:
    request_id = getattr(request.state, "request_id", None)
    headers = {"WWW-Authenticate": "Bearer"} if error.status == 401 else None
    return JSONResponse(
        error.to_dict(request_id),
        status_code=error.status,
        media_type=PROBLEM_JSON,
        headers=headers,
    )


def create_app(container: Container) -> FastAPI:
    app = FastAPI(
        title="Pier",
        version="0.1.0",
        description=DESCRIPTION,
        responses={
            401: {"model": Problem},
            403: {"model": Problem},
            404: {"model": Problem},
            409: {"model": Problem},
            422: {"model": Problem},
            503: {"model": Problem},
        },
    )
    app.state.container = container

    @app.middleware("http")
    async def request_context(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        """Идентификатор запроса и показатели. Тот же идентификатор пишется в аудит."""
        incoming = request.headers.get("X-Request-ID", "")
        request.state.request_id = incoming[:64] if incoming.strip() else str(uuid.uuid4())
        started = time.perf_counter()
        response = await call_next(request)
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        metrics.HTTP_REQUESTS.labels(request.method, path, str(response.status_code)).inc()
        metrics.HTTP_DURATION.labels(request.method, path).observe(time.perf_counter() - started)
        response.headers["X-Request-ID"] = request.state.request_id
        return response

    @app.exception_handler(ProblemError)
    async def on_problem(request: Request, exc: ProblemError) -> JSONResponse:
        return _problem(exc, request)

    @app.exception_handler(RequestValidationError)
    async def on_invalid(request: Request, exc: RequestValidationError) -> JSONResponse:
        violations = [
            {"field": ".".join(str(p) for p in e["loc"]), "message": e["msg"]} for e in exc.errors()
        ]
        return _problem(InvalidRequest("Запрос не прошёл проверку", violations=violations), request)

    @app.exception_handler(StarletteHTTPException)
    async def on_http(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        body: dict[str, Any] = {
            "type": ERROR_TYPE_BASE + "http",
            "title": str(exc.detail),
            "status": exc.status_code,
            "code": "not_found" if exc.status_code == 404 else "invalid_request",
            "request_id": getattr(request.state, "request_id", None),
        }
        return JSONResponse(body, status_code=exc.status_code, media_type=PROBLEM_JSON)

    @app.exception_handler(Exception)
    async def on_crash(request: Request, exc: Exception) -> JSONResponse:
        log.exception("необработанная ошибка", exc_info=exc)
        return _problem(ProblemError(), request)

    # --- Служебные операции: без токена, доступ ограничивается сетью ---

    @app.get("/healthz", tags=["Служебные"], summary="Процесс жив")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz", tags=["Служебные"], summary="Процесс готов принимать запросы")
    def readyz() -> Response:
        try:
            with container.sessions() as session:
                session.execute(text("SELECT 1"))
        except Exception:
            log.warning("нет связи с базой данных", exc_info=True)
            return JSONResponse({"status": "unavailable"}, status_code=503)
        return JSONResponse({"status": "ok"})

    @app.get("/metrics", tags=["Служебные"], summary="Показатели в формате Prometheus")
    def metrics_endpoint() -> Response:
        _refresh_cluster_gauges(container)
        return Response(generate_latest(metrics.REGISTRY), media_type=CONTENT_TYPE_LATEST)

    app.include_router(catalog.router)
    app.include_router(clusters.router)
    app.include_router(backups.router)
    return app


def _refresh_cluster_gauges(container: Container) -> None:
    """Число кластеров по фазам и число зависших считаются при чтении показателей."""
    limits = container.settings.reconcile
    longest = max(
        limits.provisioning_timeout_seconds,
        limits.configuring_timeout_seconds,
        limits.updating_timeout_seconds,
        limits.suspending_timeout_seconds,
        limits.resuming_timeout_seconds,
    )
    try:
        with container.sessions() as session:
            counts = dict(
                session.execute(select(Cluster.phase, func.count()).group_by(Cluster.phase)).all()
            )
            stuck = session.scalar(
                select(func.count())
                .select_from(Cluster)
                .where(
                    Cluster.phase.in_([Phase.DELETING, Phase.CLEANING_UP]),
                    Cluster.phase_since < container.clock() - timedelta(seconds=longest),
                )
            )
    except Exception:
        log.warning("показатели кластеров не обновлены", exc_info=True)
        return
    for phase in Phase:
        metrics.CLUSTERS_BY_PHASE.labels(phase.value).set(counts.get(phase.value, 0))
    metrics.CLUSTERS_STUCK.set(stuck or 0)


def create_app_from_env() -> FastAPI:
    """Точка входа для uvicorn: ``uvicorn pier.api.main:create_app_from_env --factory``."""
    settings = get_settings()
    logging.basicConfig(level=settings.log_level)
    return create_app(build_container(settings))
