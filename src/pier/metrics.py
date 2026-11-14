"""Показатели работы сервиса в формате Prometheus (K-16)."""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

REGISTRY = CollectorRegistry()

HTTP_REQUESTS = Counter(
    "pier_http_requests_total",
    "Число HTTP-запросов",
    ["method", "route", "status"],
    registry=REGISTRY,
)
HTTP_DURATION = Histogram(
    "pier_http_request_duration_seconds",
    "Длительность HTTP-запросов",
    ["method", "route"],
    registry=REGISTRY,
)
AUTHZ_DECISIONS = Counter(
    "pier_authz_decisions_total",
    "Решения о правах",
    ["decision"],
    registry=REGISTRY,
)
RECONCILE_RUNS = Counter(
    "pier_reconcile_runs_total",
    "Проходы цикла согласования",
    ["result"],
    registry=REGISTRY,
)
PHASE_TRANSITIONS = Counter(
    "pier_cluster_phase_transitions_total",
    "Переходы кластеров между фазами",
    ["phase"],
    registry=REGISTRY,
)
PROVIDER_ERRORS = Counter(
    "pier_provider_errors_total",
    "Ошибки адаптеров провайдеров",
    ["provider", "kind"],
    registry=REGISTRY,
)
EVENTS_DELIVERED = Counter(
    "pier_events_delivery_attempts_total",
    "Попытки доставки событий платформе",
    ["result"],
    registry=REGISTRY,
)
CLUSTERS_BY_PHASE = Gauge(
    "pier_clusters",
    "Число кластеров по фазам",
    ["phase"],
    registry=REGISTRY,
)
CLUSTERS_STUCK = Gauge(
    "pier_clusters_stuck",
    "Кластеры, которые находятся в переходной фазе дольше предельного времени",
    registry=REGISTRY,
)
