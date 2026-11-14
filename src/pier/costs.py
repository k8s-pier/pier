"""Учёт стоимости (K-12): каталог цен, оценка до создания, отчёт и экономия.

Стоимость считается по событиям жизненного цикла. Период делится на интервалы между
соседними событиями, внутри интервала набор ресурсов не меняется. Для интервала:
сумма по ресурсам «количество × цена за час × часы». Цена берётся из каталога,
действовавшего в этот интервал.

Это оценка по каталогу, а не счёт: ресурсы, созданные изнутри кластера, в неё не входят.
"""

from __future__ import annotations

import itertools
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

from sqlalchemy import select
from sqlalchemy.orm import Session

from pier.events import billable
from pier.models import Cluster, LifecycleEvent, PriceCatalog, PriceItem
from pier.providers import ProviderRegistry
from pier.providers.base import ProviderAdapter
from pier.resources import RESOURCE_FIELDS, ResourceVector

HOURS_PER_MONTH = Decimal(730)
CENT = Decimal("0.01")
ZERO = Decimal(0)

# Позиции каталога, которые относятся к единице квоты. Провайдер может уточнять
# позицию после точки («disk_gb.ssd»): для расчёта берётся часть до точки.
_ALIASES = {"load_balancer": "load_balancers", "public_ip": "public_ips", "cluster": "clusters"}

Prices = Mapping[str, Decimal]


def money(value: Decimal) -> str:
    """Денежное значение строкой с двумя знаками: точность не теряется при передаче."""
    return str(value.quantize(CENT, rounding=ROUND_HALF_UP))


# --- Каталог цен ---


def _unit_of(resource: str) -> str:
    base = resource.split(".", 1)[0]
    return _ALIASES.get(base, base)


def prices_of(catalog: PriceCatalog) -> dict[str, Decimal]:
    """Цена за час по единицам квоты. Несколько позиций одной единицы не складываются:
    берётся первая (например, основной тип диска)."""
    prices: dict[str, Decimal] = {}
    for item in sorted(catalog.items, key=lambda i: i.resource):
        if item.unit == "hour":
            prices.setdefault(_unit_of(item.resource), item.price)
    return prices


def refresh_catalog(session: Session, adapter: ProviderAdapter, now: datetime) -> PriceCatalog:
    """Загрузить цены у адаптера. Новый каталог создаётся, только если цены изменились.

    Старые каталоги не меняются: прошлые периоды считаются по ценам того времени.
    """
    fresh = adapter.get_price_catalog()
    latest = session.scalar(
        select(PriceCatalog)
        .where(PriceCatalog.provider == adapter.name)
        .order_by(PriceCatalog.valid_from.desc())
        .limit(1)
    )
    fresh_items = {i.resource: (i.unit, i.price) for i in fresh.items}
    if latest is not None:
        stored = {i.resource: (i.unit, i.price) for i in latest.items}
        if stored == fresh_items and latest.currency == fresh.currency:
            return latest
    # Первый каталог действует с даты провайдера, следующие с момента загрузки:
    # цена прошлых интервалов задним числом не меняется.
    catalog = PriceCatalog(
        provider=adapter.name,
        currency=fresh.currency,
        valid_from=fresh.valid_from if latest is None else now,
        source=fresh.source,
        items=[PriceItem(resource=i.resource, unit=i.unit, price=i.price) for i in fresh.items],
    )
    session.add(catalog)
    session.flush()
    return catalog


def catalogs_of(session: Session, provider: str) -> list[PriceCatalog]:
    return list(
        session.scalars(
            select(PriceCatalog)
            .where(PriceCatalog.provider == provider)
            .order_by(PriceCatalog.valid_from)
        )
    )


def ensure_catalogs(
    session: Session, providers: ProviderRegistry, provider: str, now: datetime
) -> list[PriceCatalog]:
    """Каталоги провайдера. Если ни одного ещё нет, цены загружаются сразу."""
    catalogs = catalogs_of(session, provider)
    if not catalogs and provider in providers:
        catalogs = [refresh_catalog(session, providers.get(provider), now)]
    return catalogs


def _catalog_at(catalogs: Sequence[PriceCatalog], at: datetime) -> PriceCatalog | None:
    """Каталог, действовавший в момент ``at``. До первого каталога действует первый."""
    current = catalogs[0] if catalogs else None
    for catalog in catalogs:
        if catalog.valid_from <= at:
            current = catalog
    return current


# --- Оценка ---


def per_hour(resources: Mapping[str, int], prices: Prices) -> Decimal:
    return sum(
        (Decimal(resources.get(unit, 0)) * prices.get(unit, ZERO) for unit in RESOURCE_FIELDS), ZERO
    )


@dataclass(frozen=True)
class BreakdownLine:
    resource: str
    quantity: int
    unit_price: Decimal
    per_hour: Decimal


@dataclass(frozen=True)
class Estimate:
    currency: str
    per_hour: Decimal
    per_month: Decimal
    breakdown: list[BreakdownLine]
    catalog: PriceCatalog
    # В месяц с учётом расписания сна, если оно задано.
    per_month_with_schedule: Decimal | None = None


def estimate(
    resources: ResourceVector, catalog: PriceCatalog, *, sleeping_share: Decimal | None = None
) -> Estimate:
    """Оценка стоимости работающего кластера с такими ресурсами.

    ``sleeping_share`` это доля времени, которую кластер спит по расписанию. Во сне
    оплачивается только то, что не останавливается (диски, адреса).
    """
    prices = prices_of(catalog)
    data = resources.as_dict()
    lines = [
        BreakdownLine(
            resource=unit,
            quantity=data[unit],
            unit_price=prices.get(unit, ZERO),
            per_hour=Decimal(data[unit]) * prices.get(unit, ZERO),
        )
        for unit in RESOURCE_FIELDS
        if data[unit] > 0
    ]
    hourly = sum((line.per_hour for line in lines), ZERO)
    with_schedule: Decimal | None = None
    if sleeping_share is not None:
        asleep = per_hour(billable(resources, sleeping=True)["running"], prices)
        with_schedule = (hourly * (1 - sleeping_share) + asleep * sleeping_share) * HOURS_PER_MONTH
    return Estimate(
        currency=catalog.currency,
        per_hour=hourly,
        per_month=hourly * HOURS_PER_MONTH,
        breakdown=lines,
        catalog=catalog,
        per_month_with_schedule=with_schedule,
    )


# --- Отчёт ---


@dataclass
class ClusterCost:
    cluster_id: uuid.UUID
    name: str
    cost: Decimal = ZERO
    hours_running: Decimal = ZERO
    hours_sleeping: Decimal = ZERO
    saved_by_sleep: Decimal = ZERO
    saved_by_schedule: Decimal = ZERO
    saved_by_ttl: Decimal = ZERO

    @property
    def saved(self) -> Decimal:
        return self.saved_by_sleep + self.saved_by_schedule + self.saved_by_ttl


@dataclass
class Report:
    since: datetime
    until: datetime
    currency: str
    clusters: list[ClusterCost] = field(default_factory=list)

    @property
    def total(self) -> Decimal:
        return sum((c.cost for c in self.clusters), ZERO)

    def saved(self, kind: str) -> Decimal:
        return sum((getattr(c, f"saved_by_{kind}") for c in self.clusters), ZERO)


def _hours(start: datetime, end: datetime) -> Decimal:
    return Decimal((end - start).total_seconds()) / Decimal(3600)


def _pieces(
    start: datetime, end: datetime, catalogs: Sequence[PriceCatalog]
) -> list[tuple[datetime, datetime, Prices]]:
    """Разбить интервал по моментам смены каталога цен."""
    cuts = sorted({c.valid_from for c in catalogs if start < c.valid_from < end})
    edges = [start, *cuts, end]
    result: list[tuple[datetime, datetime, Prices]] = []
    for left, right in itertools.pairwise(edges):
        catalog = _catalog_at(catalogs, left)
        result.append((left, right, prices_of(catalog) if catalog else {}))
    return result


def cluster_cost(
    cluster: Cluster,
    events: Sequence[LifecycleEvent],
    catalogs: Sequence[PriceCatalog],
    since: datetime,
    until: datetime,
    *,
    ttl_saving_cap: timedelta,
) -> ClusterCost:
    """Стоимость и экономия одного кластера за период ``[since, until)``."""
    result = ClusterCost(cluster_id=cluster.id, name=cluster.name)
    ordered = sorted(events, key=lambda e: e.seq)
    last_total: dict[str, int] = {}

    for index, event in enumerate(ordered):
        if event.type != "deleted":
            running, stopped = event.resources["running"], event.resources["stopped"]
            last_total = {u: running.get(u, 0) + stopped.get(u, 0) for u in RESOURCE_FIELDS}
        next_at = ordered[index + 1].at if index + 1 < len(ordered) else until
        start, end = max(event.at, since), min(next_at, until)

        if event.type == "deleted":
            # Экономия от срока жизни: сколько стоил бы кластер, если бы его не удалили.
            # Считается от удаления до конца периода, но не дольше предела.
            if event.reason == "ttl":
                end = min(until, event.at + ttl_saving_cap)
                if start < end:
                    for left, right, prices in _pieces(start, end, catalogs):
                        result.saved_by_ttl += per_hour(last_total, prices) * _hours(left, right)
            continue
        if start >= end:
            continue

        sleeping = event.type == "suspended"
        for left, right, prices in _pieces(start, end, catalogs):
            hours = _hours(left, right)
            result.cost += per_hour(event.resources["running"], prices) * hours
            if sleeping:
                result.hours_sleeping += hours
                saved = per_hour(event.resources["stopped"], prices) * hours
                if event.reason == "schedule":
                    result.saved_by_schedule += saved
                else:
                    result.saved_by_sleep += saved
            else:
                result.hours_running += hours
    return result


def tenant_report(
    session: Session,
    providers: ProviderRegistry,
    tenant_id: uuid.UUID | None,
    since: datetime,
    until: datetime,
    *,
    now: datetime,
    ttl_saving_cap: timedelta,
) -> Report:
    """Отчёт по тенанту: стоимость по кластерам и экономия.

    В отчёт попадают и удалённые кластеры, и неудачные создания: их ресурсы
    существовали и стоили денег.
    """
    report = Report(since=since, until=until, currency="RUB")
    if tenant_id is None:
        return report
    clusters = session.scalars(
        select(Cluster)
        .where(Cluster.tenant_id == tenant_id, Cluster.created_at < until)
        .order_by(Cluster.created_at, Cluster.id)
    ).all()
    if not clusters:
        return report
    events_by_cluster: dict[uuid.UUID, list[LifecycleEvent]] = {}
    for event in session.scalars(
        select(LifecycleEvent).where(
            LifecycleEvent.cluster_id.in_([c.id for c in clusters]), LifecycleEvent.at < until
        )
    ):
        events_by_cluster.setdefault(event.cluster_id, []).append(event)

    catalogs: dict[str, list[PriceCatalog]] = {}
    for cluster in clusters:
        events = events_by_cluster.get(cluster.id)
        if not events:
            continue  # кластер не дошёл до создания ресурсов
        if cluster.provider not in catalogs:
            catalogs[cluster.provider] = ensure_catalogs(session, providers, cluster.provider, now)
        line = cluster_cost(
            cluster,
            events,
            catalogs[cluster.provider],
            since,
            until,
            ttl_saving_cap=ttl_saving_cap,
        )
        if line.cost or line.saved or line.hours_running or line.hours_sleeping:
            report.clusters.append(line)
    first = next((c[0] for c in catalogs.values() if c), None)
    if first is not None:
        report.currency = first.currency
    return report
