"""Учёт стоимости: расчёт по событиям, каталог цен, оценка и отчёт через API."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session, sessionmaker

from pier import costs
from pier.models import Cluster, LifecycleEvent, PriceCatalog, PriceItem
from pier.providers.base import PermanentError
from pier.providers.base import PriceItem as AdapterPrice
from pier.providers.fake import FakeAdapter
from pier.reconcile import Reconciler
from tests.conftest import FakeClock

DAY = datetime(2026, 11, 11, tzinfo=UTC)
CAP = timedelta(days=30)


def at(hour: int, day: int = 0) -> datetime:
    return DAY + timedelta(days=day, hours=hour)


def catalog(valid_from: datetime, **prices: str) -> PriceCatalog:
    return PriceCatalog(
        provider="fake",
        currency="RUB",
        valid_from=valid_from,
        source="file",
        items=[PriceItem(resource=k, unit="hour", price=Decimal(v)) for k, v in prices.items()],
    )


def event(
    seq: int,
    kind: str,
    when: datetime,
    running: dict[str, int],
    reason: str = "user",
    **stopped: int,
) -> LifecycleEvent:
    return LifecycleEvent(
        seq=seq,
        type=kind,
        at=when,
        reason=reason,
        resources={"running": running, "stopped": stopped},
    )


PRICES = catalog(at(0, -30), vcpu="1", disk_gb="0.1", load_balancers="2")
CLUSTER = Cluster(id=uuid.uuid4(), name="lab-01")

# Пример из проектирования: создан в 10:00, в 14:00 увеличен, в 20:00 усыплён по расписанию.
HISTORY = [
    event(1, "created", at(10), {"vcpu": 8, "disk_gb": 100, "load_balancers": 1}),
    event(2, "scaled", at(14), {"vcpu": 12, "disk_gb": 140, "load_balancers": 1}),
    event(3, "suspended", at(20), {"disk_gb": 140}, "schedule", vcpu=12, load_balancers=1),
]


def cost(
    events: list[LifecycleEvent],
    since: datetime,
    until: datetime,
    *catalogs: PriceCatalog,
    cap: timedelta = CAP,
) -> costs.ClusterCost:
    return costs.cluster_cost(
        CLUSTER, events, list(catalogs) or [PRICES], since, until, ttl_saving_cap=cap
    )


def test_cost_is_summed_over_intervals_between_events() -> None:
    line = cost(HISTORY, at(0), at(8, day=1))
    # 4 ч × 20 + 6 ч × 28 + 12 ч сна × 14 (остались только диски)
    assert line.cost == Decimal(80 + 168 + 168)
    assert line.hours_running == 10
    assert line.hours_sleeping == 12
    # Экономия: остановленные 12 vCPU и балансировщик, 14 в час.
    assert line.saved_by_schedule == Decimal(168)
    assert line.saved_by_sleep == 0
    assert line.saved == Decimal(168)


def test_period_clips_intervals() -> None:
    line = cost(HISTORY, at(12), at(15))
    assert line.cost == Decimal(2 * 20 + 1 * 28)
    assert line.hours_running == 3
    assert cost(HISTORY, at(0), at(9)).cost == 0  # кластера ещё не было


def test_manual_sleep_is_counted_separately_from_schedule() -> None:
    manual = [*HISTORY[:2], event(3, "suspended", at(20), {"disk_gb": 140}, "user", vcpu=12)]
    line = cost(manual, at(0), at(22))
    assert line.saved_by_sleep == Decimal(24)
    assert line.saved_by_schedule == 0


def test_past_intervals_keep_the_prices_of_their_time() -> None:
    """В 02:00 диски подорожали вдвое: до этого момента считается по старой цене."""
    newer = catalog(at(2, day=1), vcpu="1", disk_gb="0.2", load_balancers="2")
    line = cost(HISTORY, at(20), at(8, day=1), PRICES, newer)
    assert line.cost == Decimal(6 * 14 + 6 * 28)


def test_ttl_saving_is_capped() -> None:
    history = [*HISTORY[:2], event(3, "deleted", at(20), {}, "ttl")]
    line = cost(history, at(0), at(20, day=2))
    assert line.cost == Decimal(80 + 168)
    # После удаления кластер стоил бы 28 в час. Период даёт 48 часов.
    assert line.saved_by_ttl == Decimal(48 * 28)
    assert cost(history, at(0), at(20, day=2), cap=timedelta(hours=5)).saved_by_ttl == Decimal(140)
    # Удаление пользователем экономией не считается.
    by_user = [*HISTORY[:2], event(3, "deleted", at(20), {})]
    assert cost(by_user, at(0), at(20, day=2)).saved == 0


def test_catalog_positions_map_to_quota_units() -> None:
    prices = costs.prices_of(
        catalog(at(0), **{"disk_gb.ssd": "0.02", "disk_gb.hdd": "0.01", "load_balancer": "2"})
    )
    # Уточнение после точки отбрасывается, из нескольких позиций берётся первая по имени.
    assert prices == {"disk_gb": Decimal("0.01"), "load_balancers": Decimal("2")}
    assert costs.money(Decimal("12.345")) == "12.35"


# --- С базой данных и API ---

CLUSTERS = "/api/v1/tenants/team-a/clusters"
# 6 vCPU × 0.90 + 12 ГБ × 0.24 + 150 ГБ × 0.01 + балансировщик 1.50 + адрес 0.25
SMALL_PER_HOUR = Decimal("11.53")


@pytest.mark.db
def test_catalog_is_versioned(
    sessions: sessionmaker[Session], adapter: FakeAdapter, clock: FakeClock
) -> None:
    with sessions.begin() as session:
        first = costs.refresh_catalog(session, adapter, clock())
        assert costs.refresh_catalog(session, adapter, clock()).id == first.id  # цены те же

    original = adapter.get_price_catalog()
    dearer = replace(
        original,
        items=tuple(
            AdapterPrice(i.resource, i.unit, i.price * 2 if i.resource == "vcpu" else i.price)
            for i in original.items
        ),
    )
    adapter.get_price_catalog = lambda: dearer  # type: ignore[method-assign]
    clock.advance(days=1)
    with sessions.begin() as session:
        second = costs.refresh_catalog(session, adapter, clock())
        assert second.id != first.id
        assert second.valid_from == clock()
        stored = costs.catalogs_of(session, "fake")
        assert [costs.prices_of(c)["vcpu"] for c in stored] == [Decimal("0.90"), Decimal("1.80")]


@pytest.mark.db
def test_estimate_before_creation(client: TestClient, template_id: str, authorizer: Any) -> None:
    response = client.post(
        "/api/v1/tenants/team-a/cost-estimates",
        json={"name": "lab-01", "template_id": template_id},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["currency"] == "RUB"
    assert body["per_hour"] == "11.53"
    assert body["per_month"] == "8416.90"
    assert body["per_month_with_schedule"] is None
    assert {"resource": "vcpu", "quantity": 6, "unit_price": "0.90", "per_hour": "5.40"} in body[
        "breakdown"
    ]
    assert body["catalog"]["source"] == "file"
    assert authorizer.actions()[-1] == "cost.read"
    # Оценка ничего не создаёт и не бронирует.
    assert client.get(CLUSTERS).json()["items"] == []

    bigger = client.post(
        "/api/v1/tenants/team-a/cost-estimates",
        json={
            "name": "lab-01",
            "template_id": template_id,
            "node_pools": [{"name": "default", "count": 4}],
        },
    )
    assert Decimal(bigger.json()["per_hour"]) > SMALL_PER_HOUR
    invalid = client.post(
        "/api/v1/tenants/team-a/cost-estimates",
        json={
            "name": "lab-01",
            "template_id": template_id,
            "node_pools": [{"name": "default", "count": 99}],
        },
    )
    assert invalid.status_code == 422


@pytest.mark.db
def test_report_follows_the_cluster_life(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    reconciler: Reconciler,
    clock: FakeClock,
) -> None:
    start = clock()
    cluster = client.post(CLUSTERS, json={"name": "lab-01", "template_id": template_id}).json()
    uid = uuid.UUID(cluster["id"])
    assert cluster["estimated_cost"] == {"amount": "8416.90", "currency": "RUB", "period": "month"}
    reconciler.run_until_settled(uid)

    clock.advance(hours=10)
    client.post(f"{CLUSTERS}/{uid}/sleep")
    reconciler.run_until_settled(uid)
    clock.advance(hours=14)
    client.post(f"{CLUSTERS}/{uid}/wake")
    reconciler.run_until_settled(uid)
    clock.advance(hours=1)

    report = client.get(
        "/api/v1/tenants/team-a/costs",
        params={"from": start.isoformat(), "to": clock().isoformat()},
    ).json()
    sleeping_per_hour = Decimal("1.75")  # диски и адрес
    expected = SMALL_PER_HOUR * 11 + sleeping_per_hour * 14
    assert report["currency"] == "RUB"
    assert Decimal(report["total"]) == expected
    assert report["saved"] == {
        "by_schedule": "0.00",
        "by_manual_sleep": costs.money((SMALL_PER_HOUR - sleeping_per_hour) * 14),
        "by_ttl": "0.00",
    }
    assert report["clusters"] == [
        {
            "id": str(uid),
            "name": "lab-01",
            "cost": costs.money(expected),
            "hours_running": 11.0,
            "hours_sleeping": 14.0,
            "saved": costs.money((SMALL_PER_HOUR - sleeping_per_hour) * 14),
        }
    ]
    assert report["period"]["from"].startswith("2026-11-14T09:00:00")

    # Период по умолчанию: текущий месяц до текущего момента.
    assert Decimal(client.get("/api/v1/tenants/team-a/costs").json()["total"]) == expected
    # Другой тенант и перевёрнутый период.
    assert client.get("/api/v1/tenants/team-b/costs").json()["clusters"] == []
    bad = client.get(
        "/api/v1/tenants/team-a/costs", params={"from": "2026-12-01", "to": "2026-11-01"}
    )
    assert bad.status_code == 400


@pytest.mark.db
def test_failed_creation_is_in_the_report(
    client: TestClient,
    template_id: str,
    tenant_with_quota: str,
    reconciler: Reconciler,
    adapter: FakeAdapter,
    clock: FakeClock,
) -> None:
    """Ресурсы неудачного создания существовали до конца очистки и стоили денег."""
    cluster = client.post(CLUSTERS, json={"name": "lab-01", "template_id": template_id}).json()
    uid = uuid.UUID(cluster["id"])
    reconciler.reconcile(uid)  # начало создания: учёт пошёл
    clock.advance(hours=2)
    adapter.fail_next("apply_cluster", PermanentError("нет ресурсов"))
    reconciler.run_until_settled(uid)
    assert client.get(f"{CLUSTERS}/{uid}").json()["phase"] == "failed"
    clock.advance(hours=5)

    report = client.get("/api/v1/tenants/team-a/costs").json()
    assert Decimal(report["total"]) == SMALL_PER_HOUR * 2
    assert report["clusters"][0]["hours_running"] == 2.0
