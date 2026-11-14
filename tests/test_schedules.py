"""Расписание сна: расчёт границ окон, операции API, срабатывание планировщика."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from pier import scheduler, schedules
from pier.authz import Decision
from pier.container import Container
from pier.errors import ValidationFailed
from pier.models import AuditRecord
from pier.reconcile import Reconciler
from tests.conftest import FakeClock, ScriptedAuthorizer

CLUSTERS = "/api/v1/tenants/team-a/clusters"
EVERY_DAY = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
WORKDAYS = ["mon", "tue", "wed", "thu", "fri"]
# Каждую ночь с 20:00 до 08:00.
NIGHTS: dict[str, Any] = {
    "timezone": "UTC",
    "windows": [{"days": EVERY_DAY, "from": "20:00", "to": "08:00"}],
}
# Пример из описания API: ночи будней и выходные целиком.
OFFICE: list[dict[str, Any]] = [
    {"days": WORKDAYS, "from": "20:00", "to": "08:00"},
    {"days": ["sat", "sun"], "from": "00:00", "to": "24:00"},
]


def at(day: int, hour: int, minute: int = 0, month: int = 11) -> datetime:
    return datetime(2026, month, day, hour, minute, tzinfo=UTC)


# --- Расчёт границ (без базы) ---


def test_overlapping_windows_merge_into_one_sleep() -> None:
    windows = schedules.parse_windows(OFFICE)
    # 2026-11-09 понедельник. Неделя с понедельника 00:00 до следующего понедельника.
    found = schedules.transitions(windows, UTC, at(9, 0), at(16, 0))
    assert [(t.at, t.kind) for t in found] == [
        (at(9, 20), "sleep"),
        (at(10, 8), "wake"),
        (at(10, 20), "sleep"),
        (at(11, 8), "wake"),
        (at(11, 20), "sleep"),
        (at(12, 8), "wake"),
        (at(12, 20), "sleep"),
        (at(13, 8), "wake"),
        # Ночь пятницы сливается с выходными: одна граница до конца воскресенья.
        (at(13, 20), "sleep"),
        (at(16, 0), "wake"),
    ]


def test_boundaries_follow_the_schedule_timezone() -> None:
    windows = schedules.parse_windows(NIGHTS["windows"])
    found = schedules.transitions(windows, ZoneInfo("Europe/Moscow"), at(14, 9), at(15, 9))
    assert [(t.at, t.kind) for t in found] == [(at(14, 17), "sleep"), (at(15, 5), "wake")]


def test_clock_change_shortens_the_night() -> None:
    # В ночь на 2026-03-29 в Берлине часы переводят на час вперёд.
    windows = schedules.parse_windows(NIGHTS["windows"])
    found = schedules.transitions(
        windows, ZoneInfo("Europe/Berlin"), at(28, 12, month=3), at(29, 12, month=3)
    )
    assert [(t.at, t.kind) for t in found] == [
        (at(28, 19, month=3), "sleep"),  # 20:00 по зимнему времени
        (at(29, 6, month=3), "wake"),  # 08:00 по летнему: ночь длилась 11 часов
    ]


def test_last_and_next_transition() -> None:
    windows = schedules.parse_windows(NIGHTS["windows"])
    last = schedules.last_transition(windows, UTC, at(1, 0), at(14, 9))
    assert last == schedules.Transition(at(14, 8), "wake")
    assert schedules.last_transition(windows, UTC, at(14, 8), at(14, 9)) is None
    assert schedules.next_transition(windows, UTC, at(14, 9)) == schedules.Transition(
        at(14, 20), "sleep"
    )


def test_sleeping_share() -> None:
    assert schedules.sleeping_share(schedules.parse_windows(NIGHTS["windows"])) == Decimal("0.5")
    # Четыре ночи по 12 часов и сон с вечера пятницы до конца воскресенья (52 часа).
    assert schedules.sleeping_share(schedules.parse_windows(OFFICE)) == Decimal(100) / Decimal(168)


@pytest.mark.parametrize(
    ("timezone", "windows"),
    [
        ("Mars/Olympus", NIGHTS["windows"]),
        ("UTC", []),
        ("UTC", [{"days": ["mon"], "from": "24:00", "to": "08:00"}]),
        ("UTC", [{"days": ["mon"], "from": "20:00", "to": "25:00"}]),
        ("UTC", [{"days": ["someday"], "from": "20:00", "to": "08:00"}]),
        # Кластер, который спит всю неделю, никогда не проснётся.
        ("UTC", [{"days": EVERY_DAY, "from": "00:00", "to": "24:00"}]),
        ("UTC", [{"days": EVERY_DAY, "from": "09:00", "to": "09:00"}]),
    ],
)
def test_invalid_schedule_is_rejected(timezone: str, windows: list[dict[str, Any]]) -> None:
    with pytest.raises(ValidationFailed):
        schedules.validate(timezone, windows)


# --- API и планировщик ---


class Night:
    """Готовый кластер и короткие команды: запрос API, срабатывание планировщика."""

    def __init__(
        self,
        client: TestClient,
        container: Container,
        reconciler: Reconciler,
        clock: FakeClock,
        template_id: str,
    ) -> None:
        self.client = client
        self.container = container
        self.reconciler = reconciler
        self.clock = clock
        response = client.post(CLUSTERS, json={"name": "lab-01", "template_id": template_id})
        assert response.status_code == 202, response.text
        self.id = str(response.json()["id"])
        self.settle()
        assert self.phase() == "ready"

    @property
    def url(self) -> str:
        return f"{CLUSTERS}/{self.id}"

    def settle(self) -> None:
        self.reconciler.run_until_settled(uuid.UUID(self.id))

    def phase(self) -> str:
        return str(self.client.get(self.url).json()["phase"])

    def put(self, body: dict[str, Any] = NIGHTS) -> dict[str, Any]:
        response = self.client.put(f"{self.url}/schedule", json=body)
        assert response.status_code == 200, response.text
        data: dict[str, Any] = response.json()
        return data

    def go(self, moment: datetime) -> None:
        self.clock.now = moment

    def tick(self) -> bool:
        """Срабатывание планировщика. True, если состояние кластера изменено."""
        changed = scheduler.apply_sleep_schedules(
            self.container.sessions, self.container.providers, self.clock()
        )
        self.settle()
        return uuid.UUID(self.id) in changed

    def post(self, action: str) -> None:
        response = self.client.post(f"{self.url}/{action}")
        assert response.status_code == 202, response.text
        self.settle()

    def scheduler_audit(self) -> list[AuditRecord]:
        with self.container.sessions() as session:
            return list(
                session.scalars(
                    select(AuditRecord)
                    .where(AuditRecord.subject == "system:scheduler")
                    .order_by(AuditRecord.seq)
                )
            )


@pytest.fixture
def night(
    client: TestClient,
    container: Container,
    reconciler: Reconciler,
    clock: FakeClock,
    template_id: str,
    tenant_with_quota: str,
) -> Night:
    # Часы тестов стоят на субботе 2026-11-14 09:00 UTC.
    return Night(client, container, reconciler, clock, template_id)


@pytest.mark.db
def test_cluster_sleeps_and_wakes_on_window_boundaries(night: Night) -> None:
    schedule = night.put()
    assert schedule["next"] == {"at": "2026-11-14T20:00:00Z", "action": "sleep"}
    assert schedule["set_by"] == "alice"
    assert not night.tick()

    night.go(at(14, 20, 1))
    assert night.tick()
    assert night.phase() == "sleeping"
    assert not night.tick()  # повтор безопасен

    night.go(at(15, 8, 0))
    assert night.tick()
    assert night.phase() == "ready"

    events = night.client.get(f"{night.url}/events").json()["items"]
    assert [(e["type"], e["reason"]) for e in events][-2:] == [
        ("suspended", "schedule"),
        ("resumed", "schedule"),
    ]
    asleep, awake = night.scheduler_audit()
    assert (asleep.action, awake.action) == ("cluster.sleep", "cluster.wake")
    assert asleep.decision == "not_required"
    assert asleep.basis == {
        "type": "sleep_schedule",
        "set_by": "alice",
        "set_at": "2026-11-14T09:00:00Z",
        "boundary": "2026-11-14T20:00:00Z",
    }


@pytest.mark.db
def test_manual_wake_inside_window_holds_until_next_window(night: Night) -> None:
    night.put()
    night.go(at(14, 20, 1))
    assert night.tick()

    night.go(at(14, 22))
    night.post("wake")
    night.go(at(14, 23))
    assert not night.tick()
    night.go(at(15, 8, 1))
    assert not night.tick()  # конец окна: кластер уже работает
    assert night.phase() == "ready"

    night.go(at(15, 20, 1))
    assert night.tick()
    assert night.phase() == "sleeping"


@pytest.mark.db
def test_schedule_does_not_wake_a_manually_suspended_cluster(night: Night) -> None:
    night.put()
    night.go(at(14, 15))
    night.post("sleep")

    night.go(at(14, 20, 1))
    assert not night.tick()
    night.go(at(15, 8, 1))
    assert not night.tick()
    assert night.phase() == "sleeping"
    assert night.scheduler_audit() == []


@pytest.mark.db
def test_schedule_set_inside_a_window_waits_for_the_next_start(night: Night) -> None:
    night.go(at(14, 21))
    assert night.put()["next"] == {"at": "2026-11-15T08:00:00Z", "action": "wake"}
    assert not night.tick()
    night.go(at(15, 8, 1))
    assert not night.tick()
    assert night.phase() == "ready"
    night.go(at(15, 20))
    assert night.tick()


@pytest.mark.db
def test_boundary_waits_for_a_running_operation(night: Night) -> None:
    night.put()
    night.go(at(14, 19, 59))
    scaled = night.client.patch(night.url, json={"node_pools": [{"name": "default", "count": 3}]})
    assert scaled.status_code == 202, scaled.text

    night.go(at(14, 20, 1))
    changed = scheduler.apply_sleep_schedules(
        night.container.sessions, night.container.providers, night.clock()
    )
    assert changed == []  # кластер обновляется: граница ждёт
    assert night.phase() == "updating"

    night.settle()
    night.go(at(14, 20, 2))
    assert night.tick()
    assert night.phase() == "sleeping"


@pytest.mark.db
def test_after_downtime_only_the_last_boundary_counts(night: Night) -> None:
    night.put()
    # Планировщик не работал трое суток и вернулся днём: последняя граница это конец окна.
    night.go(at(17, 12))
    assert not night.tick()
    assert night.phase() == "ready"
    # Вернулся ночью: последняя граница это начало окна.
    night.go(at(20, 23))
    assert night.tick()
    assert night.phase() == "sleeping"


@pytest.mark.db
def test_disabled_or_removed_schedule_does_nothing(night: Night) -> None:
    assert night.put({**NIGHTS, "enabled": False})["next"] is None
    night.go(at(14, 20, 1))
    assert not night.tick()

    night.put()
    assert night.client.delete(f"{night.url}/schedule").status_code == 204
    assert night.client.get(f"{night.url}/schedule").status_code == 404
    assert night.client.delete(f"{night.url}/schedule").status_code == 204
    night.go(at(15, 20, 1))
    assert not night.tick()
    assert night.phase() == "ready"


@pytest.mark.db
def test_schedule_api_checks_input_and_permission(
    night: Night, authorizer: ScriptedAuthorizer
) -> None:
    url = f"{night.url}/schedule"
    assert night.client.get(url).status_code == 404

    for body in (
        {"timezone": "Mars/Olympus", "windows": NIGHTS["windows"]},
        {"timezone": "UTC", "windows": [{"days": EVERY_DAY, "from": "00:00", "to": "24:00"}]},
    ):
        response = night.client.put(url, json=body)
        assert response.status_code == 422, response.text
    # Нарушение формата запроса отклоняется раньше, чем проверка по смыслу.
    for body in (
        {"timezone": "UTC", "windows": [{"days": ["mon"], "from": "8:00", "to": "09:00"}]},
        {"timezone": "UTC", "windows": []},
    ):
        assert night.client.put(url, json=body).status_code == 400

    authorizer.overrides["cluster.schedule"] = Decision.DENY
    assert night.client.put(url, json=NIGHTS).status_code == 403
    assert night.client.delete(url).status_code == 403
    del authorizer.overrides["cluster.schedule"]

    night.put({"timezone": "Europe/Moscow", "windows": OFFICE})
    stored = night.client.get(url).json()
    assert stored["timezone"] == "Europe/Moscow"
    assert stored["windows"] == OFFICE
    # Суббота, идут выходные: ближайшая граница это полночь понедельника по Москве.
    assert stored["next"] == {"at": "2026-11-15T21:00:00Z", "action": "wake"}
    assert authorizer.actions()[-1] == "cluster.read"

    night.client.delete(night.url)
    night.settle()
    assert night.client.put(url, json=NIGHTS).status_code == 409


@pytest.mark.db
def test_schedule_at_creation_needs_schedule_permission(
    client: TestClient,
    container: Container,
    template_id: str,
    tenant_with_quota: str,
    authorizer: ScriptedAuthorizer,
) -> None:
    body = {"name": "lab-01", "template_id": template_id, "sleep_schedule": NIGHTS}
    authorizer.overrides["cluster.schedule"] = Decision.DENY
    assert client.post(CLUSTERS, json=body).status_code == 403
    assert client.get(CLUSTERS).json()["items"] == []
    del authorizer.overrides["cluster.schedule"]

    invalid = {**body, "sleep_schedule": {**NIGHTS, "timezone": "Mars/Olympus"}}
    assert client.post(CLUSTERS, json=invalid).status_code == 422

    created = client.post(CLUSTERS, json=body)
    assert created.status_code == 202, created.text
    schedule = client.get(f"{CLUSTERS}/{created.json()['id']}/schedule").json()
    assert schedule["windows"] == NIGHTS["windows"]
    assert schedule["enabled"] is True


@pytest.mark.db
def test_estimate_accounts_for_the_schedule(client: TestClient, template_id: str) -> None:
    response = client.post(
        "/api/v1/tenants/team-a/cost-estimates",
        json={"name": "lab-01", "template_id": template_id, "sleep_schedule": NIGHTS},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    # Половину времени кластер спит: платить нужно только за диски и адреса.
    kept = sum(
        Decimal(line["per_hour"])
        for line in body["breakdown"]
        if line["resource"] in ("disk_gb", "public_ips")
    )
    expected = (Decimal(body["per_hour"]) + kept) / 2 * 730
    assert abs(Decimal(body["per_month_with_schedule"]) - expected) < Decimal(8)
    assert Decimal(body["per_month_with_schedule"]) < Decimal(body["per_month"])
