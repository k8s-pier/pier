"""Доставка событий платформе: подпись, повторы, отказ от доставки."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from dataclasses import dataclass, field
from datetime import timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from pier import delivery, events
from pier.config import EventSettings
from pier.models import OutboxEvent
from tests.conftest import FakeClock

SECRET = "whsec_" + base64.b64encode(b"0123456789abcdef0123456789abcdef").decode()
URL = "http://platform.test/events"


@dataclass
class Call:
    url: str
    headers: dict[str, str]
    body: bytes


@dataclass
class Receiver:
    """Приёмник платформы под управлением теста."""

    status: int = 204
    down: bool = False
    calls: list[Call] = field(default_factory=list)

    def __call__(self, url: str, headers: dict[str, str], body: bytes) -> int:
        self.calls.append(Call(url, headers, body))
        if self.down:
            raise ConnectionError("приёмник недоступен")
        return self.status


@pytest.fixture
def settings() -> EventSettings:
    return EventSettings(webhook_url=URL, webhook_secret=SECRET)


def emit(
    sessions: sessionmaker[Session], clock: FakeClock, event_type: str = "cluster.ready"
) -> None:
    with sessions.begin() as session:
        events.emit(
            session,
            tenant="team-a",
            event_type=event_type,
            data={"cluster_id": "c-1", "name": "lab-01", "phase": "ready"},
            at=clock(),
        )


def stored(sessions: sessionmaker[Session]) -> list[OutboxEvent]:
    with sessions() as session:
        return list(session.scalars(select(OutboxEvent).order_by(OutboxEvent.seq)))


# --- Подпись (без базы) ---


def test_signature_follows_standard_webhooks() -> None:
    body = b'{"type":"cluster.ready"}'
    signature = delivery.sign(SECRET, "msg-1", 1763110800, body)
    digest = hmac.new(
        b"0123456789abcdef0123456789abcdef", b"msg-1.1763110800." + body, hashlib.sha256
    ).digest()
    assert signature == "v1," + base64.b64encode(digest).decode()


def test_receiver_side_verification(clock: FakeClock) -> None:
    body = b'{"type":"cluster.ready"}'
    timestamp = int(clock().timestamp())
    headers = {
        "Webhook-Id": "msg-1",
        "Webhook-Timestamp": str(timestamp),
        # Несколько подписей через пробел: во время смены секрета подходит любая.
        "Webhook-Signature": "v1,bm90LWl0 " + delivery.sign(SECRET, "msg-1", timestamp, body),
    }
    delivery.verify(SECRET, headers, body, now=clock())

    with pytest.raises(delivery.SignatureError, match="не совпала"):
        delivery.verify(SECRET, headers, body + b" ", now=clock())
    with pytest.raises(delivery.SignatureError, match="не совпала"):
        delivery.verify("whsec_" + base64.b64encode(b"x" * 32).decode(), headers, body, now=clock())
    # Перехваченное событие нельзя отправить повторно спустя время.
    with pytest.raises(delivery.SignatureError, match="время"):
        delivery.verify(SECRET, headers, body, now=clock() + timedelta(minutes=6))
    with pytest.raises(delivery.SignatureError, match="заголовков"):
        delivery.verify(SECRET, {}, body, now=clock())


def test_retry_delay_grows_and_stops_growing(settings: EventSettings) -> None:
    delays = [delivery.retry_delay(settings, n).total_seconds() for n in range(1, 9)]
    assert delays == [5, 300, 1800, 7200, 18000, 36000, 36000, 36000]


# --- Доставка ---


@pytest.mark.db
def test_event_is_delivered_once_with_a_valid_signature(
    sessions: sessionmaker[Session], clock: FakeClock, settings: EventSettings
) -> None:
    emit(sessions, clock)
    receiver = Receiver()
    clock.advance(seconds=3)
    result = delivery.deliver_pending(sessions, settings, receiver, clock())
    assert (result.delivered, result.retried, result.abandoned) == (1, 0, 0)

    (call,) = receiver.calls
    assert call.url == URL
    delivery.verify(SECRET, call.headers, call.body, now=clock())
    (event,) = stored(sessions)
    assert json.loads(call.body) == {
        "id": str(event.id),
        "type": "cluster.ready",
        "timestamp": "2026-11-14T09:00:00Z",
        "tenant": "team-a",
        "data": {"cluster_id": "c-1", "name": "lab-01", "phase": "ready"},
    }
    assert call.headers["webhook-id"] == str(event.id)
    assert event.delivered_at == clock()

    delivery.deliver_pending(sessions, settings, receiver, clock())
    assert len(receiver.calls) == 1  # доставленное не отправляется снова


@pytest.mark.db
def test_delivery_survives_receiver_downtime(
    sessions: sessionmaker[Session], clock: FakeClock, settings: EventSettings
) -> None:
    emit(sessions, clock)
    receiver = Receiver(down=True)
    assert delivery.deliver_pending(sessions, settings, receiver, clock()).retried == 1
    (event,) = stored(sessions)
    assert event.attempts == 1
    assert event.next_attempt_at == clock() + timedelta(seconds=5)
    assert event.last_error is not None
    assert "недоступен" in event.last_error

    # До срока следующей попытки событие не трогают.
    clock.advance(seconds=4)
    delivery.deliver_pending(sessions, settings, receiver, clock())
    assert len(receiver.calls) == 1

    # Ответ не 2xx это тоже неудача, задержка растёт.
    clock.advance(seconds=1)
    receiver.down, receiver.status = False, 503
    assert delivery.deliver_pending(sessions, settings, receiver, clock()).retried == 1
    (event,) = stored(sessions)
    assert event.next_attempt_at == clock() + timedelta(minutes=5)

    clock.advance(minutes=5)
    receiver.status = 200
    assert delivery.deliver_pending(sessions, settings, receiver, clock()).delivered == 1
    (event,) = stored(sessions)
    assert event.delivered_at is not None
    assert event.last_error is None
    # Все попытки одного события идут с одним идентификатором: получатель отличит повтор.
    assert len({call.headers["webhook-id"] for call in receiver.calls}) == 1
    delivery.verify(SECRET, receiver.calls[-1].headers, receiver.calls[-1].body, now=clock())


@pytest.mark.db
def test_delivery_is_abandoned_after_a_day(
    sessions: sessionmaker[Session], clock: FakeClock, settings: EventSettings
) -> None:
    emit(sessions, clock)
    receiver = Receiver(status=500)
    for _ in range(40):
        delivery.deliver_pending(sessions, settings, receiver, clock())
        clock.advance(hours=1)
    (event,) = stored(sessions)
    assert event.failed_at is not None
    assert event.delivered_at is None
    # Попытки в 0, 1, 2, 3, 5, 10, 20 ч и последняя в 30 ч: сутки уже прошли.
    assert event.attempts == len(receiver.calls) == 8

    receiver.status = 200
    delivery.deliver_pending(sessions, settings, receiver, clock())
    assert len(receiver.calls) == 8  # после отказа событие больше не отправляется


@pytest.mark.db
def test_one_failing_event_does_not_block_the_others(
    sessions: sessionmaker[Session], clock: FakeClock, settings: EventSettings
) -> None:
    emit(sessions, clock, "cluster.ready")
    emit(sessions, clock, "cluster.sleeping")

    def picky(url: str, headers: dict[str, str], body: bytes) -> int:
        return 500 if b"cluster.ready" in body else 204

    result = delivery.deliver_pending(sessions, settings, picky, clock())
    assert (result.delivered, result.retried) == (1, 1)
    first, second = stored(sessions)
    assert first.delivered_at is None
    assert second.delivered_at is not None


@pytest.mark.db
def test_without_a_receiver_events_wait_and_then_expire(
    sessions: sessionmaker[Session], clock: FakeClock
) -> None:
    emit(sessions, clock)
    receiver = Receiver()
    silent = EventSettings()
    clock.advance(hours=1)
    result = delivery.deliver_pending(sessions, silent, receiver, clock())
    assert (result.delivered, result.abandoned) == (0, 0)
    assert receiver.calls == []

    # Адрес появился: накопленное событие уходит.
    emit(sessions, clock, "cluster.deleted")
    configured = EventSettings(webhook_url=URL)
    assert delivery.deliver_pending(sessions, configured, receiver, clock()).delivered == 2
    assert "webhook-signature" not in receiver.calls[0].headers  # секрет не задан

    emit(sessions, clock, "cluster.error")
    clock.advance(hours=25)
    assert delivery.deliver_pending(sessions, silent, receiver, clock()).abandoned == 1
    assert stored(sessions)[-1].failed_at is not None
