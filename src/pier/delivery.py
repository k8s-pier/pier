"""Доставка событий платформе (K-15, F-23).

События лежат в таблице исходящих (``outbox_events``): они записаны в той же
транзакции, что и изменение, о котором сообщают. Этот модуль отправляет их на адрес
платформы и повторяет попытки при неудаче.

Подпись по схеме Standard Webhooks: заголовки ``webhook-id``, ``webhook-timestamp``,
``webhook-signature``; подписывается строка ``<id>.<время>.<тело>`` кодом HMAC-SHA256.
Время в подписи не даёт повторно отправить перехваченное событие спустя время.

Гарантия: хотя бы один раз. Получатель различает повторы по ``webhook-id``.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

import httpx
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from pier import metrics
from pier.config import EventSettings
from pier.models import OutboxEvent

log = logging.getLogger(__name__)

SECRET_PREFIX = "whsec_"  # noqa: S105  приставка, а не секрет
_STAMP = "%Y-%m-%dT%H:%M:%SZ"


class SignatureError(Exception):
    """Подпись события не прошла проверку."""


# --- Подпись ---


def secret_bytes(secret: str) -> bytes:
    """Секрет в виде ``whsec_<base64>``. Строка без приставки берётся как есть."""
    if secret.startswith(SECRET_PREFIX):
        return base64.b64decode(secret[len(SECRET_PREFIX) :])
    return secret.encode()


def sign(secret: str, message_id: str, timestamp: int, body: bytes) -> str:
    signed = f"{message_id}.{timestamp}.".encode() + body
    digest = hmac.new(secret_bytes(secret), signed, hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode()


def verify(
    secret: str,
    headers: Mapping[str, str],
    body: bytes,
    *,
    now: datetime,
    tolerance: timedelta = timedelta(minutes=5),
) -> None:
    """Проверка на стороне получателя. Нужна тестам и приёмнику на стенде.

    Заголовок подписи может содержать несколько подписей через пробел (смена секрета):
    достаточно совпадения одной.
    """
    lowered = {k.lower(): v for k, v in headers.items()}
    try:
        message_id = lowered["webhook-id"]
        timestamp = int(lowered["webhook-timestamp"])
        signatures = lowered["webhook-signature"].split()
    except (KeyError, ValueError):
        raise SignatureError("нет заголовков подписи") from None
    if abs(now.timestamp() - timestamp) > tolerance.total_seconds():
        raise SignatureError("время события вне допустимого окна")
    expected = sign(secret, message_id, timestamp, body)
    if not any(hmac.compare_digest(expected, candidate) for candidate in signatures):
        raise SignatureError("подпись не совпала")


# --- Сообщение ---


def body_of(event: OutboxEvent) -> bytes:
    """Тело запроса. Подписываются именно эти байты."""
    return json.dumps(
        {
            "id": str(event.id),
            "type": event.type,
            "timestamp": event.created_at.strftime(_STAMP),
            "tenant": event.tenant,
            "data": event.payload,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()


def headers_of(
    event: OutboxEvent, body: bytes, secret: str | None, now: datetime
) -> dict[str, str]:
    timestamp = int(now.timestamp())
    headers = {
        "content-type": "application/json",
        "user-agent": "pier-events/1",
        "webhook-id": str(event.id),
        "webhook-timestamp": str(timestamp),
    }
    if secret:
        headers["webhook-signature"] = sign(secret, str(event.id), timestamp, body)
    return headers


# --- Отправка ---


class Sender(Protocol):
    """Отправляет запрос и возвращает код ответа. Сбой сети это исключение."""

    def __call__(self, url: str, headers: dict[str, str], body: bytes) -> int: ...


class HttpSender:
    def __init__(self, timeout_seconds: float) -> None:
        self._client = httpx.Client(timeout=timeout_seconds, follow_redirects=False)

    def __call__(self, url: str, headers: dict[str, str], body: bytes) -> int:
        return self._client.post(url, headers=headers, content=body).status_code


@dataclass
class DeliveryResult:
    delivered: int = 0
    retried: int = 0
    abandoned: int = 0


def retry_delay(settings: EventSettings, attempts: int) -> timedelta:
    """Задержка перед следующей попыткой после ``attempts`` неудачных."""
    steps = settings.retry_delays_seconds
    return timedelta(seconds=steps[min(attempts, len(steps)) - 1])


def _due_ids(session: Session, now: datetime, limit: int) -> list[uuid.UUID]:
    return list(
        session.scalars(
            select(OutboxEvent.id)
            .where(
                OutboxEvent.delivered_at.is_(None),
                OutboxEvent.failed_at.is_(None),
                (OutboxEvent.next_attempt_at.is_(None)) | (OutboxEvent.next_attempt_at <= now),
            )
            .order_by(OutboxEvent.seq)
            .limit(limit)
        )
    )


def deliver_pending(
    sessions: sessionmaker[Session],
    settings: EventSettings,
    sender: Sender,
    now: datetime,
) -> DeliveryResult:
    """Отправить события, срок очередной попытки которых наступил.

    Каждое событие в своей транзакции под блокировкой строки: два исполнителя не
    отправят одно событие одновременно. Событие старше предельного возраста больше не
    отправляется и помечается недоставленным.
    """
    result = DeliveryResult()
    max_age = timedelta(hours=settings.max_age_hours)
    with sessions() as session:
        ids = _due_ids(session, now, settings.batch_size)
    for event_id in ids:
        with sessions.begin() as session:
            event = session.scalar(
                select(OutboxEvent)
                .where(
                    OutboxEvent.id == event_id,
                    OutboxEvent.delivered_at.is_(None),
                    OutboxEvent.failed_at.is_(None),
                )
                .with_for_update(skip_locked=True)
            )
            if event is None:
                continue
            expired = now - event.created_at >= max_age
            if settings.webhook_url is None:
                # Приёмник не настроен: событие ждёт, пока не устареет.
                if expired:
                    event.failed_at = now
                    event.last_error = "адрес приёмника не задан"
                    result.abandoned += 1
                continue

            error = _send(event, settings.webhook_url, settings, sender, now)
            if error is None:
                event.delivered_at = now
                event.last_error = None
                result.delivered += 1
                metrics.EVENTS_DELIVERED.labels("delivered").inc()
                continue
            event.attempts += 1
            event.last_error = error[:500]
            if expired:
                event.failed_at = now
                result.abandoned += 1
                metrics.EVENTS_DELIVERED.labels("abandoned").inc()
                log.error("событие %s не доставлено за отведённое время: %s", event.id, error)
            else:
                event.next_attempt_at = now + retry_delay(settings, event.attempts)
                result.retried += 1
                metrics.EVENTS_DELIVERED.labels("retried").inc()
    return result


def _send(
    event: OutboxEvent, url: str, settings: EventSettings, sender: Sender, now: datetime
) -> str | None:
    """Одна попытка. Возвращает None при успехе, иначе описание неудачи."""
    body = body_of(event)
    try:
        status = sender(url, headers_of(event, body, settings.webhook_secret, now), body)
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"
    # Успех это только 2xx. Перенаправление считается неудачей.
    return None if 200 <= status < 300 else f"ответ {status}"
