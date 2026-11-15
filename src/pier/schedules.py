"""Расписание сна кластера (K-13, F-17).

Расписание это набор окон сна в местном времени: «по будням с 20:00 до 08:00».
Модуль отвечает на два вопроса: когда у расписания границы (начало и конец сна) и
какую долю недели кластер спит.

Правила:

- окно относится к дню, в который оно начинается; если конец не позже начала,
  окно заканчивается на следующий день;
- пересекающиеся и примыкающие окна сливаются: границы есть только у объединения;
- границы считаются в часовом поясе расписания, с учётом перевода часов (P-24).
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, tzinfo
from decimal import Decimal
from typing import Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import select
from sqlalchemy.orm import Session

from pier.errors import InvalidState, ValidationFailed
from pier.models import Cluster, SleepSchedule
from pier.phases import TERMINAL, DesiredState, Phase
from pier.providers import ProviderRegistry

DAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
MAX_WINDOWS = 20
_TIME = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")
_DAY_MINUTES = 24 * 60
# Границы повторяются каждую неделю. Запас в сутки покрывает перевод часов.
_LOOKUP = timedelta(days=8)

Kind = Literal["sleep", "wake"]


@dataclass(frozen=True)
class Window:
    days: frozenset[int]
    start: int  # минуты от начала суток, 0..1439
    end: int  # минуты от начала суток, 0..1440; не больше start значит «на следующий день»

    def bounds(self, day: date) -> tuple[datetime, datetime]:
        """Начало и конец окна, которое начинается в этот день. Время местное."""
        midnight = datetime.combine(day, time())
        end_day = midnight if self.end > self.start else midnight + timedelta(days=1)
        return midnight + timedelta(minutes=self.start), end_day + timedelta(minutes=self.end)


@dataclass(frozen=True)
class Transition:
    at: datetime
    kind: Kind


# --- Разбор и проверка ---


def _minutes(value: str, *, allow_24: bool) -> int | None:
    if allow_24 and value == "24:00":
        return _DAY_MINUTES
    match = _TIME.match(value)
    return int(match[1]) * 60 + int(match[2]) if match else None


def parse_windows(raw: Sequence[dict[str, Any]]) -> list[Window]:
    """Разобрать окна из вида, в котором они приходят в API и хранятся в базе."""
    problems: list[str] = []
    windows: list[Window] = []
    if not raw:
        problems.append("нужно хотя бы одно окно")
    if len(raw) > MAX_WINDOWS:
        problems.append(f"окон не больше {MAX_WINDOWS}")
    for index, item in enumerate(raw, start=1):
        days = item.get("days") or []
        unknown = [d for d in days if d not in DAYS]
        start = _minutes(str(item.get("from", "")), allow_24=False)
        end = _minutes(str(item.get("to", "")), allow_24=True)
        if not days or unknown:
            problems.append(f"окно {index}: дни задаются значениями {', '.join(DAYS)}")
        if start is None:
            problems.append(f"окно {index}: начало в виде ЧЧ:ММ от 00:00 до 23:59")
        if end is None:
            problems.append(f"окно {index}: конец в виде ЧЧ:ММ от 00:00 до 24:00")
        if not unknown and days and start is not None and end is not None:
            windows.append(Window(frozenset(DAYS.index(d) for d in days), start, end))
    if problems:
        raise ValidationFailed("; ".join(problems), violations=problems)
    return windows


def zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError):
        problem = f"неизвестный часовой пояс: {name}"
        raise ValidationFailed(problem, violations=[problem]) from None


def validate(timezone: str, raw: Sequence[dict[str, Any]]) -> list[Window]:
    """Проверить расписание целиком. Возвращает разобранные окна."""
    zone(timezone)
    windows = parse_windows(raw)
    if sleeping_share(windows) >= 1:
        problem = "окна покрывают всю неделю: кластер никогда не проснётся"
        raise ValidationFailed(problem, violations=[problem])
    return windows


# --- Границы ---


def _merged(
    windows: Sequence[Window], tz: tzinfo, first: date, last: date
) -> list[tuple[datetime, datetime]]:
    """Интервалы сна от окон, которые начинаются в дни ``first..last``. Время в UTC."""
    raw: list[tuple[datetime, datetime]] = []
    day = first
    while day <= last:
        for window in windows:
            if day.weekday() in window.days:
                start, end = window.bounds(day)
                raw.append(
                    (
                        start.replace(tzinfo=tz).astimezone(UTC),
                        end.replace(tzinfo=tz).astimezone(UTC),
                    )
                )
        day += timedelta(days=1)
    merged: list[tuple[datetime, datetime]] = []
    for start, end in sorted(raw):
        if start >= end:
            continue  # окно целиком попало на пропущенный при переводе часов час
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def transitions(
    windows: Sequence[Window], tz: tzinfo, after: datetime, until: datetime
) -> list[Transition]:
    """Границы расписания в промежутке ``(after, until]`` по порядку."""
    if until <= after:
        return []
    # Запас в два дня слева и день справа: обрезанные по краям интервалы не дают
    # ложных границ внутри промежутка (окно не длиннее суток).
    first = after.astimezone(tz).date() - timedelta(days=2)
    last = until.astimezone(tz).date() + timedelta(days=1)
    points: list[Transition] = []
    for start, end in _merged(windows, tz, first, last):
        points.append(Transition(start, "sleep"))
        points.append(Transition(end, "wake"))
    return sorted((p for p in points if after < p.at <= until), key=lambda p: p.at)


def sleep_intervals(
    windows: Sequence[Window], tz: tzinfo, start: datetime, end: datetime
) -> list[tuple[datetime, datetime]]:
    """Интервалы сна, которые пересекаются с промежутком ``[start, end)``. Время в UTC."""
    first = start.astimezone(tz).date() - timedelta(days=2)
    last = end.astimezone(tz).date() + timedelta(days=1)
    return [(a, b) for a, b in _merged(windows, tz, first, last) if b > start and a < end]


def last_transition(
    windows: Sequence[Window], tz: tzinfo, after: datetime, until: datetime
) -> Transition | None:
    """Последняя граница в ``(after, until]``. Давний простой дальше недели не важен."""
    found = transitions(windows, tz, max(after, until - _LOOKUP), until)
    return found[-1] if found else None


def next_transition(windows: Sequence[Window], tz: tzinfo, after: datetime) -> Transition | None:
    found = transitions(windows, tz, after, after + _LOOKUP)
    return found[0] if found else None


def sleeping_share(windows: Sequence[Window]) -> Decimal:
    """Доля недели, которую кластер спит. Перевод часов не учитывается."""
    monday = date(2024, 1, 1)
    week_start = datetime.combine(monday, time(), tzinfo=UTC)
    week_end = week_start + timedelta(days=7)
    total = timedelta()
    for start, end in _merged(
        windows, UTC, monday - timedelta(days=7), monday + timedelta(days=13)
    ):
        left, right = max(start, week_start), min(end, week_end)
        if left < right:
            total += right - left
    return Decimal(int(total.total_seconds())) / Decimal(7 * 24 * 3600)


# --- Хранение ---


def find(session: Session, cluster_id: uuid.UUID) -> SleepSchedule | None:
    return session.get(SleepSchedule, cluster_id)


def check_provider(providers: ProviderRegistry, provider: str) -> None:
    if not providers.get(provider).capabilities().suspend:
        raise ValidationFailed("Провайдер не умеет усыплять кластеры")


def put(
    session: Session,
    providers: ProviderRegistry,
    cluster: Cluster,
    *,
    timezone: str,
    windows: Sequence[dict[str, Any]],
    enabled: bool,
    subject: str,
    now: datetime,
) -> SleepSchedule:
    """Задать или заменить расписание.

    Расписание действует с момента настройки: если сейчас идёт окно сна, кластер
    уснёт только на следующем начале окна.
    """
    if Phase(cluster.phase) in TERMINAL or cluster.desired_state == DesiredState.DELETED:
        raise InvalidState("Кластер удалён или удаляется")
    check_provider(providers, cluster.provider)
    validate(timezone, windows)
    schedule = find(session, cluster.id)
    if schedule is None:
        schedule = SleepSchedule(cluster_id=cluster.id)
        session.add(schedule)
    schedule.timezone = timezone
    schedule.windows = [dict(w) for w in windows]
    schedule.enabled = enabled
    schedule.set_by = subject
    schedule.set_at = now
    schedule.checked_until = now
    session.flush()
    return schedule


def remove(session: Session, cluster_id: uuid.UUID) -> bool:
    schedule = find(session, cluster_id)
    if schedule is None:
        return False
    session.delete(schedule)
    session.flush()
    return True


def active_cluster_ids(session: Session) -> Sequence[uuid.UUID]:
    """Кластеры с включённым расписанием, которые ещё существуют."""
    return session.scalars(
        select(SleepSchedule.cluster_id)
        .join(Cluster, Cluster.id == SleepSchedule.cluster_id)
        .where(
            SleepSchedule.enabled.is_(True),
            Cluster.phase.notin_([p.value for p in TERMINAL]),
            Cluster.desired_state != DesiredState.DELETED,
        )
        .order_by(SleepSchedule.cluster_id)
    ).all()


def upcoming(schedule: SleepSchedule, now: datetime) -> Transition | None:
    if not schedule.enabled:
        return None
    return next_transition(parse_windows(schedule.windows), zone(schedule.timezone), now)
