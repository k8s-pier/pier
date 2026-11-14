"""Желаемое состояние и фазы кластера."""

from __future__ import annotations

from enum import StrEnum


class DesiredState(StrEnum):
    RUNNING = "running"
    SLEEPING = "sleeping"
    DELETED = "deleted"


class Phase(StrEnum):
    PENDING = "pending"
    PROVISIONING = "provisioning"
    CONFIGURING = "configuring"
    READY = "ready"
    UPDATING = "updating"
    SUSPENDING = "suspending"
    SLEEPING = "sleeping"
    RESUMING = "resuming"
    ERROR = "error"
    CLEANING_UP = "cleaning_up"
    FAILED = "failed"
    DELETING = "deleting"
    DELETED = "deleted"


# Конечные фазы: ресурсов нет, работы больше не будет.
TERMINAL: frozenset[Phase] = frozenset({Phase.FAILED, Phase.DELETED})

# Устойчивые фазы: цикл согласования ничего не делает, пока не изменится желаемое состояние.
STABLE: frozenset[Phase] = frozenset(
    {Phase.READY, Phase.SLEEPING, Phase.ERROR, Phase.FAILED, Phase.DELETED}
)

# Переходные фазы: идёт работа.
TRANSITIONAL: frozenset[Phase] = frozenset(Phase) - STABLE

# Фазы создания: неудача в них ведёт к очистке, а не к фазе «ошибка».
CREATING: frozenset[Phase] = frozenset({Phase.PENDING, Phase.PROVISIONING, Phase.CONFIGURING})

# Операции, которые можно повторить из фазы «ошибка».
RETRIABLE: frozenset[Phase] = frozenset({Phase.UPDATING, Phase.SUSPENDING, Phase.RESUMING})

# Допустимые переходы фаз (диаграмма состояний из проектирования).
# Удаление можно запросить в любой фазе, кроме конечных и очистки после ошибки.
TRANSITIONS: dict[Phase, frozenset[Phase]] = {
    Phase.PENDING: frozenset({Phase.PROVISIONING, Phase.DELETING}),
    Phase.PROVISIONING: frozenset({Phase.CONFIGURING, Phase.CLEANING_UP, Phase.DELETING}),
    Phase.CONFIGURING: frozenset({Phase.READY, Phase.CLEANING_UP, Phase.DELETING}),
    Phase.READY: frozenset({Phase.UPDATING, Phase.SUSPENDING, Phase.DELETING}),
    Phase.UPDATING: frozenset({Phase.READY, Phase.ERROR, Phase.DELETING}),
    Phase.SUSPENDING: frozenset({Phase.SLEEPING, Phase.ERROR, Phase.DELETING}),
    Phase.SLEEPING: frozenset({Phase.RESUMING, Phase.DELETING}),
    Phase.RESUMING: frozenset({Phase.READY, Phase.ERROR, Phase.DELETING}),
    Phase.ERROR: frozenset({Phase.UPDATING, Phase.RESUMING, Phase.SUSPENDING, Phase.DELETING}),
    Phase.CLEANING_UP: frozenset({Phase.FAILED}),
    Phase.DELETING: frozenset({Phase.DELETED}),
    Phase.FAILED: frozenset(),
    Phase.DELETED: frozenset(),
}


def can_transition(source: Phase, target: Phase) -> bool:
    return target in TRANSITIONS[source]
