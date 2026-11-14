"""Цикл согласования (K-07).

Один проход сравнивает желаемое состояние кластера с фактическим и делает один шаг
к желаемому. Проход не ждёт облако: он выполняет действие, записывает результат и
завершается, следующий проход проверит, что изменилось.

Порядок прохода:

1. Аренда кластера условным обновлением. Если аренда занята, проход завершается.
2. Чтение кластера и обращения к адаптеру. Транзакция при этом не открыта.
3. Запись результата: строка кластера блокируется и перечитывается. Если за время
   шага желаемое состояние изменилось, результат отбрасывается, а проход повторяется.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

from sqlalchemy import or_, select, update
from sqlalchemy.orm import Session, sessionmaker

from pier import audit, events, metrics, quotas
from pier.clusters import ref_of, spec_of
from pier.config import ReconcileSettings
from pier.db import utcnow
from pier.models import Cluster
from pier.phases import CREATING, TERMINAL, DesiredState, Phase, can_transition
from pier.providers import ProviderRegistry
from pier.providers.base import (
    ClusterStatus,
    InfraState,
    PermanentError,
    ProviderAdapter,
    ProviderError,
    TransientError,
)

log = logging.getLogger(__name__)

# Запись результата шага. Вызывается внутри транзакции с заблокированной строкой кластера.
Apply = Callable[[Session, Cluster], None]


class AddonInstaller(Protocol):
    """Установка дополнений в новый кластер (K-09). Способ установки выбирается в T-26."""

    def ensure(self, cluster: Cluster) -> bool:
        """Привести набор дополнений к шаблону. True, когда все дополнения готовы."""
        ...


class NoAddons:
    """Ничего не ставит: для адаптеров, которым дополнения не нужны, и для тестов."""

    def ensure(self, cluster: Cluster) -> bool:
        return True


@dataclass(frozen=True)
class ReconcileResult:
    # Удалось ли взять аренду. False: с кластером уже работает другой исполнитель.
    worked: bool
    phase: str | None = None
    # Нужен ли ещё один проход в ближайшее время.
    requeue: bool = False


@dataclass(frozen=True)
class _Step:
    apply: Apply | None = None
    requeue: bool = False


class Reconciler:
    def __init__(
        self,
        sessions: sessionmaker[Session],
        providers: ProviderRegistry,
        settings: ReconcileSettings,
        *,
        addons: AddonInstaller | None = None,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        self._sessions = sessions
        self._providers = providers
        self._settings = settings
        self._addons = addons or NoAddons()
        self._clock = clock
        self._timeouts: dict[Phase, timedelta] = {
            Phase.PROVISIONING: timedelta(seconds=settings.provisioning_timeout_seconds),
            Phase.CONFIGURING: timedelta(seconds=settings.configuring_timeout_seconds),
            Phase.UPDATING: timedelta(seconds=settings.updating_timeout_seconds),
            Phase.SUSPENDING: timedelta(seconds=settings.suspending_timeout_seconds),
            Phase.RESUMING: timedelta(seconds=settings.resuming_timeout_seconds),
        }

    # --- Проход ---

    def reconcile(self, cluster_id: uuid.UUID) -> ReconcileResult:
        if not self._take_lease(cluster_id):
            metrics.RECONCILE_RUNS.labels("lease_busy").inc()
            return ReconcileResult(worked=False)
        try:
            result = self._run(cluster_id)
            metrics.RECONCILE_RUNS.labels("ok").inc()
            return result
        except Exception:
            metrics.RECONCILE_RUNS.labels("crashed").inc()
            raise
        finally:
            self._release_lease(cluster_id)

    def run_until_settled(self, cluster_id: uuid.UUID, max_passes: int = 50) -> ReconcileResult:
        """Повторять проходы, пока есть немедленная работа. Для тестов и отладки."""
        result = self.reconcile(cluster_id)
        for _ in range(max_passes):
            if not result.requeue:
                break
            result = self.reconcile(cluster_id)
        return result

    def _take_lease(self, cluster_id: uuid.UUID) -> bool:
        now = self._clock()
        with self._sessions.begin() as session:
            taken = session.execute(
                update(Cluster)
                .where(
                    Cluster.id == cluster_id,
                    or_(Cluster.lease_until.is_(None), Cluster.lease_until < now),
                )
                .values(lease_until=now + timedelta(seconds=self._settings.lease_seconds))
            )
            return bool(taken.rowcount == 1)  # type: ignore[attr-defined]

    def _release_lease(self, cluster_id: uuid.UUID) -> None:
        with self._sessions.begin() as session:
            session.execute(
                update(Cluster).where(Cluster.id == cluster_id).values(lease_until=None)
            )

    def _run(self, cluster_id: uuid.UUID) -> ReconcileResult:
        with self._sessions() as session:
            cluster = session.get(Cluster, cluster_id)
            if cluster is None:
                return ReconcileResult(worked=True)
            seen = (cluster.phase, cluster.desired_state, cluster.generation)
            session.commit()  # обращения к адаптеру идут без открытой транзакции

            step = self._guarded_step(cluster)
            if step.apply is None:
                return ReconcileResult(worked=True, phase=cluster.phase, requeue=step.requeue)

            session.execute(select(Cluster.id).where(Cluster.id == cluster_id).with_for_update())
            session.refresh(cluster)
            if (cluster.phase, cluster.desired_state, cluster.generation) != seen:
                # Пока шёл шаг, запрос изменил кластер. Результат шага устарел.
                session.rollback()
                return ReconcileResult(worked=True, phase=cluster.phase, requeue=True)
            step.apply(session, cluster)
            session.commit()
            return ReconcileResult(worked=True, phase=cluster.phase, requeue=step.requeue)

    def _guarded_step(self, cluster: Cluster) -> _Step:
        """Шаг с разбором ошибок адаптера."""
        phase = Phase(cluster.phase)
        try:
            return self._step(cluster, phase)
        except TransientError as exc:
            metrics.PROVIDER_ERRORS.labels(cluster.provider, "transient").inc()
            log.warning("кластер %s: временная ошибка провайдера: %s", cluster.id, exc)
            if self._timed_out(cluster, phase):
                return self._fail(cluster, phase, f"истекло время фазы: {exc}")
            return _Step(self._remember_error(str(exc)), requeue=True)
        except ProviderError as exc:
            kind = "permanent" if isinstance(exc, PermanentError) else "not_supported"
            metrics.PROVIDER_ERRORS.labels(cluster.provider, kind).inc()
            log.warning("кластер %s: ошибка провайдера: %s", cluster.id, exc)
            return self._fail(cluster, phase, str(exc))

    def _step(self, cluster: Cluster, phase: Phase) -> _Step:
        if phase in TERMINAL:
            return _Step()
        adapter = self._providers.get(cluster.provider)
        if phase is Phase.CLEANING_UP:
            return self._teardown(cluster, adapter, after_failed_create=True)
        if cluster.desired_state == DesiredState.DELETED:
            if phase is not Phase.DELETING:
                return _Step(self._move(Phase.DELETING), requeue=True)
            return self._teardown(cluster, adapter, after_failed_create=False)
        if phase is Phase.ERROR:
            return _Step()  # из ошибки кластер выводит человек

        if self._timed_out(cluster, phase):
            return self._fail(cluster, phase, "истекло время фазы")

        match phase:
            case Phase.PENDING:
                return _Step(self._start_provisioning(), requeue=True)
            case Phase.PROVISIONING:
                return self._provision(cluster, adapter)
            case Phase.CONFIGURING:
                return self._configure(cluster, adapter)
            case Phase.READY:
                return self._from_ready(cluster, adapter)
            case Phase.UPDATING:
                return self._update(cluster, adapter)
            case Phase.SUSPENDING:
                return self._suspend(cluster, adapter)
            case Phase.SLEEPING:
                if cluster.desired_state == DesiredState.RUNNING:
                    return _Step(self._move(Phase.RESUMING), requeue=True)
                return _Step()
            case Phase.RESUMING:
                return self._resume(cluster, adapter)
            case _:
                return _Step()

    # --- Создание ---

    def _start_provisioning(self) -> Apply:
        """Начало создания: с этого момента ресурсы кластера учитываются в стоимости."""
        now = self._clock()

        def apply(session: Session, cluster: Cluster) -> None:
            self._set_phase(cluster, Phase.PROVISIONING, now)
            events.record_lifecycle(session, cluster, "created", at=now)

        return apply

    def _provision(self, cluster: Cluster, adapter: ProviderAdapter) -> _Step:
        adapter.apply_cluster(spec_of(cluster))
        status = adapter.get_status(ref_of(cluster))
        if status.state is InfraState.FAILED:
            return self._fail(cluster, Phase.PROVISIONING, status.message or "провайдер: ошибка")
        if status.control_plane_ready:
            return _Step(self._move(Phase.CONFIGURING, status), requeue=True)
        return _Step(self._observe(status), requeue=True)

    def _configure(self, cluster: Cluster, adapter: ProviderAdapter) -> _Step:
        status = adapter.get_status(ref_of(cluster))
        if status.state is InfraState.FAILED:
            return self._fail(cluster, Phase.CONFIGURING, status.message or "провайдер: ошибка")
        addons_ready = self._addons.ensure(cluster)
        if not (addons_ready and status.nodes_ready()):
            return _Step(self._observe(status), requeue=True)
        now = self._clock()

        def apply(session: Session, cluster: Cluster) -> None:
            self._observe(status)(session, cluster)
            self._set_phase(cluster, Phase.READY, now)
            quotas.settle(session, cluster.tenant_id, cluster.id, cluster.resource_vector())
            events.emit_cluster(session, cluster, "cluster.ready", at=now)
            self._audit(session, cluster, "cluster.create", "succeeded", now)

        return _Step(apply)

    # --- Работающий кластер ---

    def _from_ready(self, cluster: Cluster, adapter: ProviderAdapter) -> _Step:
        if cluster.desired_state == DesiredState.SLEEPING:
            return _Step(self._move(Phase.SUSPENDING), requeue=True)
        if cluster.generation != cluster.observed_generation:
            # Обычно переходную фазу ставит сам запрос. Эта ветка страхует случай,
            # когда желаемое состояние изменено в обход него.
            return _Step(self._move(Phase.UPDATING), requeue=True)
        # Работы нет: обновить наблюдаемое число узлов.
        return _Step(self._observe(adapter.get_status(ref_of(cluster))))

    def _update(self, cluster: Cluster, adapter: ProviderAdapter) -> _Step:
        spec = spec_of(cluster)
        adapter.apply_cluster(spec)
        status = adapter.get_status(spec.ref)
        if status.state is InfraState.FAILED:
            return self._fail(cluster, Phase.UPDATING, status.message or "провайдер: ошибка")
        wanted = {p.name: p.count for p in spec.node_pools}
        applied = {p.name: p.desired for p in status.node_pools} == wanted
        if not (applied and status.nodes_ready()):
            return _Step(self._observe(status), requeue=True)
        now = self._clock()

        def apply(session: Session, cluster: Cluster) -> None:
            self._observe(status)(session, cluster)
            self._set_phase(cluster, Phase.READY, now)
            # Здесь же освобождается квота при уменьшении: узлы подтверждённо убраны.
            quotas.settle(session, cluster.tenant_id, cluster.id, cluster.resource_vector())
            self._audit(session, cluster, "cluster.scale", "succeeded", now)

        return _Step(apply)

    # --- Сон ---

    def _suspend(self, cluster: Cluster, adapter: ProviderAdapter) -> _Step:
        ref = ref_of(cluster)
        adapter.suspend_cluster(ref)
        status = adapter.get_status(ref)
        if status.state is InfraState.FAILED:
            return self._fail(cluster, Phase.SUSPENDING, status.message or "провайдер: ошибка")
        if status.state is not InfraState.SUSPENDED:
            return _Step(requeue=True)
        now = self._clock()

        def apply(session: Session, cluster: Cluster) -> None:
            self._observe(status)(session, cluster)
            self._set_phase(cluster, Phase.SLEEPING, now)
            events.record_lifecycle(session, cluster, "suspended", at=now, sleeping=True)
            events.emit_cluster(session, cluster, "cluster.sleeping", at=now)
            self._audit(session, cluster, "cluster.sleep", "succeeded", now)

        return _Step(apply, requeue=cluster.desired_state != DesiredState.SLEEPING)

    def _resume(self, cluster: Cluster, adapter: ProviderAdapter) -> _Step:
        ref = ref_of(cluster)
        adapter.resume_cluster(ref)
        status = adapter.get_status(ref)
        if status.state is InfraState.FAILED:
            return self._fail(cluster, Phase.RESUMING, status.message or "провайдер: ошибка")
        if not status.nodes_ready():
            return _Step(self._observe(status), requeue=True)
        now = self._clock()

        def apply(session: Session, cluster: Cluster) -> None:
            self._observe(status)(session, cluster)
            self._set_phase(cluster, Phase.READY, now)
            events.record_lifecycle(session, cluster, "resumed", at=now)
            events.emit_cluster(session, cluster, "cluster.resumed", at=now)
            self._audit(session, cluster, "cluster.wake", "succeeded", now)

        return _Step(apply, requeue=cluster.desired_state != DesiredState.RUNNING)

    # --- Удаление и очистка ---

    def _teardown(
        self, cluster: Cluster, adapter: ProviderAdapter, *, after_failed_create: bool
    ) -> _Step:
        """Удалить ресурсы кластера. Квота освобождается только после подтверждения.

        У фаз «удаляется» и «очистка после ошибки» нет выхода в «ошибку»: попытки
        повторяются, а о зависании сообщает метрика.
        """
        ref = ref_of(cluster)
        cleanup = adapter.cleanup_cluster_resources(ref)
        if not cleanup.done:
            return _Step(requeue=True)
        adapter.delete_cluster(ref)
        if adapter.get_status(ref).state is not InfraState.ABSENT:
            return _Step(requeue=True)
        now = self._clock()

        def apply(session: Session, cluster: Cluster) -> None:
            self._set_phase(cluster, Phase.FAILED if after_failed_create else Phase.DELETED, now)
            quotas.release(session, cluster.id)
            for pool in cluster.node_pools:
                pool.ready_count = 0
            # Событие «удалён» закрывает учёт стоимости, если он был начат.
            if events.has_lifecycle(session, cluster.id, "created"):
                events.record_lifecycle(
                    session,
                    cluster,
                    "deleted",
                    at=now,
                    reason="create_failed" if after_failed_create else None,
                )
            if after_failed_create:
                events.emit_cluster(session, cluster, "cluster.create_failed", at=now)
                self._audit(session, cluster, "cluster.create", "failed", now)
            else:
                events.emit_cluster(session, cluster, "cluster.deleted", at=now)
                self._audit(session, cluster, "cluster.delete", "succeeded", now)

        return _Step(apply)

    # --- Ошибки и предельное время ---

    def _timed_out(self, cluster: Cluster, phase: Phase) -> bool:
        limit = self._timeouts.get(phase)
        return limit is not None and self._clock() - cluster.phase_since > limit

    def _fail(self, cluster: Cluster, phase: Phase, message: str) -> _Step:
        """Операция не удалась.

        При создании кластер уходит на очистку и затем в «не создан». В остальных
        операциях переходит в «ошибку» и ждёт решения человека. Удаление и очистка
        ошибкой не заканчиваются: запоминается причина, попытки продолжаются.
        """
        now = self._clock()
        if phase in CREATING:

            def to_cleanup(session: Session, cluster: Cluster) -> None:
                self._set_phase(cluster, Phase.CLEANING_UP, now)
                cluster.last_error = message

            return _Step(to_cleanup, requeue=True)
        if phase in (Phase.DELETING, Phase.CLEANING_UP):
            return _Step(self._remember_error(message), requeue=True)

        def to_error(session: Session, cluster: Cluster) -> None:
            self._set_phase(cluster, Phase.ERROR, now)
            cluster.last_error = message
            cluster.error_phase = phase
            events.emit_cluster(session, cluster, "cluster.error", at=now)
            self._audit(session, cluster, _ACTION_OF_PHASE[phase], "failed", now, message)

        return _Step(to_error)

    @staticmethod
    def _remember_error(message: str) -> Apply:
        def apply(session: Session, cluster: Cluster) -> None:
            cluster.last_error = message

        return apply

    # --- Запись состояния ---

    def _move(self, phase: Phase, status: ClusterStatus | None = None) -> Apply:
        now = self._clock()

        def apply(session: Session, cluster: Cluster) -> None:
            if status is not None:
                self._observe(status)(session, cluster)
            self._set_phase(cluster, phase, now)

        return apply

    @staticmethod
    def _observe(status: ClusterStatus) -> Apply:
        """Записать наблюдаемое: число готовых узлов и адрес API."""

        def apply(session: Session, cluster: Cluster) -> None:
            ready = {p.name: p.ready for p in status.node_pools}
            for pool in cluster.node_pools:
                pool.ready_count = ready.get(pool.name, 0)
            if status.api_endpoint:
                cluster.api_endpoint = status.api_endpoint

        return apply

    @staticmethod
    def _set_phase(cluster: Cluster, phase: Phase, now: datetime) -> None:
        source = Phase(cluster.phase)
        if not can_transition(source, phase):
            raise RuntimeError(f"недопустимый переход фазы: {source.value} -> {phase.value}")
        cluster.phase = phase
        cluster.phase_since = now
        if phase in (Phase.READY, Phase.SLEEPING, Phase.DELETED, Phase.FAILED):
            # Устойчивая фаза достигнута: желаемое состояние этого поколения обработано.
            cluster.observed_generation = cluster.generation
            if phase is not Phase.FAILED:
                cluster.last_error = None
        metrics.PHASE_TRANSITIONS.labels(phase.value).inc()

    @staticmethod
    def _audit(
        session: Session,
        cluster: Cluster,
        action: str,
        outcome: str,
        now: datetime,
        detail: str | None = None,
    ) -> None:
        audit.record(
            session,
            tenant=cluster.tenant.external_id,
            subject=audit.SYSTEM_RECONCILER,
            action=action,
            resource_type="cluster",
            resource_id=str(cluster.id),
            decision="not_required",
            outcome=outcome,
            at=now,
            detail=detail,
        )


_ACTION_OF_PHASE: dict[Phase, str] = {
    Phase.UPDATING: "cluster.scale",
    Phase.SUSPENDING: "cluster.sleep",
    Phase.RESUMING: "cluster.wake",
}
