"""Резервные копии (K-11, F-08): политика, копия вручную, восстановление.

Сервис данные не копирует. Работу выполняет исполнитель копий (``BackupEngine``): для
настоящих кластеров это Velero внутри кластера, для разработки и тестов исполнитель в
памяти. Модуль ведёт учёт: что запрошено, в каком состоянии, из какого описания
кластера сделана копия.

Запрос API только записывает намерение. С исполнителем работает ``advance``: его
вызывает фоновая задача, каждый вызов продвигает копии и восстановления на один шаг.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol

from croniter import croniter
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from pier import clusters, events, schedules
from pier.errors import InvalidState, NotFound, ValidationFailed
from pier.models import Backup, BackupPolicy, Cluster, Restore, SleepSchedule, Template, Tenant
from pier.phases import TERMINAL, Phase
from pier.providers import ProviderRegistry
from pier.providers.base import ClusterRef

log = logging.getLogger(__name__)

EnginePhase = Literal["in_progress", "completed", "partially_failed", "failed"]
VOLUME_MODES = ("none", "csi", "files")
DEFAULT_RETENTION_DAYS = 14
# Сколько срабатываний расписания копий просматривается при сравнении с окнами сна.
_MAX_FIRES = 2000


# --- Исполнитель копий ---


@dataclass(frozen=True)
class EngineState:
    phase: EnginePhase
    error: str | None = None


@dataclass(frozen=True)
class PolicySpec:
    schedule: str
    retention: timedelta
    volume_mode: str


class EngineError(Exception):
    """Исполнитель не смог выполнить запрос. Попытка будет повторена."""


class BackupEngine(Protocol):
    """Что сервису нужно от исполнителя копий. Операции идемпотентны."""

    def apply_policy(self, cluster: ClusterRef, policy: PolicySpec | None) -> None:
        """Задать или убрать расписание копий в кластере."""

    def start_backup(self, cluster: ClusterRef, name: str, *, retention: timedelta) -> None: ...

    def backup_state(self, cluster: ClusterRef, name: str) -> EngineState: ...

    def delete_backup(self, name: str) -> None:
        """Удалить копию из хранилища. Кластер, с которого она снята, может уже не существовать."""

    def start_restore(self, target: ClusterRef, backup: str, name: str) -> None: ...

    def restore_state(self, target: ClusterRef, name: str) -> EngineState: ...


@dataclass
class FakeBackupEngine:
    """Исполнитель в памяти: для разработки и тестов.

    Копия и восстановление завершаются через ``settle_ticks`` опросов состояния.
    Неудачи задаются заранее: имя операции в ``fail`` даёт состояние «не удалось»,
    ``down`` делает исполнитель недоступным.
    """

    settle_ticks: int = 0
    down: bool = False
    fail: set[str] = field(default_factory=set)
    policies: dict[str, PolicySpec] = field(default_factory=dict)
    backups: dict[str, int] = field(default_factory=dict)
    restores: dict[str, tuple[str, str, int]] = field(default_factory=dict)
    deleted: list[str] = field(default_factory=list)

    def _check(self) -> None:
        if self.down:
            raise EngineError("исполнитель копий недоступен")

    def apply_policy(self, cluster: ClusterRef, policy: PolicySpec | None) -> None:
        self._check()
        if policy is None:
            self.policies.pop(cluster.cluster_id, None)
        else:
            self.policies[cluster.cluster_id] = policy

    def start_backup(self, cluster: ClusterRef, name: str, *, retention: timedelta) -> None:
        self._check()
        self.backups.setdefault(name, self.settle_ticks)

    def backup_state(self, cluster: ClusterRef, name: str) -> EngineState:
        self._check()
        return self._state(name, self.backups)

    def delete_backup(self, name: str) -> None:
        self._check()
        self.backups.pop(name, None)
        self.deleted.append(name)

    def start_restore(self, target: ClusterRef, backup: str, name: str) -> None:
        self._check()
        if backup not in self.backups:
            raise EngineError(f"копии {backup} нет в хранилище")
        self.restores.setdefault(name, (target.cluster_id, backup, self.settle_ticks))

    def restore_state(self, target: ClusterRef, name: str) -> EngineState:
        self._check()
        cluster_id, backup, left = self.restores[name]
        if name in self.fail:
            return EngineState("failed", "восстановление не удалось")
        if left > 0:
            self.restores[name] = (cluster_id, backup, left - 1)
            return EngineState("in_progress")
        return EngineState("completed")

    def _state(self, name: str, store: dict[str, int]) -> EngineState:
        if name in self.fail:
            return EngineState("failed", "копия не удалась")
        if store[name] > 0:
            store[name] -= 1
            return EngineState("in_progress")
        return EngineState("completed")


def build_engine(name: str) -> BackupEngine:
    if name == "fake":
        return FakeBackupEngine()
    raise ValueError(f"неизвестный исполнитель копий: {name}")


# --- Политика ---


def _parse_cron(expression: str) -> None:
    if len(expression.split()) != 5 or not croniter.is_valid(expression):
        problem = "расписание задаётся пятью полями cron, например 0 2 * * *"
        raise ValidationFailed(problem, violations=[problem])


def sleep_conflict(cron: str, schedule: SleepSchedule | None, now: datetime) -> str | None:
    """Предупреждение, если каждая копия по расписанию приходится на окно сна.

    Это не ошибка: пропущенная копия делается после пробуждения. Расписание копий
    считается в UTC, просматривается ближайшая неделя.
    """
    if schedule is None or not schedule.enabled:
        return None
    end = now + timedelta(days=7)
    asleep = schedules.sleep_intervals(
        schedules.parse_windows(schedule.windows), schedules.zone(schedule.timezone), now, end
    )
    fires = croniter(cron, now.astimezone(UTC))
    seen = 0
    while seen < _MAX_FIRES:
        at = fires.get_next(datetime)
        if at > end:
            break
        seen += 1
        if not any(start <= at < stop for start, stop in asleep):
            return None
    if seen == 0:
        return None
    return (
        "Все копии по расписанию приходятся на окна сна: копия будет сделана после "
        "пробуждения кластера"
    )


def find_policy(session: Session, cluster_id: uuid.UUID) -> BackupPolicy | None:
    return session.get(BackupPolicy, cluster_id)


def set_policy(
    session: Session,
    cluster: Cluster,
    *,
    schedule: str,
    retention_days: int,
    volume_mode: str,
    verify_enabled: bool,
    backup_before_delete: bool,
    subject: str,
    now: datetime,
) -> BackupPolicy:
    if Phase(cluster.phase) in TERMINAL:
        raise InvalidState("Кластер удалён")
    _parse_cron(schedule)
    problems = []
    if volume_mode not in VOLUME_MODES:
        problems.append(f"способ копирования томов: {', '.join(VOLUME_MODES)}")
    elif volume_mode != "none":
        problems.append("копирование данных томов пока не поддерживается")
    if verify_enabled:
        problems.append("проверка восстановимости пока не поддерживается")
    if backup_before_delete:
        problems.append("копия перед удалением пока не поддерживается")
    if problems:
        raise ValidationFailed("; ".join(problems), violations=problems)
    policy = find_policy(session, cluster.id)
    if policy is None:
        policy = BackupPolicy(cluster_id=cluster.id)
        session.add(policy)
    policy.schedule = schedule
    policy.retention_days = retention_days
    policy.volume_mode = volume_mode
    policy.verify_enabled = verify_enabled
    policy.backup_before_delete = backup_before_delete
    policy.set_by = subject
    policy.set_at = now
    # Расписание в кластере задаст фоновая задача.
    policy.applied_at = None
    session.flush()
    return policy


# --- Копии ---


def snapshot_of(cluster: Cluster) -> dict[str, Any]:
    """Описание кластера на момент копии: по нему создаётся такой же при восстановлении."""
    return {
        "name": cluster.name,
        "template_id": str(cluster.template_id),
        "provider": cluster.provider,
        "k8s_version": cluster.k8s_version,
        "node_pools": [
            {"name": p.name, "flavor": p.flavor, "disk_gb": p.disk_gb, "count": p.desired_count}
            for p in cluster.node_pools
        ],
    }


def request_backup(
    session: Session, cluster: Cluster, *, subject: str, now: datetime, origin: str = "manual"
) -> Backup:
    """Запросить копию. Спящий кластер скопировать нельзя: его API остановлен."""
    if cluster.phase != Phase.READY:
        raise InvalidState(f"Копия делается в фазе ready, текущая фаза {cluster.phase}")
    policy = find_policy(session, cluster.id)
    retention = policy.retention_days if policy else DEFAULT_RETENTION_DAYS
    backup = Backup(
        id=uuid.uuid4(),
        cluster_id=cluster.id,
        tenant_id=cluster.tenant_id,
        origin=origin,
        status="pending",
        cluster_snapshot=snapshot_of(cluster),
        includes_volumes=False,
        expires_at=now + timedelta(days=retention),
        created_by=subject,
        created_at=now,
    )
    session.add(backup)
    session.flush()
    return backup


def list_backups(session: Session, cluster_id: uuid.UUID) -> Sequence[Backup]:
    return session.scalars(
        select(Backup)
        .where(Backup.cluster_id == cluster_id, Backup.status != "deleted")
        .order_by(Backup.created_at.desc(), Backup.id)
    ).all()


def find_backup(
    session: Session, tenant: str, backup_id: uuid.UUID, *, lock: bool = False
) -> Backup | None:
    query = (
        select(Backup)
        .join(Tenant, Tenant.id == Backup.tenant_id)
        .where(Backup.id == backup_id, Tenant.external_id == tenant)
    )
    if lock:
        query = query.with_for_update(of=Backup)
    return session.scalar(query)


def get_backup(
    session: Session, tenant: str, backup_id: uuid.UUID, *, lock: bool = False
) -> Backup:
    backup = find_backup(session, tenant, backup_id, lock=lock)
    if backup is None or backup.status == "deleted":
        raise NotFound("Копия не найдена")
    return backup


def request_delete(backup: Backup) -> bool:
    """Запросить удаление копии. Возвращает False, если оно уже запрошено."""
    if backup.status == "deleting":
        return False
    if backup.status in ("pending", "in_progress"):
        raise InvalidState("Копия ещё выполняется")
    backup.status = "deleting"
    return True


# --- Восстановление ---


@dataclass(frozen=True)
class RestorePlan:
    """Что нужно для восстановления в новый кластер: по нему проверяются права и квота."""

    draft: clusters.ClusterDraft


def plan_new_cluster(
    session: Session, providers: ProviderRegistry, backup: Backup, name: str
) -> RestorePlan:
    """Описание нового кластера по снимку из копии."""
    snapshot = backup.cluster_snapshot
    template = session.get(Template, uuid.UUID(snapshot["template_id"]))
    if template is None:
        raise ValidationFailed("Шаблон, по которому создан исходный кластер, удалён")
    pools = [
        clusters.PoolRequest(p["name"], p["count"], p["flavor"], p["disk_gb"])
        for p in snapshot["node_pools"]
    ]
    return RestorePlan(clusters.prepare(providers, template, name=name, pools=pools, ttl=None))


def _require_restorable(backup: Backup) -> None:
    if backup.status != "completed":
        raise InvalidState(f"Восстановить можно из завершённой копии, состояние {backup.status}")


def request_restore_new(
    session: Session, backup: Backup, plan: RestorePlan, *, subject: str, now: datetime
) -> Restore:
    """Создать новый кластер по снимку и запросить восстановление в него."""
    _require_restorable(backup)
    tenant = session.get(Tenant, backup.tenant_id)
    cluster = clusters.create_cluster(
        session, tenant=tenant, draft=plan.draft, subject=subject, now=now
    )
    return _add_restore(session, backup, cluster, "new", subject, now)


def request_restore_existing(
    session: Session, backup: Backup, target: Cluster, *, subject: str, now: datetime
) -> Restore:
    _require_restorable(backup)
    if target.tenant_id != backup.tenant_id:
        raise NotFound("Кластер не найден")
    if target.phase != Phase.READY:
        raise InvalidState(f"Восстановление идёт в кластер в фазе ready, фаза {target.phase}")
    return _add_restore(session, backup, target, "existing", subject, now)


def _add_restore(
    session: Session, backup: Backup, target: Cluster, kind: str, subject: str, now: datetime
) -> Restore:
    restore = Restore(
        id=uuid.uuid4(),
        backup_id=backup.id,
        tenant_id=backup.tenant_id,
        target_cluster_id=target.id,
        target=kind,
        status="pending",
        created_by=subject,
        created_at=now,
    )
    session.add(restore)
    session.flush()
    return restore


def get_restore(session: Session, tenant: str, restore_id: uuid.UUID) -> Restore:
    restore = session.scalar(
        select(Restore)
        .join(Tenant, Tenant.id == Restore.tenant_id)
        .where(Restore.id == restore_id, Tenant.external_id == tenant)
    )
    if restore is None:
        raise NotFound("Восстановление не найдено")
    return restore


# --- Фоновая работа ---


@dataclass
class Progress:
    backups: int = 0
    restores: int = 0
    policies: int = 0


def advance(sessions: sessionmaker[Session], engine: BackupEngine, now: datetime) -> Progress:
    """Продвинуть на шаг всё, что ждёт исполнителя. Возвращает число изменений."""
    progress = Progress()
    with sessions() as session:
        policy_ids = list(
            session.scalars(
                select(BackupPolicy.cluster_id).where(BackupPolicy.applied_at.is_(None))
            )
        )
        backup_ids = list(
            session.scalars(
                select(Backup.id).where(
                    Backup.status.in_(["pending", "in_progress", "deleting"])
                    | ((Backup.status == "completed") & (Backup.expires_at <= now))
                )
            )
        )
        restore_ids = list(
            session.scalars(
                select(Restore.id).where(Restore.status.in_(["pending", "in_progress"]))
            )
        )
    # Каждая запись в своей транзакции: сбой одной не задерживает остальные.
    for cluster_id in policy_ids:
        progress.policies += _guarded(
            sessions, lambda s, i=cluster_id: _apply_policy(s, engine, i, now)
        )
    for backup_id in backup_ids:
        progress.backups += _guarded(
            sessions, lambda s, i=backup_id: _advance_backup(s, engine, i, now)
        )
    for restore_id in restore_ids:
        progress.restores += _guarded(
            sessions, lambda s, i=restore_id: _advance_restore(s, engine, i, now)
        )
    return progress


def _guarded(sessions: sessionmaker[Session], step: Any) -> int:
    try:
        with sessions.begin() as session:
            return 1 if step(session) else 0
    except EngineError as exc:
        log.warning("исполнитель копий: %s", exc)
        return 0


def _apply_policy(
    session: Session, engine: BackupEngine, cluster_id: uuid.UUID, now: datetime
) -> bool:
    policy = session.get(BackupPolicy, cluster_id, with_for_update=True)
    cluster = session.get(Cluster, cluster_id)
    if policy is None or cluster is None or policy.applied_at is not None:
        return False
    if cluster.phase != Phase.READY:
        return False  # кластер ещё создаётся или спит: расписание будет задано позже
    engine.apply_policy(
        clusters.ref_of(cluster),
        PolicySpec(policy.schedule, timedelta(days=policy.retention_days), policy.volume_mode),
    )
    policy.applied_at = now
    return True


def _fail_backup(session: Session, backup: Backup, error: str, now: datetime) -> None:
    backup.status = "failed"
    backup.error = error
    backup.finished_at = now
    tenant = session.get(Tenant, backup.tenant_id)
    events.emit(
        session,
        tenant=tenant.external_id if tenant else "",
        event_type="backup.failed",
        data={"backup_id": str(backup.id), "cluster_id": str(backup.cluster_id), "error": error},
        at=now,
    )


def _advance_backup(
    session: Session, engine: BackupEngine, backup_id: uuid.UUID, now: datetime
) -> bool:
    backup = session.get(Backup, backup_id, with_for_update=True)
    if backup is None:
        return False
    name = str(backup.id)
    if backup.status == "deleting" or (backup.status == "completed" and backup.expires_at <= now):
        engine.delete_backup(name)
        backup.status = "deleted"
        return True
    cluster = session.get(Cluster, backup.cluster_id)
    if cluster is None or cluster.phase != Phase.READY:
        _fail_backup(session, backup, "кластер перестал быть готовым во время копии", now)
        return True
    ref = clusters.ref_of(cluster)
    if backup.status == "pending":
        engine.start_backup(ref, name, retention=backup.expires_at - now)
        backup.status = "in_progress"
        backup.started_at = now
        return True
    state = engine.backup_state(ref, name)
    if state.phase == "in_progress":
        return False
    if state.phase == "failed":
        _fail_backup(session, backup, state.error or "копия не удалась", now)
    else:
        backup.status = state.phase
        backup.error = state.error
        backup.finished_at = now
    return True


def _finish_restore(
    session: Session, restore: Restore, status: str, error: str | None, now: datetime
) -> None:
    restore.status = status
    restore.error = error
    restore.finished_at = now
    tenant = session.get(Tenant, restore.tenant_id)
    events.emit(
        session,
        tenant=tenant.external_id if tenant else "",
        event_type=f"restore.{status}",
        data={
            "restore_id": str(restore.id),
            "backup_id": str(restore.backup_id),
            "cluster_id": str(restore.target_cluster_id),
            **({"error": error} if error else {}),
        },
        at=now,
    )


def _advance_restore(
    session: Session, engine: BackupEngine, restore_id: uuid.UUID, now: datetime
) -> bool:
    restore = session.get(Restore, restore_id, with_for_update=True)
    if restore is None:
        return False
    target = session.get(Cluster, restore.target_cluster_id)
    if target is None or Phase(target.phase) in TERMINAL or target.phase == Phase.ERROR:
        _finish_restore(session, restore, "failed", "целевой кластер недоступен", now)
        return True
    if target.phase != Phase.READY:
        return False  # новый кластер ещё создаётся
    ref = clusters.ref_of(target)
    name = str(restore.id)
    if restore.status == "pending":
        engine.start_restore(ref, str(restore.backup_id), name)
        restore.status = "in_progress"
        restore.started_at = now
        return True
    state = engine.restore_state(ref, name)
    if state.phase == "in_progress":
        return False
    if state.phase == "completed":
        _finish_restore(session, restore, "completed", None, now)
    else:
        _finish_restore(session, restore, "failed", state.error or "восстановление не удалось", now)
    return True
