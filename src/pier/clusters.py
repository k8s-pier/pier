"""Кластеры: желаемое состояние и правила его изменения (K-06).

Модуль работает только с базой данных и не обращается к внешним системам. Любое
изменение желаемого состояния увеличивает счётчик поколения; цикл согласования видит,
что обработанное поколение отстаёт, и начинает работу.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import select, tuple_, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from pier import events, quotas
from pier.errors import (
    ClusterBusy,
    InvalidState,
    NameConflict,
    NotFound,
    QuotaExceeded,
    ValidationFailed,
)
from pier.models import Cluster, NodePool, Template, Tenant
from pier.phases import RETRIABLE, TERMINAL, TRANSITIONAL, DesiredState, Phase
from pier.providers import ProviderRegistry
from pier.providers.base import ClusterRef, ClusterSpec, NodeGroup, NodePoolSpec, PermanentError
from pier.resources import ResourceVector
from pier.templates import TemplateDefaults, TemplateLimits

# Какое действие стоит за повтором операции из фазы «ошибка».
RETRY_ACTIONS: dict[Phase, str] = {
    Phase.UPDATING: "cluster.scale",
    Phase.SUSPENDING: "cluster.sleep",
    Phase.RESUMING: "cluster.wake",
}


@dataclass(frozen=True)
class PoolRequest:
    name: str
    count: int
    flavor: str | None = None
    disk_gb: int | None = None


@dataclass(frozen=True)
class ClusterDraft:
    """Проверенное описание будущего кластера: то, что нужно для квоты и для записи."""

    template: Template
    name: str
    control_plane: NodeGroup
    pools: tuple[NodePoolSpec, ...]
    zone: str
    public_api: bool
    resources: ResourceVector
    ttl: timedelta | None


# --- Чтение ---


def ref_of(cluster: Cluster) -> ClusterRef:
    return ClusterRef(cluster_id=str(cluster.id), tenant_id=cluster.tenant.external_id)


def spec_of(cluster: Cluster) -> ClusterSpec:
    """Описание кластера для адаптера по записи в базе."""
    cp = cluster.control_plane
    return ClusterSpec(
        ref=ref_of(cluster),
        k8s_version=cluster.k8s_version,
        control_plane=NodeGroup(flavor=cp["flavor"], disk_gb=cp["disk_gb"], count=cp["count"]),
        node_pools=tuple(
            NodePoolSpec(name=p.name, flavor=p.flavor, disk_gb=p.disk_gb, count=p.desired_count)
            for p in cluster.node_pools
        ),
        zone=cluster.zone,
        public_api=cluster.public_api,
        labels={"pier/tenant": cluster.tenant.external_id, "pier/cluster": str(cluster.id)},
    )


def find_cluster(
    session: Session, tenant: str, cluster_id: uuid.UUID, *, lock: bool = False
) -> Cluster | None:
    """Кластер тенанта или None. С ``lock`` строка блокируется до конца транзакции."""
    query = (
        select(Cluster)
        .join(Tenant, Tenant.id == Cluster.tenant_id)
        .where(Cluster.id == cluster_id, Tenant.external_id == tenant)
    )
    if lock:
        query = query.with_for_update(of=Cluster).execution_options(populate_existing=True)
    return session.scalar(query)


def get_cluster(
    session: Session, tenant: str, cluster_id: uuid.UUID, *, lock: bool = False
) -> Cluster:
    """Кластер тенанта. Чужой кластер неотличим от несуществующего."""
    cluster = find_cluster(session, tenant, cluster_id, lock=lock)
    if cluster is None:
        raise NotFound("Кластер не найден")
    return cluster


def list_clusters(
    session: Session,
    tenant_id: uuid.UUID | None,
    *,
    limit: int = 50,
    after: tuple[datetime, uuid.UUID] | None = None,
    include_deleted: bool = False,
) -> Sequence[Cluster]:
    if tenant_id is None:
        return []
    query = select(Cluster).where(Cluster.tenant_id == tenant_id)
    if not include_deleted:
        query = query.where(Cluster.phase != Phase.DELETED)
    if after is not None:
        query = query.where(tuple_(Cluster.created_at, Cluster.id) > after)
    return session.scalars(query.order_by(Cluster.created_at, Cluster.id).limit(limit)).all()


def is_busy(cluster: Cluster) -> bool:
    """Идёт работа: переходная фаза или изменение ещё не доведено до конца."""
    if Phase(cluster.phase) in TRANSITIONAL:
        return True
    return cluster.phase != Phase.ERROR and cluster.generation != cluster.observed_generation


# --- Проверка параметров по шаблону ---


def prepare(
    providers: ProviderRegistry,
    template: Template,
    *,
    name: str,
    pools: Sequence[PoolRequest] | None,
    ttl: timedelta | None,
) -> ClusterDraft:
    """Собрать описание кластера из шаблона и запроса и проверить его по пределам."""
    if not template.active:
        raise ValidationFailed("Шаблон выключен")
    if template.provider not in providers:
        raise ValidationFailed(f"Провайдер {template.provider} не включён")
    adapter = providers.get(template.provider)
    defaults = TemplateDefaults.model_validate(template.defaults)
    limits = TemplateLimits.model_validate(template.limits)
    problems: list[str] = []

    default_pools = {p.name: p for p in defaults.node_pools}
    if pools is None:
        resolved = [
            NodePoolSpec(name=p.name, flavor=p.flavor, disk_gb=p.disk_gb, count=p.count)
            for p in defaults.node_pools
        ]
    else:
        names = [p.name for p in pools]
        if len(names) != len(set(names)):
            problems.append("имена узловых пулов повторяются")
        if not pools:
            problems.append("нужен хотя бы один узловой пул")
        resolved = []
        for pool in pools:
            base = default_pools.get(pool.name, defaults.node_pools[0])
            resolved.append(
                NodePoolSpec(
                    name=pool.name,
                    flavor=pool.flavor or base.flavor,
                    disk_gb=pool.disk_gb or base.disk_gb,
                    count=pool.count,
                )
            )
    problems.extend(_check_pools(resolved, limits))

    effective_ttl = ttl if ttl is not None else defaults.ttl
    problems.extend(_check_ttl(ttl, limits))
    if problems:
        raise ValidationFailed("; ".join(problems), violations=problems)

    control_plane = NodeGroup(
        flavor=defaults.control_plane.flavor,
        disk_gb=defaults.control_plane.disk_gb,
        count=defaults.control_plane.count,
    )
    spec = ClusterSpec(
        ref=ClusterRef(cluster_id="new", tenant_id=""),
        k8s_version=template.k8s_version,
        control_plane=control_plane,
        node_pools=tuple(resolved),
        zone=defaults.zone,
        public_api=defaults.public_api,
    )
    try:
        resources = adapter.resources_for(spec)
    except PermanentError as exc:
        raise ValidationFailed(str(exc)) from None
    return ClusterDraft(
        template=template,
        name=name,
        control_plane=control_plane,
        pools=tuple(resolved),
        zone=defaults.zone,
        public_api=defaults.public_api,
        resources=resources,
        ttl=effective_ttl,
    )


def _check_pools(pools: Sequence[NodePoolSpec], limits: TemplateLimits) -> list[str]:
    problems: list[str] = []
    if len(pools) > limits.max_node_pools:
        problems.append(f"узловых пулов больше {limits.max_node_pools}")
    for pool in pools:
        if not limits.min_nodes_per_pool <= pool.count <= limits.max_nodes_per_pool:
            problems.append(
                f"пул {pool.name}: число узлов должно быть от {limits.min_nodes_per_pool} "
                f"до {limits.max_nodes_per_pool}"
            )
        if limits.flavors and pool.flavor not in limits.flavors:
            problems.append(f"пул {pool.name}: типоразмер {pool.flavor} не разрешён шаблоном")
        if not limits.min_disk_gb <= pool.disk_gb <= limits.max_disk_gb:
            problems.append(
                f"пул {pool.name}: диск должен быть от {limits.min_disk_gb} "
                f"до {limits.max_disk_gb} ГБ"
            )
    return problems


def _check_ttl(ttl: timedelta | None, limits: TemplateLimits) -> list[str]:
    if ttl is None:
        return []
    if ttl <= timedelta(0):
        return ["срок жизни должен быть положительным"]
    if limits.max_ttl is not None and ttl > limits.max_ttl:
        return ["срок жизни больше разрешённого шаблоном"]
    return []


# --- Изменение желаемого состояния ---


def create_cluster(
    session: Session, *, tenant: Tenant | None, draft: ClusterDraft, subject: str, now: datetime
) -> Cluster:
    """Записать новый кластер в фазе «принят» и забронировать квоту в той же транзакции."""
    if tenant is None:
        # Тенанту ещё не выдавали квоту: предел нулевой.
        raise QuotaExceeded(
            "Тенанту не выдана квота",
            violations=[
                {"resource": r, "requested": req, "available": 0}
                for r, req, _ in draft.resources.exceeding(ResourceVector())
            ],
        )
    cluster = Cluster(
        id=uuid.uuid4(),
        tenant_id=tenant.id,
        tenant=tenant,
        template_id=draft.template.id,
        name=draft.name,
        provider=draft.template.provider,
        k8s_version=draft.template.k8s_version,
        control_plane={
            "count": draft.control_plane.count,
            "flavor": draft.control_plane.flavor,
            "disk_gb": draft.control_plane.disk_gb,
        },
        zone=draft.zone,
        public_api=draft.public_api,
        resources=draft.resources.as_dict(),
        desired_state=DesiredState.RUNNING,
        desired_reason="user",
        generation=1,
        observed_generation=0,
        phase=Phase.PENDING,
        phase_since=now,
        ttl_expires_at=now + draft.ttl if draft.ttl else None,
        ttl_set_by=subject if draft.ttl else None,
        ttl_set_at=now if draft.ttl else None,
        created_by=subject,
        created_at=now,
        node_pools=[
            NodePool(name=p.name, flavor=p.flavor, disk_gb=p.disk_gb, desired_count=p.count)
            for p in draft.pools
        ],
    )
    # Сначала блокировка тенанта, затем запись и проверка квоты: порядок одинаков для
    # всех запросов тенанта.
    quotas.lock_tenant(session, tenant.id)
    session.add(cluster)
    try:
        with session.begin_nested():
            session.flush()
    except IntegrityError:
        raise NameConflict(f"Кластер с именем {draft.name} уже есть в тенанте") from None
    quotas.reserve(session, tenant.id, cluster.id, draft.resources)
    return cluster


def _require_ready(cluster: Cluster) -> None:
    phase = Phase(cluster.phase)
    if phase in TRANSITIONAL:
        raise ClusterBusy(f"Кластер в фазе {phase.value}")
    if phase is not Phase.READY:
        raise InvalidState(f"Действие доступно в фазе ready, текущая фаза {phase.value}")
    if is_busy(cluster):
        raise ClusterBusy("Предыдущее изменение ещё выполняется")


def _begin(cluster: Cluster, phase: Phase, now: datetime) -> None:
    """Принять изменение: новое поколение и сразу переходная фаза.

    Фаза меняется в той же транзакции, что и желаемое состояние, поэтому после ответа
    202 клиент видит кластер уже в переходной фазе, а не в прежней устойчивой.
    """
    cluster.generation += 1
    cluster.phase = phase
    cluster.phase_since = now
    cluster.last_error = None
    cluster.error_phase = None


def request_scale(
    session: Session,
    providers: ProviderRegistry,
    cluster: Cluster,
    counts: dict[str, int],
    *,
    now: datetime,
) -> bool:
    """Изменить число узлов в пулах. Возвращает False, если менять нечего.

    Увеличение бронирует разницу в квоте сразу. Уменьшение освобождает квоту только
    после того, как цикл согласования подтвердит, что узлы убраны.
    """
    _require_ready(cluster)
    pools = {p.name: p for p in cluster.node_pools}
    unknown = sorted(set(counts) - set(pools))
    if unknown:
        raise ValidationFailed(f"В кластере нет пулов: {', '.join(unknown)}")
    template = session.get(Template, cluster.template_id)
    limits = TemplateLimits.model_validate(template.limits if template else {})
    problems = [
        f"пул {name}: число узлов должно быть от {limits.min_nodes_per_pool} "
        f"до {limits.max_nodes_per_pool}"
        for name, count in counts.items()
        if not limits.min_nodes_per_pool <= count <= limits.max_nodes_per_pool
    ]
    if problems:
        raise ValidationFailed("; ".join(problems), violations=problems)
    if all(pools[name].desired_count == count for name, count in counts.items()):
        return False

    old_total = cluster.resource_vector()
    for name, count in counts.items():
        pools[name].desired_count = count
    new_total = providers.get(cluster.provider).resources_for(spec_of(cluster))
    quotas.reserve(session, cluster.tenant_id, cluster.id, (new_total - old_total).positive_part())
    cluster.resources = new_total.as_dict()
    cluster.desired_reason = "user"
    _begin(cluster, Phase.UPDATING, now)
    # Набор оплачиваемых ресурсов меняется с этого момента.
    events.record_lifecycle(session, cluster, "scaled", at=now)
    session.flush()
    return True


def request_sleep(
    providers: ProviderRegistry, cluster: Cluster, *, now: datetime, reason: str = "user"
) -> None:
    _require_ready(cluster)
    if not providers.get(cluster.provider).capabilities().suspend:
        raise ValidationFailed("Провайдер не умеет усыплять кластеры")
    cluster.desired_state = DesiredState.SLEEPING
    cluster.desired_reason = reason
    _begin(cluster, Phase.SUSPENDING, now)


def request_wake(cluster: Cluster, *, now: datetime, reason: str = "user") -> None:
    """Разбудить спящий кластер или кластер, который не удалось усыпить."""
    phase = Phase(cluster.phase)
    failed_suspend = phase is Phase.ERROR and cluster.error_phase == Phase.SUSPENDING
    if phase in TRANSITIONAL:
        raise ClusterBusy(f"Кластер в фазе {phase.value}")
    if phase is not Phase.SLEEPING and not failed_suspend:
        raise InvalidState(f"Разбудить можно спящий кластер, текущая фаза {phase.value}")
    if phase is Phase.SLEEPING and is_busy(cluster):
        raise ClusterBusy("Предыдущее изменение ещё выполняется")
    cluster.desired_state = DesiredState.RUNNING
    cluster.desired_reason = reason
    _begin(cluster, Phase.RESUMING, now)


def request_retry(cluster: Cluster, *, now: datetime) -> Phase:
    """Повторить операцию, на которой кластер попал в фазу «ошибка»."""
    if cluster.phase != Phase.ERROR:
        raise InvalidState(f"Повтор доступен в фазе error, текущая фаза {cluster.phase}")
    target = Phase(cluster.error_phase or Phase.UPDATING)
    if target not in RETRIABLE:
        raise InvalidState("Операцию нельзя повторить")
    _begin(cluster, target, now)
    return target


def retry_action(cluster: Cluster) -> str:
    return RETRY_ACTIONS.get(Phase(cluster.error_phase or Phase.UPDATING), "cluster.scale")


def request_delete(cluster: Cluster, *, now: datetime, reason: str = "user") -> bool:
    """Запросить удаление. Необратимо. Возвращает False, если удаление уже запрошено."""
    phase = Phase(cluster.phase)
    if phase in TERMINAL or phase is Phase.CLEANING_UP:
        raise InvalidState(f"Кластер в фазе {phase.value} удалить нельзя")
    if cluster.desired_state == DesiredState.DELETED:
        return False
    cluster.desired_state = DesiredState.DELETED
    cluster.desired_reason = reason
    _begin(cluster, Phase.DELETING, now)
    return True


def set_ttl(
    session: Session, cluster: Cluster, ttl: timedelta | None, *, subject: str, now: datetime
) -> None:
    """Задать или убрать срок жизни. Срок отсчитывается от момента настройки."""
    if Phase(cluster.phase) in TERMINAL or cluster.desired_state == DesiredState.DELETED:
        raise InvalidState("Кластер удалён или удаляется")
    template = session.get(Template, cluster.template_id)
    limits = TemplateLimits.model_validate(template.limits if template else {})
    problems = _check_ttl(ttl, limits)
    if problems:
        raise ValidationFailed("; ".join(problems), violations=problems)
    cluster.ttl_expires_at = now + ttl if ttl else None
    cluster.ttl_set_by = subject if ttl else None
    cluster.ttl_set_at = now if ttl else None
    cluster.ttl_warned_at = None


def mark_kubeconfig_issued(session: Session, cluster_id: uuid.UUID, now: datetime) -> bool:
    """Отметить выдачу kubeconfig условным обновлением.

    Из двух одновременных запросов отметку поставит один. Возвращает True тому, кому
    это удалось.
    """
    result = session.execute(
        update(Cluster)
        .where(Cluster.id == cluster_id, Cluster.kubeconfig_issued_at.is_(None))
        .values(kubeconfig_issued_at=now)
    )
    return bool(result.rowcount == 1)  # type: ignore[attr-defined]


# --- Для планировщика и цикла согласования ---


def ids_needing_work(session: Session) -> Sequence[uuid.UUID]:
    """Кластеры, над которыми есть работа: переходная фаза или отстающее поколение."""
    return session.scalars(
        select(Cluster.id).where(
            Cluster.phase.notin_([Phase.FAILED, Phase.DELETED, Phase.ERROR]),
            (Cluster.phase.in_([p.value for p in TRANSITIONAL]))
            | (Cluster.generation != Cluster.observed_generation),
        )
    ).all()


def expired(session: Session, now: datetime) -> Sequence[Cluster]:
    """Кластеры с истёкшим сроком жизни, удаление которых ещё не запрошено."""
    return session.scalars(
        select(Cluster)
        .where(
            Cluster.ttl_expires_at.is_not(None),
            Cluster.ttl_expires_at <= now,
            Cluster.desired_state != DesiredState.DELETED,
            Cluster.phase.notin_([Phase.FAILED, Phase.DELETED, Phase.CLEANING_UP]),
        )
        .with_for_update(skip_locked=True, of=Cluster)
    ).all()


def expiring(session: Session, now: datetime, lead: timedelta) -> Sequence[Cluster]:
    """Кластеры, до удаления которых по сроку жизни осталось не больше ``lead`` и о
    которых платформу ещё не предупреждали."""
    return session.scalars(
        select(Cluster)
        .where(
            Cluster.ttl_expires_at.is_not(None),
            Cluster.ttl_expires_at > now,
            Cluster.ttl_expires_at <= now + lead,
            Cluster.ttl_warned_at.is_(None),
            Cluster.desired_state != DesiredState.DELETED,
            Cluster.phase.notin_([Phase.FAILED, Phase.DELETED]),
        )
        .with_for_update(of=Cluster, skip_locked=True)
    ).all()


def describe(cluster: Cluster) -> dict[str, Any]:
    """Свойства кластера для запроса решения о правах."""
    return {"name": cluster.name, "provider": cluster.provider}


__all__ = [
    "ClusterDraft",
    "PoolRequest",
    "create_cluster",
    "describe",
    "expired",
    "expiring",
    "find_cluster",
    "get_cluster",
    "ids_needing_work",
    "is_busy",
    "list_clusters",
    "mark_kubeconfig_issued",
    "prepare",
    "ref_of",
    "request_delete",
    "request_retry",
    "request_scale",
    "request_sleep",
    "request_wake",
    "retry_action",
    "set_ttl",
    "spec_of",
]
