"""Интерфейс адаптера провайдера (K-08).

Интерфейс задаёт сервис, а не облако: в нём нет понятий Cluster API или конкретного
провайдера. Все операции идемпотентны и не ждут завершения, готовность проверяется
чтением статуса.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Protocol, runtime_checkable

from pier.resources import ResourceVector

# --- Типы данных ---


@dataclass(frozen=True)
class ClusterRef:
    """Указатель на кластер. Имена в облаке адаптер строит из идентификатора."""

    cluster_id: str
    tenant_id: str


@dataclass(frozen=True)
class NodeGroup:
    flavor: str
    disk_gb: int
    count: int


@dataclass(frozen=True)
class NodePoolSpec:
    name: str
    flavor: str
    disk_gb: int
    count: int


@dataclass(frozen=True)
class ClusterSpec:
    """Полное описание желаемого кластера."""

    ref: ClusterRef
    k8s_version: str
    control_plane: NodeGroup
    node_pools: tuple[NodePoolSpec, ...]
    zone: str
    public_api: bool = False
    labels: dict[str, str] = field(default_factory=dict)


class InfraState(StrEnum):
    ABSENT = "absent"
    PROVISIONING = "provisioning"
    RUNNING = "running"
    SUSPENDING = "suspending"
    SUSPENDED = "suspended"
    RESUMING = "resuming"
    DELETING = "deleting"
    FAILED = "failed"


@dataclass(frozen=True)
class NodePoolStatus:
    name: str
    desired: int
    ready: int


@dataclass(frozen=True)
class ClusterStatus:
    state: InfraState
    control_plane_ready: bool = False
    control_plane_nodes_ready: int = 0
    node_pools: tuple[NodePoolStatus, ...] = ()
    k8s_version: str | None = None
    api_endpoint: str | None = None
    message: str | None = None

    def nodes_ready(self) -> bool:
        """Управляющие узлы работают и все пулы набрали желаемое число узлов."""
        return (
            self.state is InfraState.RUNNING
            and self.control_plane_ready
            and all(p.ready == p.desired for p in self.node_pools)
        )


@dataclass(frozen=True)
class Capabilities:
    suspend: bool
    upgrade: bool
    volume_snapshots: bool
    volume_file_backup: bool
    public_api_endpoint: bool
    capacity_check: bool
    price_source: str  # "billing_api" или "file"


@dataclass(frozen=True)
class Flavor:
    name: str
    vcpu: int
    ram_gb: int


@dataclass(frozen=True)
class ProviderOptions:
    flavors: tuple[Flavor, ...]
    k8s_versions: tuple[str, ...]
    zones: tuple[str, ...]
    disk_types: tuple[str, ...]

    def flavor(self, name: str) -> Flavor | None:
        return next((f for f in self.flavors if f.name == name), None)


@dataclass(frozen=True)
class PriceItem:
    resource: str  # "vcpu", "ram_gb", "disk_gb.ssd", "load_balancer", "public_ip"
    unit: str  # "hour"
    price: Decimal


@dataclass(frozen=True)
class PriceCatalog:
    provider: str
    currency: str
    valid_from: datetime
    source: str
    items: tuple[PriceItem, ...]


@dataclass(frozen=True)
class CleanupStatus:
    done: bool
    remaining: int = 0


# --- Ошибки ---


class ProviderError(Exception):
    """Общий предок ошибок адаптера."""


class TransientError(ProviderError):
    """Временная ошибка: повтор может помочь."""


class PermanentError(ProviderError):
    """Повтор не поможет."""


class CapacityError(PermanentError):
    """В облаке не хватает ресурсов."""


class NotSupportedError(ProviderError):
    """Провайдер этого не умеет. Сервис проверяет возможности заранее."""


# --- Интерфейс ---


@runtime_checkable
class ProviderAdapter(Protocol):
    name: str

    # Возможности и справочники
    def capabilities(self) -> Capabilities: ...

    def list_options(self) -> ProviderOptions: ...

    def resources_for(self, spec: ClusterSpec) -> ResourceVector: ...

    def get_capacity(self) -> ResourceVector | None: ...

    def get_price_catalog(self) -> PriceCatalog: ...

    # Жизненный цикл кластера
    def apply_cluster(self, spec: ClusterSpec) -> None: ...

    def get_status(self, ref: ClusterRef) -> ClusterStatus: ...

    def suspend_cluster(self, ref: ClusterRef) -> None: ...

    def resume_cluster(self, ref: ClusterRef) -> None: ...

    def delete_cluster(self, ref: ClusterRef) -> None: ...

    def cleanup_cluster_resources(self, ref: ClusterRef) -> CleanupStatus: ...

    # Доступ
    def get_kubeconfig(self, ref: ClusterRef) -> str: ...


def conditional_price_catalog(provider: str) -> PriceCatalog:
    """Условные цены для адаптеров без настоящего облака: разработка, тесты, демонстрация."""
    return PriceCatalog(
        provider=provider,
        currency="RUB",
        valid_from=datetime(2026, 1, 1, tzinfo=UTC),
        source="file",
        items=(
            PriceItem("vcpu", "hour", Decimal("0.90")),
            PriceItem("ram_gb", "hour", Decimal("0.24")),
            PriceItem("disk_gb", "hour", Decimal("0.01")),
            PriceItem("load_balancers", "hour", Decimal("1.50")),
            PriceItem("public_ips", "hour", Decimal("0.25")),
            PriceItem("clusters", "hour", Decimal("0")),
        ),
    )


def resources_from_flavors(spec: ClusterSpec, options: ProviderOptions) -> ResourceVector:
    """Обычный перевод описания кластера в единицы квоты.

    Считаются все узлы вместе с управляющими, балансировщик API, публичный адрес
    и сам кластер как единица. Неизвестный типоразмер даёт ``PermanentError``.
    """

    def group(flavor_name: str, disk_gb: int, count: int) -> ResourceVector:
        flavor = options.flavor(flavor_name)
        if flavor is None:
            raise PermanentError(f"неизвестный типоразмер: {flavor_name}")
        return ResourceVector(
            vcpu=flavor.vcpu * count, ram_gb=flavor.ram_gb * count, disk_gb=disk_gb * count
        )

    total = group(spec.control_plane.flavor, spec.control_plane.disk_gb, spec.control_plane.count)
    for pool in spec.node_pools:
        total = total + group(pool.flavor, pool.disk_gb, pool.count)
    return total + ResourceVector(
        load_balancers=1, public_ips=1 if spec.public_api else 0, clusters=1
    )
