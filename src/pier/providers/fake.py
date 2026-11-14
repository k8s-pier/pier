"""Адаптер без внешних систем: для разработки и тестов.

Кластеры существуют только в памяти процесса. Переходы занимают заданное число чтений
статуса (``settle_ticks``), ошибки задаются заранее через ``fail_next``. Так можно
проверять цикл согласования без Kubernetes и облака.

Состояние не разделяется между процессами: для ручной проверки исполнитель запускается
одним процессом (``--pool solo``).
"""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal

from pier.providers.base import (
    Capabilities,
    CleanupStatus,
    ClusterRef,
    ClusterSpec,
    ClusterStatus,
    Flavor,
    InfraState,
    NodePoolStatus,
    PermanentError,
    PriceCatalog,
    PriceItem,
    ProviderOptions,
    resources_from_flavors,
)
from pier.resources import ResourceVector

DEFAULT_OPTIONS = ProviderOptions(
    flavors=(
        Flavor("2vcpu-4gb", 2, 4),
        Flavor("4vcpu-8gb", 4, 8),
        Flavor("8vcpu-16gb", 8, 16),
    ),
    k8s_versions=("1.31", "1.35"),
    zones=("zone-a", "zone-b"),
    disk_types=("ssd",),
)


@dataclass
class _FakeCluster:
    spec: ClusterSpec
    state: InfraState
    # Сколько чтений статуса осталось до завершения текущего перехода.
    ticks_left: int
    target: InfraState
    ready: dict[str, int]
    control_plane_ready: bool = False


class FakeAdapter:
    name = "fake"

    def __init__(
        self,
        *,
        settle_ticks: int = 0,
        options: ProviderOptions = DEFAULT_OPTIONS,
        suspend: bool = True,
        name: str = "fake",
    ) -> None:
        self.name = name
        self.settle_ticks = settle_ticks
        self._options = options
        self._suspend = suspend
        self._clusters: dict[str, _FakeCluster] = {}
        self._failures: dict[str, deque[Exception]] = defaultdict(deque)
        # Если True, переходы не завершаются: проверка предельного времени фазы.
        self.stuck = False
        self.calls: list[tuple[str, str]] = []

    # --- Управление из тестов ---

    def fail_next(self, operation: str, error: Exception, times: int = 1) -> None:
        """Следующие ``times`` вызовов операции завершатся указанной ошибкой."""
        self._failures[operation].extend([error] * times)

    def exists(self, cluster_id: str) -> bool:
        return cluster_id in self._clusters

    def _enter(self, operation: str, cluster_id: str) -> None:
        self.calls.append((operation, cluster_id))
        if self._failures[operation]:
            raise self._failures[operation].popleft()

    def _begin(self, cluster: _FakeCluster, transitional: InfraState, target: InfraState) -> None:
        cluster.target = target
        if self.settle_ticks == 0 and not self.stuck:
            self._finish(cluster)
        else:
            cluster.state = transitional
            cluster.ticks_left = self.settle_ticks

    def _finish(self, cluster: _FakeCluster) -> None:
        cluster.state = cluster.target
        cluster.ticks_left = 0
        if cluster.target is InfraState.RUNNING:
            cluster.control_plane_ready = True
            cluster.ready = {p.name: p.count for p in cluster.spec.node_pools}
        elif cluster.target is InfraState.SUSPENDED:
            cluster.control_plane_ready = False
            cluster.ready = {p.name: 0 for p in cluster.spec.node_pools}

    # --- Возможности и справочники ---

    def capabilities(self) -> Capabilities:
        return Capabilities(
            suspend=self._suspend,
            upgrade=True,
            volume_snapshots=False,
            volume_file_backup=False,
            public_api_endpoint=True,
            capacity_check=False,
            price_source="file",
        )

    def list_options(self) -> ProviderOptions:
        return self._options

    def resources_for(self, spec: ClusterSpec) -> ResourceVector:
        return resources_from_flavors(spec, self._options)

    def get_capacity(self) -> ResourceVector | None:
        return None

    def get_price_catalog(self) -> PriceCatalog:
        return PriceCatalog(
            provider=self.name,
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

    # --- Жизненный цикл ---

    def apply_cluster(self, spec: ClusterSpec) -> None:
        self._enter("apply_cluster", spec.ref.cluster_id)
        self.resources_for(spec)  # неизвестный типоразмер даёт PermanentError
        if spec.k8s_version not in self._options.k8s_versions:
            raise PermanentError(f"нет образа узлов для версии {spec.k8s_version}")
        cluster = self._clusters.get(spec.ref.cluster_id)
        if cluster is None:
            cluster = _FakeCluster(
                spec=spec,
                state=InfraState.PROVISIONING,
                ticks_left=0,
                target=InfraState.RUNNING,
                ready={p.name: 0 for p in spec.node_pools},
            )
            self._clusters[spec.ref.cluster_id] = cluster
            self._begin(cluster, InfraState.PROVISIONING, InfraState.RUNNING)
            return
        if cluster.spec == spec:
            return  # повторное применение ничего не меняет
        cluster.spec = spec
        if cluster.state is InfraState.RUNNING:
            # Масштабирование: кластер работает, пулы догоняют желаемое число узлов.
            if self.settle_ticks == 0 and not self.stuck:
                self._finish(cluster)
            else:
                cluster.ticks_left = self.settle_ticks

    def get_status(self, ref: ClusterRef) -> ClusterStatus:
        self._enter("get_status", ref.cluster_id)
        cluster = self._clusters.get(ref.cluster_id)
        if cluster is None:
            return ClusterStatus(state=InfraState.ABSENT)
        if not self.stuck and (cluster.state is not cluster.target or cluster.ticks_left > 0):
            if cluster.ticks_left > 0:
                cluster.ticks_left -= 1
            if cluster.ticks_left == 0:
                if cluster.target is InfraState.ABSENT:
                    del self._clusters[ref.cluster_id]
                    return ClusterStatus(state=InfraState.ABSENT)
                self._finish(cluster)
        return ClusterStatus(
            state=cluster.state,
            control_plane_ready=cluster.control_plane_ready,
            control_plane_nodes_ready=(
                cluster.spec.control_plane.count if cluster.control_plane_ready else 0
            ),
            node_pools=tuple(
                NodePoolStatus(p.name, p.count, cluster.ready.get(p.name, 0))
                for p in cluster.spec.node_pools
            ),
            k8s_version=cluster.spec.k8s_version,
            api_endpoint=f"https://{ref.cluster_id}.fake.invalid:6443",
        )

    def suspend_cluster(self, ref: ClusterRef) -> None:
        self._enter("suspend_cluster", ref.cluster_id)
        cluster = self._require(ref)
        if cluster.state is InfraState.SUSPENDED or cluster.target is InfraState.SUSPENDED:
            return
        self._begin(cluster, InfraState.SUSPENDING, InfraState.SUSPENDED)

    def resume_cluster(self, ref: ClusterRef) -> None:
        self._enter("resume_cluster", ref.cluster_id)
        cluster = self._require(ref)
        if cluster.state is InfraState.RUNNING or cluster.target is InfraState.RUNNING:
            return
        self._begin(cluster, InfraState.RESUMING, InfraState.RUNNING)

    def delete_cluster(self, ref: ClusterRef) -> None:
        self._enter("delete_cluster", ref.cluster_id)
        cluster = self._clusters.get(ref.cluster_id)
        if cluster is None or cluster.target is InfraState.ABSENT:
            return
        cluster.target = InfraState.ABSENT
        if self.settle_ticks == 0 and not self.stuck:
            del self._clusters[ref.cluster_id]
        else:
            cluster.state = InfraState.DELETING
            cluster.ticks_left = self.settle_ticks

    def cleanup_cluster_resources(self, ref: ClusterRef) -> CleanupStatus:
        self._enter("cleanup_cluster_resources", ref.cluster_id)
        return CleanupStatus(done=True)

    def get_kubeconfig(self, ref: ClusterRef) -> str:
        self._enter("get_kubeconfig", ref.cluster_id)
        # Не зависит от состояния в памяти: сервер API и исполнитель это разные процессы.
        return (
            "apiVersion: v1\n"
            "kind: Config\n"
            "clusters:\n"
            f"- name: {ref.cluster_id}\n"
            "  cluster:\n"
            f"    server: https://{ref.cluster_id}.fake.invalid:6443\n"
            "contexts: []\n"
            "users: []\n"
        )

    def _require(self, ref: ClusterRef) -> _FakeCluster:
        cluster = self._clusters.get(ref.cluster_id)
        if cluster is None:
            raise PermanentError(f"кластер {ref.cluster_id} не существует")
        return cluster

    def with_spec(self, cluster_id: str, **changes: object) -> None:
        """Изменить сохранённое описание в обход интерфейса (для тестов расхождения)."""
        cluster = self._clusters[cluster_id]
        cluster.spec = replace(cluster.spec, **changes)  # type: ignore[arg-type]
