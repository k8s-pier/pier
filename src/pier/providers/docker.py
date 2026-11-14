"""Адаптер Docker (CAPD): узлы кластера это контейнеры на одной машине.

Kubernetes внутри настоящий, поэтому на этом адаптере проверяется вся цепочка
Cluster API без облака. Типоразмеры условные: по ним считаются квота и стоимость, но
контейнеры не ограничиваются. Сеть подов ставится вместе с кластером через
ClusterResourceSet: без неё узлы не становятся готовыми.
"""

from __future__ import annotations

from importlib import resources as package_files
from typing import Any

from pier.providers.base import (
    Capabilities,
    ClusterRef,
    ClusterSpec,
    Flavor,
    PriceCatalog,
    ProviderOptions,
    TransientError,
    conditional_price_catalog,
)
from pier.providers.capi import (
    ADDONS_API,
    LABEL_CLUSTER,
    CapiAdapter,
    Infrastructure,
    MgmtClient,
    content_hash,
)

INFRA_GROUP = "infrastructure.cluster.x-k8s.io"
INFRA_API = f"{INFRA_GROUP}/v1beta2"

# Метки, которые CAPD ставит на контейнеры узлов и балансировщика.
CONTAINER_CLUSTER_LABEL = "io.x-k8s.kind.cluster"
CONTAINER_ROLE_LABEL = "io.x-k8s.kind.role"
# Порядок остановки: рабочие узлы, управляющие, балансировщик. Запуск в обратном порядке.
STOP_ORDER = ("worker", "control-plane", "external-load-balancer")

FLAVORS = (
    Flavor("2vcpu-4gb", 2, 4),
    Flavor("4vcpu-8gb", 4, 8),
    Flavor("8vcpu-16gb", 8, 16),
)


class DockerAdapter(CapiAdapter):
    name = "docker"

    def __init__(
        self,
        mgmt: MgmtClient,
        *,
        k8s_versions: tuple[str, ...] = ("1.35.8",),
        namespace_prefix: str = "pier-",
        docker_client: Any = None,
    ) -> None:
        super().__init__(mgmt, namespace_prefix=namespace_prefix)
        self._k8s_versions = k8s_versions
        self._docker = docker_client

    # --- Справочники ---

    def capabilities(self) -> Capabilities:
        return Capabilities(
            suspend=True,
            upgrade=True,
            volume_snapshots=False,
            volume_file_backup=True,
            public_api_endpoint=False,
            capacity_check=False,
            price_source="file",
        )

    def list_options(self) -> ProviderOptions:
        return ProviderOptions(
            flavors=FLAVORS,
            # Версии определяются наличием образов kindest/node.
            k8s_versions=self._k8s_versions,
            zones=("local",),
            disk_types=("local",),
        )

    def get_price_catalog(self) -> PriceCatalog:
        return conditional_price_catalog(self.name)

    # --- Объекты инфраструктуры ---

    def kubelet_extra_args(self) -> list[dict[str, str]]:
        # В контейнере нет своего диска: вытеснение по месту на диске отключается.
        return [
            {
                "name": "eviction-hard",
                "value": "nodefs.available<0%,nodefs.inodesFree<0%,imagefs.available<0%",
            }
        ]

    def api_server_cert_sans(self) -> list[str]:
        return ["localhost", "127.0.0.1", "0.0.0.0", "host.docker.internal"]  # noqa: S104

    def render_infrastructure(
        self, spec: ClusterSpec, name: str, namespace: str, labels: dict[str, str]
    ) -> Infrastructure:
        def meta(object_name: str) -> dict[str, Any]:
            return {"name": object_name, "namespace": namespace, "labels": dict(labels)}

        def machine_template(role: str, flavor: str, disk_gb: int) -> dict[str, Any]:
            # Типоразмер и диск на контейнер не влияют, но входят в имя: смена
            # типоразмера даёт новый шаблон и замену машин, как в облаке.
            suffix = content_hash({"flavor": flavor, "disk_gb": disk_gb})
            return {
                "apiVersion": INFRA_API,
                "kind": "DockerMachineTemplate",
                "metadata": meta(f"{name}-{role}-{suffix}"),
                "spec": {"template": {"spec": {}}},
            }

        cni = (
            package_files.files("pier.providers")
            .joinpath("manifests/kindnet.yaml")
            .read_text(encoding="utf-8")
        )
        config_map = {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": meta(f"{name}-cni"),
            "data": {"kindnet.yaml": cni},
        }
        resource_set = {
            "apiVersion": ADDONS_API,
            "kind": "ClusterResourceSet",
            "metadata": meta(f"{name}-cni"),
            "spec": {
                "strategy": "ApplyOnce",
                "clusterSelector": {"matchLabels": {LABEL_CLUSTER: labels[LABEL_CLUSTER]}},
                "resources": [{"kind": "ConfigMap", "name": f"{name}-cni"}],
            },
        }
        return Infrastructure(
            group=INFRA_GROUP,
            cluster={
                "apiVersion": INFRA_API,
                "kind": "DockerCluster",
                "metadata": meta(name),
                "spec": {},
            },
            control_plane_template=machine_template(
                "cp", spec.control_plane.flavor, spec.control_plane.disk_gb
            ),
            worker_templates={
                pool.name: machine_template(pool.name, pool.flavor, pool.disk_gb)
                for pool in spec.node_pools
            },
            extra=[config_map, resource_set],
        )

    # --- Остановка и запуск ---

    def _client(self) -> Any:
        if self._docker is None:
            import docker

            self._docker = docker.from_env()  # type: ignore[attr-defined]
        return self._docker

    def _containers(self, ref: ClusterRef) -> list[Any]:
        import docker.errors
        import requests.exceptions

        try:
            found: list[Any] = self._client().containers.list(
                all=True, filters={"label": f"{CONTAINER_CLUSTER_LABEL}={self.name_of(ref)}"}
            )
        except (docker.errors.DockerException, requests.exceptions.RequestException) as exc:
            raise TransientError(f"нет связи с Docker: {type(exc).__name__}") from None
        return found

    @staticmethod
    def _role(container: Any) -> str:
        return str(container.labels.get(CONTAINER_ROLE_LABEL, "worker"))

    def stop_infrastructure(self, ref: ClusterRef) -> None:
        import docker.errors

        containers = self._containers(ref)
        for role in STOP_ORDER:
            for container in containers:
                if self._role(container) == role and container.status == "running":
                    try:
                        container.stop(timeout=30)
                    except docker.errors.DockerException as exc:
                        raise TransientError(f"контейнер {container.name}: {exc}") from None

    def start_infrastructure(self, ref: ClusterRef) -> bool:
        import docker.errors

        containers = self._containers(ref)
        for role in reversed(STOP_ORDER):
            # Порядок по имени: контейнеры получают прежние адреса, если запускаются
            # в том же порядке.
            for container in sorted(containers, key=lambda c: str(c.name)):
                if self._role(container) == role and container.status != "running":
                    try:
                        container.start()
                    except docker.errors.DockerException as exc:
                        raise TransientError(f"контейнер {container.name}: {exc}") from None
        return all(c.status == "running" for c in self._containers(ref))

    def infrastructure_stopped(self, ref: ClusterRef) -> bool:
        return all(c.status != "running" for c in self._containers(ref))
