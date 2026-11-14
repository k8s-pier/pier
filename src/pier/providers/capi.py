"""Общая часть адаптеров, работающих через Cluster API.

Базовый класс формирует объекты Cluster API (контракт v1beta2) из описания кластера,
применяет их в MGMT-кластере, читает статус, удаляет, достаёт kubeconfig и управляет
паузой. Конкретному адаптеру остаются объекты инфраструктуры своего провайдера,
остановка и запуск машин, справочники и цены.

Размещение в MGMT-кластере: пространство имён на тенанта, имена объектов строятся из
идентификатора кластера, на всех объектах метки с тенантом и кластером.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import re
import threading
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from pier.providers.base import (
    Capabilities,
    CleanupStatus,
    ClusterRef,
    ClusterSpec,
    ClusterStatus,
    InfraState,
    NodePoolStatus,
    PermanentError,
    PriceCatalog,
    ProviderOptions,
    TransientError,
    resources_from_flavors,
)
from pier.resources import ResourceVector

log = logging.getLogger(__name__)

CLUSTER_API = "cluster.x-k8s.io/v1beta2"
CONTROL_PLANE_API = "controlplane.cluster.x-k8s.io/v1beta2"
BOOTSTRAP_API = "bootstrap.cluster.x-k8s.io/v1beta2"
ADDONS_API = "addons.cluster.x-k8s.io/v1beta2"

FIELD_MANAGER = "pier"
LABEL_CLUSTER = "pier.k8s-pier.io/cluster"
LABEL_TENANT = "pier.k8s-pier.io/tenant"
# Ставится при усыплении: по ней пауза «кластер засыпает» отличается от «просыпается».
ANNOTATION_SUSPENDED = "pier.k8s-pier.io/suspended"

# Имя машины рабочего узла: <кластер>-<пул>-<5>-<5>, а имя узла ограничено 63 символами.
MAX_POOL_NAME = 15

_LABEL_VALUE = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9._-]{0,61}[A-Za-z0-9])?$")


def _slug(value: str, limit: int) -> str:
    """Имя, допустимое в Kubernetes, из произвольной строки. Уникальность даёт хэш."""
    digest = hashlib.sha256(value.encode()).hexdigest()[:8]
    cleaned = re.sub(r"[^a-z0-9-]+", "-", value.lower()).strip("-")[: limit - 9]
    return f"{cleaned}-{digest}".strip("-")


def label_value(value: str) -> str:
    return value if _LABEL_VALUE.match(value) else _slug(value, 63)


def content_hash(data: Any) -> str:
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()[:8]


@dataclass
class Infrastructure:
    """Объекты инфраструктуры провайдера для одного кластера."""

    group: str  # группа API провайдера, например infrastructure.cluster.x-k8s.io
    cluster: dict[str, Any]
    # Шаблоны машин неизменяемы, поэтому имя шаблона содержит хэш его содержимого.
    control_plane_template: dict[str, Any]
    worker_templates: dict[str, dict[str, Any]]
    # Дополнительные объекты, например ClusterResourceSet с сетевым плагином.
    extra: list[dict[str, Any]] = field(default_factory=list)


class MgmtClient:
    """Работа с объектами MGMT-кластера через динамический клиент Kubernetes.

    Ошибки переводятся в виды ошибок адаптера: нет связи или сервер просит повторить
    это временная ошибка, отклонённый запрос это неустранимая.
    """

    def __init__(self, kubeconfig: str | None, context: str | None) -> None:
        self._kubeconfig = kubeconfig
        self._context = context
        self._dynamic: Any = None
        self._lock = threading.Lock()

    def _client(self) -> Any:
        with self._lock:
            if self._dynamic is None:
                from kubernetes import config, dynamic
                from kubernetes.client import api_client

                if self._kubeconfig:
                    configuration = config.new_client_from_config(
                        config_file=self._kubeconfig, context=self._context
                    )
                else:
                    config.load_incluster_config()
                    configuration = api_client.ApiClient()
                self._dynamic = dynamic.DynamicClient(configuration)
            return self._dynamic

    def _call(self, action: Callable[[], Any]) -> Any:
        from kubernetes.client.exceptions import ApiException
        from kubernetes.dynamic.exceptions import DynamicApiError, ResourceNotFoundError
        from urllib3.exceptions import HTTPError

        try:
            return action()
        except (DynamicApiError, ApiException) as exc:
            status = getattr(exc, "status", 0) or 0
            if status == 404:
                raise KeyError("объект не найден") from None
            reason = _api_message(exc)
            if status in (408, 409, 429) or status >= 500:
                raise TransientError(f"MGMT-кластер: {status} {reason}") from None
            raise PermanentError(f"MGMT-кластер отклонил запрос: {status} {reason}") from None
        except ResourceNotFoundError as exc:
            raise PermanentError(f"в MGMT-кластере не установлен нужный API: {exc}") from None
        except (HTTPError, OSError) as exc:
            raise TransientError(f"нет связи с MGMT-кластером: {type(exc).__name__}") from None

    def _resource(self, api_version: str, kind: str) -> Any:
        return self._call(lambda: self._client().resources.get(api_version=api_version, kind=kind))

    def apply(self, obj: dict[str, Any]) -> None:
        """Применить объект так, что повторное применение безопасно (server-side apply)."""
        resource = self._resource(obj["apiVersion"], obj["kind"])
        meta = obj["metadata"]
        self._call(
            lambda: resource.server_side_apply(
                body=obj,
                name=meta["name"],
                namespace=meta.get("namespace"),
                field_manager=FIELD_MANAGER,
                force_conflicts=True,
            )
        )

    def get(
        self, api_version: str, kind: str, name: str, namespace: str | None
    ) -> dict[str, Any] | None:
        resource = self._resource(api_version, kind)
        try:
            found = self._call(lambda: resource.get(name=name, namespace=namespace))
        except KeyError:
            return None
        result: dict[str, Any] = found.to_dict()
        return result

    def list(
        self, api_version: str, kind: str, namespace: str, selector: str
    ) -> list[dict[str, Any]]:
        resource = self._resource(api_version, kind)
        try:
            found = self._call(lambda: resource.get(namespace=namespace, label_selector=selector))
        except KeyError:
            return []
        return [item.to_dict() for item in found.items]

    def patch(
        self, api_version: str, kind: str, name: str, namespace: str, body: dict[str, Any]
    ) -> bool:
        resource = self._resource(api_version, kind)
        try:
            self._call(
                lambda: resource.patch(
                    body=body,
                    name=name,
                    namespace=namespace,
                    content_type="application/merge-patch+json",
                )
            )
        except KeyError:
            return False
        return True

    def delete(self, api_version: str, kind: str, name: str, namespace: str) -> None:
        resource = self._resource(api_version, kind)
        try:
            self._call(lambda: resource.delete(name=name, namespace=namespace))
        except KeyError:
            return


def _api_message(exc: Any) -> str:
    body = getattr(exc, "body", None)
    try:
        return str(json.loads(body or "")["message"])
    except (TypeError, ValueError, KeyError):
        return str(getattr(exc, "reason", "")) or type(exc).__name__


class CapiAdapter(ABC):
    name: str

    def __init__(self, mgmt: MgmtClient, *, namespace_prefix: str = "pier-") -> None:
        self._mgmt = mgmt
        self._namespace_prefix = namespace_prefix

    # --- Что определяет конкретный адаптер ---

    @abstractmethod
    def capabilities(self) -> Capabilities: ...

    @abstractmethod
    def list_options(self) -> ProviderOptions: ...

    @abstractmethod
    def get_price_catalog(self) -> PriceCatalog: ...

    @abstractmethod
    def render_infrastructure(
        self, spec: ClusterSpec, name: str, namespace: str, labels: dict[str, str]
    ) -> Infrastructure:
        """Объекты инфраструктуры провайдера: кластер, шаблоны машин, дополнительные."""

    @abstractmethod
    def stop_infrastructure(self, ref: ClusterRef) -> None:
        """Остановить машины и балансировщик. Вызывается, когда кластер уже на паузе."""

    @abstractmethod
    def start_infrastructure(self, ref: ClusterRef) -> bool:
        """Запустить балансировщик и машины. True, когда всё запущено."""

    @abstractmethod
    def infrastructure_stopped(self, ref: ClusterRef) -> bool:
        """Все ли машины и балансировщик остановлены."""

    def kubelet_extra_args(self) -> list[dict[str, str]]:
        """Дополнительные параметры kubelet на узлах этого провайдера."""
        return []

    def api_server_cert_sans(self) -> list[str]:
        return []

    def get_capacity(self) -> ResourceVector | None:
        return None

    def cleanup_cluster_resources(self, ref: ClusterRef) -> CleanupStatus:
        return CleanupStatus(done=True)

    # --- Имена ---

    def namespace_of(self, ref: ClusterRef) -> str:
        return _slug(self._namespace_prefix + ref.tenant_id, 63)

    @staticmethod
    def name_of(ref: ClusterRef) -> str:
        """Имя объектов кластера: из идентификатора, а не из имени, заданного пользователем."""
        return "c-" + re.sub(r"[^a-z0-9]", "", ref.cluster_id.lower())[:32]

    def _labels(self, spec: ClusterSpec) -> dict[str, str]:
        labels = {k: label_value(v) for k, v in spec.labels.items() if "/" not in k}
        labels[LABEL_CLUSTER] = label_value(spec.ref.cluster_id)
        labels[LABEL_TENANT] = label_value(spec.ref.tenant_id)
        return labels

    # --- Справочники ---

    def resources_for(self, spec: ClusterSpec) -> ResourceVector:
        return resources_from_flavors(spec, self.list_options())

    def _validate(self, spec: ClusterSpec) -> None:
        self.resources_for(spec)  # неизвестный типоразмер даёт PermanentError
        if spec.k8s_version not in self.list_options().k8s_versions:
            raise PermanentError(f"нет образа узлов для версии {spec.k8s_version}")
        for pool in spec.node_pools:
            if len(pool.name) > MAX_POOL_NAME:
                raise PermanentError(
                    f"имя пула {pool.name} длиннее {MAX_POOL_NAME} символов: "
                    "имя узла не поместится в ограничение Kubernetes"
                )
        if spec.public_api and not self.capabilities().public_api_endpoint:
            raise PermanentError("провайдер не даёт публичный адрес API")

    # --- Жизненный цикл ---

    def apply_cluster(self, spec: ClusterSpec) -> None:
        self._validate(spec)
        name, namespace = self.name_of(spec.ref), self.namespace_of(spec.ref)
        labels = self._labels(spec)
        infra = self.render_infrastructure(spec, name, namespace, labels)

        self._mgmt.apply({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}})
        for obj in self._render(spec, name, namespace, labels, infra):
            self._mgmt.apply(obj)
        self._remove_extra_pools(spec, name, namespace)

    def _render(
        self,
        spec: ClusterSpec,
        name: str,
        namespace: str,
        labels: dict[str, str],
        infra: Infrastructure,
    ) -> list[dict[str, Any]]:
        version = f"v{spec.k8s_version}"

        def meta(object_name: str) -> dict[str, Any]:
            return {"name": object_name, "namespace": namespace, "labels": dict(labels)}

        def ref(obj: dict[str, Any]) -> dict[str, str]:
            return {
                "apiGroup": obj["apiVersion"].split("/")[0],
                "kind": obj["kind"],
                "name": obj["metadata"]["name"],
            }

        registration: dict[str, Any] = {}
        if self.kubelet_extra_args():
            registration["kubeletExtraArgs"] = self.kubelet_extra_args()
        kubeadm: dict[str, Any] = {
            "initConfiguration": {"nodeRegistration": registration},
            "joinConfiguration": {"nodeRegistration": registration},
        }
        if self.api_server_cert_sans():
            kubeadm["clusterConfiguration"] = {
                "apiServer": {"certSANs": self.api_server_cert_sans()}
            }

        control_plane = {
            "apiVersion": CONTROL_PLANE_API,
            "kind": "KubeadmControlPlane",
            "metadata": meta(f"{name}-cp"),
            "spec": {
                "replicas": spec.control_plane.count,
                "version": version,
                "machineTemplate": {
                    "metadata": {"labels": dict(labels)},
                    "spec": {"infrastructureRef": ref(infra.control_plane_template)},
                },
                "kubeadmConfigSpec": kubeadm,
            },
        }
        bootstrap = {
            "apiVersion": BOOTSTRAP_API,
            "kind": "KubeadmConfigTemplate",
            "metadata": meta(f"{name}-workers"),
            "spec": {
                "template": {"spec": {"joinConfiguration": {"nodeRegistration": registration}}}
            },
        }
        deployments = [
            {
                "apiVersion": CLUSTER_API,
                "kind": "MachineDeployment",
                "metadata": meta(f"{name}-{pool.name}"),
                "spec": {
                    "clusterName": name,
                    "replicas": pool.count,
                    "selector": {"matchLabels": {LABEL_CLUSTER: labels[LABEL_CLUSTER]}},
                    "template": {
                        "metadata": {"labels": dict(labels)},
                        "spec": {
                            "clusterName": name,
                            "version": version,
                            "bootstrap": {"configRef": ref(bootstrap)},
                            "infrastructureRef": ref(infra.worker_templates[pool.name]),
                        },
                    },
                },
            }
            for pool in spec.node_pools
        ]
        # Поле spec.paused здесь не задаётся: паузой управляют усыпление и пробуждение,
        # и повторное применение описания не должно её снимать.
        cluster = {
            "apiVersion": CLUSTER_API,
            "kind": "Cluster",
            "metadata": meta(name),
            "spec": {
                "clusterNetwork": {
                    "pods": {"cidrBlocks": ["192.168.0.0/16"]},
                    "services": {"cidrBlocks": ["10.128.0.0/12"]},
                },
                "controlPlaneRef": ref(control_plane),
                "infrastructureRef": ref(infra.cluster),
            },
        }
        return [
            *infra.extra,
            infra.cluster,
            infra.control_plane_template,
            *infra.worker_templates.values(),
            control_plane,
            bootstrap,
            *deployments,
            cluster,
        ]

    def _remove_extra_pools(self, spec: ClusterSpec, name: str, namespace: str) -> None:
        wanted = {f"{name}-{pool.name}" for pool in spec.node_pools}
        selector = f"{LABEL_CLUSTER}={label_value(spec.ref.cluster_id)}"
        for item in self._mgmt.list(CLUSTER_API, "MachineDeployment", namespace, selector):
            if item["metadata"]["name"] not in wanted:
                self._mgmt.delete(
                    CLUSTER_API, "MachineDeployment", item["metadata"]["name"], namespace
                )

    def get_status(self, ref: ClusterRef) -> ClusterStatus:
        name, namespace = self.name_of(ref), self.namespace_of(ref)
        cluster = self._mgmt.get(CLUSTER_API, "Cluster", name, namespace)
        if cluster is None:
            return ClusterStatus(state=InfraState.ABSENT)
        if cluster["metadata"].get("deletionTimestamp"):
            return ClusterStatus(state=InfraState.DELETING)

        control_plane = (
            self._mgmt.get(CONTROL_PLANE_API, "KubeadmControlPlane", f"{name}-cp", namespace) or {}
        )
        cp_status = control_plane.get("status") or {}
        initialized = bool((cp_status.get("initialization") or {}).get("controlPlaneInitialized"))
        selector = f"{LABEL_CLUSTER}={label_value(ref.cluster_id)}"
        pools = tuple(
            NodePoolStatus(
                name=item["metadata"]["name"][len(name) + 1 :],
                desired=int((item.get("spec") or {}).get("replicas") or 0),
                ready=int((item.get("status") or {}).get("readyReplicas") or 0),
            )
            for item in sorted(
                self._mgmt.list(CLUSTER_API, "MachineDeployment", namespace, selector),
                key=lambda i: str(i["metadata"]["name"]),
            )
        )
        endpoint = (cluster.get("spec") or {}).get("controlPlaneEndpoint") or {}
        version = str((control_plane.get("spec") or {}).get("version") or "").removeprefix("v")

        paused = bool((cluster.get("spec") or {}).get("paused"))
        going_to_sleep = ANNOTATION_SUSPENDED in (cluster["metadata"].get("annotations") or {})
        if paused:
            if not going_to_sleep:
                state = InfraState.RESUMING
            elif self.infrastructure_stopped(ref):
                state = InfraState.SUSPENDED
            else:
                state = InfraState.SUSPENDING
        else:
            state = InfraState.RUNNING if initialized else InfraState.PROVISIONING

        asleep = state in (InfraState.SUSPENDED, InfraState.SUSPENDING)
        return ClusterStatus(
            state=state,
            control_plane_ready=initialized and not paused,
            control_plane_nodes_ready=0 if asleep else int(cp_status.get("readyReplicas") or 0),
            # У спящего кластера статус объектов Cluster API застыл на момент паузы.
            node_pools=tuple(NodePoolStatus(p.name, p.desired, 0) for p in pools)
            if asleep
            else pools,
            k8s_version=version or None,
            api_endpoint=f"https://{endpoint['host']}:{endpoint.get('port', 6443)}"
            if endpoint.get("host")
            else None,
            message=_not_ready_reason(cluster),
        )

    def suspend_cluster(self, ref: ClusterRef) -> None:
        """Пауза Cluster API, затем остановка машин: иначе контроллеры начнут их «чинить»."""
        name, namespace = self.name_of(ref), self.namespace_of(ref)
        found = self._mgmt.patch(
            CLUSTER_API,
            "Cluster",
            name,
            namespace,
            {"metadata": {"annotations": {ANNOTATION_SUSPENDED: "true"}}, "spec": {"paused": True}},
        )
        if not found:
            raise PermanentError(f"кластер {ref.cluster_id} не существует")
        self.stop_infrastructure(ref)

    def resume_cluster(self, ref: ClusterRef) -> None:
        """Запуск машин, затем снятие паузы. Порядок обратный усыплению."""
        name, namespace = self.name_of(ref), self.namespace_of(ref)
        cluster = self._mgmt.get(CLUSTER_API, "Cluster", name, namespace)
        if cluster is None:
            raise PermanentError(f"кластер {ref.cluster_id} не существует")
        if not (cluster.get("spec") or {}).get("paused"):
            return
        # Пометка снимается первой: с этого момента пауза означает «просыпается».
        self._mgmt.patch(
            CLUSTER_API,
            "Cluster",
            name,
            namespace,
            {"metadata": {"annotations": {ANNOTATION_SUSPENDED: None}}},
        )
        if self.start_infrastructure(ref):
            self._mgmt.patch(CLUSTER_API, "Cluster", name, namespace, {"spec": {"paused": False}})

    def delete_cluster(self, ref: ClusterRef) -> None:
        name, namespace = self.name_of(ref), self.namespace_of(ref)
        cluster = self._mgmt.get(CLUSTER_API, "Cluster", name, namespace)
        if cluster is None:
            self._delete_leftovers(ref, namespace)
            return
        if (cluster.get("spec") or {}).get("paused"):
            # Кластер на паузе контроллеры не удаляют.
            self._mgmt.patch(
                CLUSTER_API,
                "Cluster",
                name,
                namespace,
                {
                    "metadata": {"annotations": {ANNOTATION_SUSPENDED: None}},
                    "spec": {"paused": False},
                },
            )
        if not cluster["metadata"].get("deletionTimestamp"):
            self._mgmt.delete(CLUSTER_API, "Cluster", name, namespace)

    def _delete_leftovers(self, ref: ClusterRef, namespace: str) -> None:
        """Объекты, которыми Cluster не владеет: набор ресурсов и его содержимое."""
        selector = f"{LABEL_CLUSTER}={label_value(ref.cluster_id)}"
        for api_version, kind in ((ADDONS_API, "ClusterResourceSet"), ("v1", "ConfigMap")):
            for item in self._mgmt.list(api_version, kind, namespace, selector):
                self._mgmt.delete(api_version, kind, item["metadata"]["name"], namespace)

    # --- Доступ ---

    def get_kubeconfig(self, ref: ClusterRef) -> str:
        """kubeconfig администратора из секрета, который создаёт Cluster API."""
        name, namespace = self.name_of(ref), self.namespace_of(ref)
        secret = self._mgmt.get("v1", "Secret", f"{name}-kubeconfig", namespace)
        value = ((secret or {}).get("data") or {}).get("value")
        if not value:
            raise TransientError("kubeconfig кластера ещё не создан")
        return base64.b64decode(value).decode()


def _not_ready_reason(cluster: dict[str, Any]) -> str | None:
    """Пояснение из условий кластера, если он недоступен."""
    for condition in (cluster.get("status") or {}).get("conditions") or []:
        if condition.get("type") == "Available" and condition.get("status") != "True":
            message = str(condition.get("message") or condition.get("reason") or "")
            return message[:500] or None
    return None
