"""Адаптер Cluster API и адаптер Docker без MGMT-кластера.

MGMT-кластер и Docker заменены объектами в памяти. Проверяется то, что адаптер решает
сам: имена, состав и связи объектов, перевод статуса, порядок остановки и запуска.
На настоящем кластере адаптер проверяют контрактные тесты (``pytest -m mgmt``).
"""

from __future__ import annotations

import base64
import copy
from dataclasses import dataclass, field, replace
from typing import Any

import pytest

from pier.providers.base import (
    ClusterRef,
    ClusterSpec,
    InfraState,
    NodeGroup,
    NodePoolSpec,
    PermanentError,
    TransientError,
)
from pier.providers.capi import (
    ANNOTATION_SUSPENDED,
    CLUSTER_API,
    CONTROL_PLANE_API,
    LABEL_CLUSTER,
    label_value,
)
from pier.providers.docker import DockerAdapter

CLUSTER_ID = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
REF = ClusterRef(cluster_id=CLUSTER_ID, tenant_id="team-a")
NAME = "c-7c9e6679742540de944be07fc1f90ae7"

Objects = list[dict[str, Any]]


class MemoryMgmt:
    """Хранилище объектов вместо MGMT-кластера."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str | None, str], dict[str, Any]] = {}
        self.applied: list[str] = []

    @staticmethod
    def _key(kind: str, namespace: str | None, name: str) -> tuple[str, str | None, str]:
        return (kind, None if kind == "Namespace" else namespace, name)

    def apply(self, obj: dict[str, Any]) -> None:
        meta = obj["metadata"]
        key = self._key(obj["kind"], meta.get("namespace"), meta["name"])
        merged = copy.deepcopy(obj)
        if key in self.objects:
            # Поля, которыми владеет другой участник (пауза, статус), сохраняются.
            old = self.objects[key]
            merged.setdefault("status", old.get("status", {}))
            if "paused" in old.get("spec", {}):
                merged["spec"]["paused"] = old["spec"]["paused"]
            merged["metadata"].setdefault("annotations", old["metadata"].get("annotations", {}))
        self.objects[key] = merged
        self.applied.append(obj["kind"])

    def get(
        self, api_version: str, kind: str, name: str, namespace: str | None
    ) -> dict[str, Any] | None:
        return copy.deepcopy(self.objects.get(self._key(kind, namespace, name)))

    def list(self, api_version: str, kind: str, namespace: str, selector: str) -> Objects:
        label, _, value = selector.partition("=")
        return [
            copy.deepcopy(obj)
            for (k, ns, _), obj in self.objects.items()
            if k == kind
            and ns == namespace
            and obj["metadata"].get("labels", {}).get(label) == value
        ]

    def patch(
        self, api_version: str, kind: str, name: str, namespace: str, body: dict[str, Any]
    ) -> bool:
        obj = self.objects.get(self._key(kind, namespace, name))
        if obj is None:
            return False
        _merge(obj, body)
        return True

    def delete(self, api_version: str, kind: str, name: str, namespace: str) -> None:
        self.objects.pop(self._key(kind, namespace, name), None)

    def of_kind(self, kind: str) -> Objects:
        return [obj for (k, _, _), obj in self.objects.items() if k == kind]

    def one(self, kind: str) -> dict[str, Any]:
        found = self.of_kind(kind)
        assert len(found) == 1, kind
        return found[0]


def _merge(target: dict[str, Any], patch: dict[str, Any]) -> None:
    for key, value in patch.items():
        if value is None:
            target.pop(key, None)
        elif isinstance(value, dict):
            _merge(target.setdefault(key, {}), value)
        else:
            target[key] = value


@dataclass
class FakeContainer:
    name: str
    role: str
    status: str = "running"
    log: list[str] = field(default_factory=list)

    @property
    def labels(self) -> dict[str, str]:
        return {"io.x-k8s.kind.cluster": NAME, "io.x-k8s.kind.role": self.role}

    def stop(self, timeout: int = 10) -> None:
        self.status = "exited"
        self.log.append(f"stop {self.name}")

    def start(self) -> None:
        self.status = "running"
        self.log.append(f"start {self.name}")


Containers = list[FakeContainer]


class FakeDocker:
    def __init__(self) -> None:
        self.log: list[str] = []
        self.items = [
            FakeContainer(f"{NAME}-default-b", "worker", log=self.log),
            FakeContainer(f"{NAME}-lb", "external-load-balancer", log=self.log),
            FakeContainer(f"{NAME}-cp-x", "control-plane", log=self.log),
            FakeContainer(f"{NAME}-default-a", "worker", log=self.log),
        ]
        self.containers = self

    def list(self, all: bool = False, filters: dict[str, str] | None = None) -> list[FakeContainer]:
        assert filters == {"label": f"io.x-k8s.kind.cluster={NAME}"}
        return list(self.items)


@pytest.fixture
def mgmt() -> MemoryMgmt:
    return MemoryMgmt()


@pytest.fixture
def docker() -> FakeDocker:
    return FakeDocker()


@pytest.fixture
def adapter(mgmt: MemoryMgmt, docker: FakeDocker) -> DockerAdapter:
    return DockerAdapter(mgmt, docker_client=docker)  # type: ignore[arg-type]


def spec(workers: int = 2, **changes: Any) -> ClusterSpec:
    base = ClusterSpec(
        ref=REF,
        k8s_version="1.35.8",
        control_plane=NodeGroup(flavor="2vcpu-4gb", disk_gb=50, count=1),
        node_pools=(NodePoolSpec(name="default", flavor="2vcpu-4gb", disk_gb=50, count=workers),),
        zone="local",
        labels={"pier/tenant": "team-a", "pier/cluster": CLUSTER_ID},
    )
    return replace(base, **changes)


def set_status(mgmt: MemoryMgmt, *, initialized: bool = True, ready_workers: int = 2) -> None:
    mgmt.one("KubeadmControlPlane")["status"] = {
        "initialization": {"controlPlaneInitialized": initialized},
        "readyReplicas": 1 if initialized else 0,
    }
    mgmt.one("MachineDeployment")["status"] = {"readyReplicas": ready_workers}
    mgmt.one("Cluster")["spec"]["controlPlaneEndpoint"] = {"host": "172.18.0.3", "port": 6443}


# --- Имена и объекты ---


def test_names_come_from_the_cluster_id_not_the_user_name(adapter: DockerAdapter) -> None:
    assert adapter.name_of(REF) == NAME
    assert adapter.namespace_of(REF).startswith("pier-team-a-")
    # Тенанты с похожими идентификаторами не попадают в одно пространство имён.
    other = adapter.namespace_of(ClusterRef(CLUSTER_ID, "Team A"))
    assert other != adapter.namespace_of(REF)
    assert other == other.lower()
    assert " " not in other
    assert label_value("team-a") == "team-a"
    assert label_value("Команда №1") != "Команда №1"


def test_apply_creates_linked_cluster_api_objects(adapter: DockerAdapter, mgmt: MemoryMgmt) -> None:
    adapter.apply_cluster(spec())
    namespace = adapter.namespace_of(REF)

    kinds = sorted({kind for kind, _, _ in mgmt.objects})
    assert kinds == [
        "Cluster",
        "ClusterResourceSet",
        "ConfigMap",
        "DockerCluster",
        "DockerMachineTemplate",
        "KubeadmConfigTemplate",
        "KubeadmControlPlane",
        "MachineDeployment",
        "Namespace",
    ]
    cluster = mgmt.one("Cluster")
    assert cluster["apiVersion"] == CLUSTER_API
    assert cluster["metadata"]["name"] == NAME
    assert cluster["metadata"]["namespace"] == namespace
    assert cluster["metadata"]["labels"][LABEL_CLUSTER] == CLUSTER_ID
    # Ссылки в формате v1beta2: группа API, вид, имя.
    assert cluster["spec"]["controlPlaneRef"] == {
        "apiGroup": "controlplane.cluster.x-k8s.io",
        "kind": "KubeadmControlPlane",
        "name": f"{NAME}-cp",
    }
    assert cluster["spec"]["infrastructureRef"]["kind"] == "DockerCluster"
    assert "paused" not in cluster["spec"]

    control_plane = mgmt.one("KubeadmControlPlane")
    assert control_plane["apiVersion"] == CONTROL_PLANE_API
    assert control_plane["spec"]["replicas"] == 1
    assert control_plane["spec"]["version"] == "v1.35.8"
    templates = {t["metadata"]["name"] for t in mgmt.of_kind("DockerMachineTemplate")}
    assert (
        control_plane["spec"]["machineTemplate"]["spec"]["infrastructureRef"]["name"] in templates
    )

    workers = mgmt.one("MachineDeployment")
    assert workers["metadata"]["name"] == f"{NAME}-default"
    assert workers["spec"]["replicas"] == 2
    assert workers["spec"]["clusterName"] == NAME
    assert workers["spec"]["template"]["spec"]["infrastructureRef"]["name"] in templates

    # Сеть подов ставится вместе с кластером: без неё узлы не становятся готовыми.
    resource_set = mgmt.one("ClusterResourceSet")
    assert resource_set["spec"]["clusterSelector"]["matchLabels"] == {LABEL_CLUSTER: CLUSTER_ID}
    assert "192.168.0.0/16" in mgmt.one("ConfigMap")["data"]["kindnet.yaml"]
    assert cluster["spec"]["clusterNetwork"]["pods"]["cidrBlocks"] == ["192.168.0.0/16"]


def test_scaling_changes_only_replicas(adapter: DockerAdapter, mgmt: MemoryMgmt) -> None:
    adapter.apply_cluster(spec(workers=2))
    before = {t["metadata"]["name"] for t in mgmt.of_kind("DockerMachineTemplate")}
    adapter.apply_cluster(spec(workers=5))
    assert mgmt.one("MachineDeployment")["spec"]["replicas"] == 5
    # Шаблоны машин те же: узлы не пересоздаются.
    assert {t["metadata"]["name"] for t in mgmt.of_kind("DockerMachineTemplate")} == before


def test_new_flavor_means_new_machine_template(adapter: DockerAdapter, mgmt: MemoryMgmt) -> None:
    adapter.apply_cluster(spec())
    old = mgmt.one("MachineDeployment")["spec"]["template"]["spec"]["infrastructureRef"]["name"]
    bigger = NodePoolSpec(name="default", flavor="4vcpu-8gb", disk_gb=50, count=2)
    adapter.apply_cluster(spec(node_pools=(bigger,)))
    new = mgmt.one("MachineDeployment")["spec"]["template"]["spec"]["infrastructureRef"]["name"]
    assert new != old


def test_removed_pool_is_deleted(adapter: DockerAdapter, mgmt: MemoryMgmt) -> None:
    extra = NodePoolSpec(name="gpu", flavor="4vcpu-8gb", disk_gb=50, count=1)
    adapter.apply_cluster(spec(node_pools=(*spec().node_pools, extra)))
    assert len(mgmt.of_kind("MachineDeployment")) == 2
    adapter.apply_cluster(spec())
    assert [d["metadata"]["name"] for d in mgmt.of_kind("MachineDeployment")] == [f"{NAME}-default"]


@pytest.mark.parametrize(
    "broken",
    [
        {"k8s_version": "1.0.0"},
        {"public_api": True},
        {"control_plane": NodeGroup(flavor="huge", disk_gb=50, count=1)},
        {"node_pools": (NodePoolSpec("a-very-long-pool-name", "2vcpu-4gb", 50, 1),)},
    ],
)
def test_invalid_spec_is_rejected_before_anything_is_applied(
    adapter: DockerAdapter, mgmt: MemoryMgmt, broken: dict[str, Any]
) -> None:
    with pytest.raises(PermanentError):
        adapter.apply_cluster(spec(**broken))
    assert mgmt.objects == {}


# --- Статус ---


def test_status_follows_cluster_api_objects(adapter: DockerAdapter, mgmt: MemoryMgmt) -> None:
    assert adapter.get_status(REF).state is InfraState.ABSENT

    adapter.apply_cluster(spec())
    status = adapter.get_status(REF)
    assert status.state is InfraState.PROVISIONING
    assert not status.control_plane_ready

    set_status(mgmt, initialized=True, ready_workers=1)
    status = adapter.get_status(REF)
    assert status.state is InfraState.RUNNING
    assert status.control_plane_ready
    assert not status.nodes_ready()
    assert [(p.name, p.desired, p.ready) for p in status.node_pools] == [("default", 2, 1)]
    assert status.api_endpoint == "https://172.18.0.3:6443"
    assert status.k8s_version == "1.35.8"

    set_status(mgmt, ready_workers=2)
    assert adapter.get_status(REF).nodes_ready()

    mgmt.one("Cluster")["metadata"]["deletionTimestamp"] = "2026-11-14T10:00:00Z"
    assert adapter.get_status(REF).state is InfraState.DELETING


def test_kubeconfig_comes_from_the_cluster_api_secret(
    adapter: DockerAdapter, mgmt: MemoryMgmt
) -> None:
    with pytest.raises(TransientError):
        adapter.get_kubeconfig(REF)  # секрет ещё не создан: это не окончательная ошибка
    mgmt.apply(
        {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": f"{NAME}-kubeconfig", "namespace": adapter.namespace_of(REF)},
            "data": {"value": base64.b64encode(b"kind: Config\n").decode()},
        }
    )
    assert adapter.get_kubeconfig(REF) == "kind: Config\n"


# --- Сон ---


def test_suspend_pauses_first_and_stops_in_order(
    adapter: DockerAdapter, mgmt: MemoryMgmt, docker: FakeDocker
) -> None:
    adapter.apply_cluster(spec())
    set_status(mgmt)

    adapter.suspend_cluster(REF)

    cluster = mgmt.one("Cluster")
    assert cluster["spec"]["paused"] is True
    assert ANNOTATION_SUSPENDED in cluster["metadata"]["annotations"]
    # Рабочие узлы, затем управляющие, затем балансировщик.
    assert [entry.rsplit("-", 1)[0].removeprefix(f"stop {NAME}-") for entry in docker.log] == [
        "default",
        "default",
        "cp",
        f"stop {NAME}",
    ]
    status = adapter.get_status(REF)
    assert status.state is InfraState.SUSPENDED
    assert not status.nodes_ready()
    assert all(pool.ready == 0 for pool in status.node_pools)

    adapter.suspend_cluster(REF)  # повтор ничего не меняет
    assert len(docker.log) == 4


def test_partially_stopped_cluster_is_still_suspending(
    adapter: DockerAdapter, mgmt: MemoryMgmt, docker: FakeDocker
) -> None:
    adapter.apply_cluster(spec())
    set_status(mgmt)
    adapter.suspend_cluster(REF)
    docker.items[0].status = "running"
    assert adapter.get_status(REF).state is InfraState.SUSPENDING


def test_repeated_apply_does_not_wake_a_sleeping_cluster(
    adapter: DockerAdapter, mgmt: MemoryMgmt
) -> None:
    adapter.apply_cluster(spec())
    adapter.suspend_cluster(REF)
    adapter.apply_cluster(spec())
    assert mgmt.one("Cluster")["spec"]["paused"] is True


def test_resume_starts_in_reverse_order_then_unpauses(
    adapter: DockerAdapter, mgmt: MemoryMgmt, docker: FakeDocker
) -> None:
    adapter.apply_cluster(spec())
    set_status(mgmt)
    adapter.suspend_cluster(REF)
    docker.log.clear()

    adapter.resume_cluster(REF)

    assert docker.log == [
        f"start {NAME}-lb",
        f"start {NAME}-cp-x",
        f"start {NAME}-default-a",
        f"start {NAME}-default-b",
    ]
    cluster = mgmt.one("Cluster")
    assert cluster["spec"]["paused"] is False
    assert ANNOTATION_SUSPENDED not in cluster["metadata"]["annotations"]
    assert adapter.get_status(REF).state is InfraState.RUNNING
    adapter.resume_cluster(REF)  # повтор ничего не меняет
    assert len(docker.log) == 4


def test_suspend_of_missing_cluster_is_an_error(adapter: DockerAdapter) -> None:
    with pytest.raises(PermanentError):
        adapter.suspend_cluster(REF)
    with pytest.raises(PermanentError):
        adapter.resume_cluster(REF)


# --- Удаление ---


def test_delete_unpauses_and_removes_leftovers(adapter: DockerAdapter, mgmt: MemoryMgmt) -> None:
    adapter.apply_cluster(spec())
    adapter.suspend_cluster(REF)

    adapter.delete_cluster(REF)
    # Кластер на паузе контроллеры не удаляют: пауза снята до удаления.
    assert mgmt.of_kind("Cluster") == []
    assert mgmt.of_kind("ClusterResourceSet") != []

    adapter.delete_cluster(REF)  # кластера уже нет: убирается то, чем он не владел
    assert mgmt.of_kind("ClusterResourceSet") == []
    assert mgmt.of_kind("ConfigMap") == []
    assert adapter.get_status(REF).state is InfraState.ABSENT
    adapter.delete_cluster(REF)
