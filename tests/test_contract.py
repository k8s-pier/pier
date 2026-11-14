"""Контрактные тесты адаптера, проверка миграций и файла OpenAPI.

Набор контрактных тестов один, адаптер передаётся параметром. Тесты, зависящие от
возможности, пропускаются, если адаптер её не объявляет. Новый адаптер добавляется
в ``ADAPTERS``.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import Engine

from pier.api.openapi import render
from pier.db import Base, import_models
from pier.providers.base import (
    ClusterRef,
    ClusterSpec,
    ClusterStatus,
    InfraState,
    NodeGroup,
    NodePoolSpec,
    PermanentError,
    ProviderAdapter,
)
from pier.providers.fake import FakeAdapter
from pier.resources import RESOURCE_FIELDS, ResourceVector

ADAPTERS: dict[str, Callable[[], ProviderAdapter]] = {
    "fake": FakeAdapter,
    "fake-slow": lambda: FakeAdapter(settle_ticks=2),
}


@pytest.fixture(params=sorted(ADAPTERS))
def provider(request: pytest.FixtureRequest) -> ProviderAdapter:
    return ADAPTERS[request.param]()


def make_spec(adapter: ProviderAdapter, workers: int = 2, cluster_id: str = "c-1") -> ClusterSpec:
    options = adapter.list_options()
    flavor = options.flavors[0].name
    return ClusterSpec(
        ref=ClusterRef(cluster_id=cluster_id, tenant_id="team-a"),
        k8s_version=options.k8s_versions[0],
        control_plane=NodeGroup(flavor=flavor, disk_gb=50, count=1),
        node_pools=(NodePoolSpec(name="default", flavor=flavor, disk_gb=50, count=workers),),
        zone=options.zones[0],
        labels={"pier/cluster": cluster_id},
    )


def wait_for(
    adapter: ProviderAdapter, ref: ClusterRef, done: Callable[[ClusterStatus], bool]
) -> None:
    """Операции не ждут: готовность проверяется повторным чтением статуса."""
    for _ in range(200):
        if done(adapter.get_status(ref)):
            return
    pytest.fail("состояние не достигнуто за ограниченное число проверок")


def running(adapter: ProviderAdapter, workers: int = 2) -> ClusterSpec:
    spec = make_spec(adapter, workers)
    adapter.apply_cluster(spec)
    wait_for(adapter, spec.ref, lambda s: s.nodes_ready())
    return spec


def test_1_apply_reaches_running(provider: ProviderAdapter) -> None:
    spec = running(provider)
    status = provider.get_status(spec.ref)
    assert status.state is InfraState.RUNNING
    assert status.control_plane_ready
    assert status.api_endpoint


def test_2_repeated_apply_changes_nothing(provider: ProviderAdapter) -> None:
    spec = running(provider)
    before = provider.get_status(spec.ref)
    provider.apply_cluster(spec)
    assert provider.get_status(spec.ref) == before


def test_3_apply_scales_pools(provider: ProviderAdapter) -> None:
    spec = running(provider)
    for count in (4, 1):
        pool = replace(spec.node_pools[0], count=count)
        provider.apply_cluster(replace(spec, node_pools=(pool,)))

        def scaled(status: ClusterStatus, expected: int = count) -> bool:
            return status.nodes_ready() and status.node_pools[0].ready == expected

        wait_for(provider, spec.ref, scaled)


def test_4_kubeconfig_is_returned(provider: ProviderAdapter) -> None:
    spec = running(provider)
    assert "kind: Config" in provider.get_kubeconfig(spec.ref)


def test_5_resources_for_reference_spec(provider: ProviderAdapter) -> None:
    flavor = provider.list_options().flavors[0]
    assert provider.resources_for(make_spec(provider, workers=2)) == ResourceVector(
        vcpu=flavor.vcpu * 3,
        ram_gb=flavor.ram_gb * 3,
        disk_gb=150,
        load_balancers=1,
        public_ips=0,
        clusters=1,
    )


def test_6_suspend_and_resume(provider: ProviderAdapter) -> None:
    if not provider.capabilities().suspend:
        pytest.skip("адаптер не умеет усыплять")
    spec = running(provider)
    provider.suspend_cluster(spec.ref)
    provider.suspend_cluster(spec.ref)  # повтор безопасен
    wait_for(provider, spec.ref, lambda s: s.state is InfraState.SUSPENDED)
    provider.resume_cluster(spec.ref)
    wait_for(provider, spec.ref, lambda s: s.nodes_ready())


def test_7_delete_reaches_absent(provider: ProviderAdapter) -> None:
    spec = running(provider)
    provider.delete_cluster(spec.ref)
    provider.delete_cluster(spec.ref)
    wait_for(provider, spec.ref, lambda s: s.state is InfraState.ABSENT)
    provider.delete_cluster(spec.ref)  # повторный вызов не даёт ошибки


def test_8_status_of_missing_cluster(provider: ProviderAdapter) -> None:
    ref = ClusterRef(cluster_id="never-existed", tenant_id="team-a")
    assert provider.get_status(ref).state is InfraState.ABSENT


def test_9_unknown_flavor_is_permanent_error(provider: ProviderAdapter) -> None:
    spec = make_spec(provider)
    broken = replace(spec, control_plane=replace(spec.control_plane, flavor="no-such-flavor"))
    with pytest.raises(PermanentError):
        provider.apply_cluster(broken)
    with pytest.raises(PermanentError):
        provider.resources_for(broken)


def test_10_price_catalog_covers_quota_units(provider: ProviderAdapter) -> None:
    catalog = provider.get_price_catalog()
    priced = {item.resource.split(".")[0] for item in catalog.items}
    assert set(RESOURCE_FIELDS) <= priced
    assert catalog.source == provider.capabilities().price_source


def test_11_capabilities_match_behaviour(provider: ProviderAdapter) -> None:
    capabilities = provider.capabilities()
    assert (provider.get_capacity() is not None) == capabilities.capacity_check
    assert isinstance(provider, ProviderAdapter)


# --- Миграции и OpenAPI ---


@pytest.mark.db
def test_migrations_match_models(engine: Engine) -> None:
    """Схема после миграций совпадает с моделями: забытая миграция ломает тест."""
    import_models()
    with engine.connect() as connection:
        diff = compare_metadata(MigrationContext.configure(connection), Base.metadata)
    assert diff == []


def test_openapi_file_is_up_to_date() -> None:
    """Файл спецификации в репозитории соответствует коду. Обновление: uv run poe openapi."""
    committed = Path("openapi/openapi.json").read_text(encoding="utf-8")
    assert committed == render()
