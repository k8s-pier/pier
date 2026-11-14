"""Адаптеры провайдеров (K-08)."""

from __future__ import annotations

from collections.abc import Iterable

from pier.config import CapiSettings
from pier.providers.base import ProviderAdapter


class UnknownProvider(LookupError):
    pass


class ProviderRegistry:
    """Включённые адаптеры по именам. Реализация выбирается по полю ``provider`` кластера."""

    def __init__(self, adapters: Iterable[ProviderAdapter] = ()) -> None:
        self._adapters: dict[str, ProviderAdapter] = {a.name: a for a in adapters}

    def get(self, name: str) -> ProviderAdapter:
        try:
            return self._adapters[name]
        except KeyError:
            raise UnknownProvider(name) from None

    def names(self) -> list[str]:
        return sorted(self._adapters)

    def __contains__(self, name: str) -> bool:
        return name in self._adapters


def build_registry(names: Iterable[str], capi: CapiSettings | None = None) -> ProviderRegistry:
    """Собрать реестр по списку имён из настроек.

    Клиенты внешних систем создаются при первом обращении, поэтому сервер API
    запускается и без связи с MGMT-кластером.
    """
    capi = capi or CapiSettings()
    adapters: list[ProviderAdapter] = []
    for name in names:
        if name == "fake":
            from pier.providers.fake import FakeAdapter

            adapters.append(FakeAdapter())
        elif name == "docker":
            from pier.providers.capi import MgmtClient
            from pier.providers.docker import DockerAdapter

            adapters.append(
                DockerAdapter(
                    MgmtClient(capi.kubeconfig, capi.context),
                    k8s_versions=tuple(capi.docker_k8s_versions),
                    namespace_prefix=capi.namespace_prefix,
                )
            )
        else:
            raise UnknownProvider(name)
    return ProviderRegistry(adapters)
