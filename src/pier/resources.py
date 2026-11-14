"""Единицы квоты, общие для всех провайдеров."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass, fields

RESOURCE_FIELDS: tuple[str, ...] = (
    "vcpu",
    "ram_gb",
    "disk_gb",
    "load_balancers",
    "public_ips",
    "clusters",
)


@dataclass(frozen=True)
class ResourceVector:
    """Набор ресурсов в единицах квоты."""

    vcpu: int = 0
    ram_gb: int = 0
    disk_gb: int = 0
    load_balancers: int = 0
    public_ips: int = 0
    clusters: int = 0

    def __add__(self, other: ResourceVector) -> ResourceVector:
        return ResourceVector(**{f: getattr(self, f) + getattr(other, f) for f in RESOURCE_FIELDS})

    def __sub__(self, other: ResourceVector) -> ResourceVector:
        return ResourceVector(**{f: getattr(self, f) - getattr(other, f) for f in RESOURCE_FIELDS})

    def positive_part(self) -> ResourceVector:
        """Обнулить отрицательные значения."""
        return ResourceVector(**{f: max(getattr(self, f), 0) for f in RESOURCE_FIELDS})

    def is_zero(self) -> bool:
        return all(getattr(self, f) == 0 for f in RESOURCE_FIELDS)

    def exceeding(self, available: ResourceVector) -> list[tuple[str, int, int]]:
        """Список (ресурс, запрошено, доступно) для ресурсов, которых не хватает."""
        return [
            (f, getattr(self, f), max(getattr(available, f), 0))
            for f in RESOURCE_FIELDS
            if getattr(self, f) > 0 and getattr(self, f) > getattr(available, f)
        ]

    def as_dict(self) -> dict[str, int]:
        return asdict(self)

    @classmethod
    def from_mapping(cls, data: Mapping[str, object] | None) -> ResourceVector:
        if not data:
            return cls()
        names = {f.name for f in fields(cls)}
        return cls(**{k: int(v) for k, v in data.items() if k in names})  # type: ignore[call-overload]

    @classmethod
    def sum(cls, vectors: list[ResourceVector]) -> ResourceVector:
        total = cls()
        for v in vectors:
            total = total + v
        return total
