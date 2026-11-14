"""Шаблоны кластеров (K-10).

Шаблон задаёт провайдера, версию Kubernetes, значения по умолчанию и допустимые
пределы. Пользователь выбирает из проверенных вариантов и не может заказать
неработающее сочетание.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import timedelta
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from pier.errors import NameConflict, NotFound, ValidationFailed
from pier.models import Cluster, Template
from pier.providers import ProviderRegistry

NAME_PATTERN = r"^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$"


class NodeGroupDefaults(BaseModel):
    model_config = ConfigDict(extra="forbid")

    count: int = Field(ge=0)
    flavor: str
    disk_gb: int = Field(gt=0)


class NodePoolDefaults(NodeGroupDefaults):
    name: str = Field(default="default", pattern=NAME_PATTERN)


class TemplateDefaults(BaseModel):
    model_config = ConfigDict(extra="forbid")

    control_plane: NodeGroupDefaults
    node_pools: list[NodePoolDefaults] = Field(min_length=1)
    zone: str
    public_api: bool = False
    # Срок жизни по умолчанию. Пусто: кластер живёт, пока его не удалят.
    ttl: timedelta | None = None

    @model_validator(mode="after")
    def _unique_pool_names(self) -> TemplateDefaults:
        names = [p.name for p in self.node_pools]
        if len(names) != len(set(names)):
            raise ValueError("имена узловых пулов повторяются")
        return self


class TemplateLimits(BaseModel):
    model_config = ConfigDict(extra="forbid")

    min_nodes_per_pool: int = Field(default=0, ge=0)
    max_nodes_per_pool: int = Field(default=10, ge=1)
    max_node_pools: int = Field(default=1, ge=1)
    # Пустой список: разрешены все типоразмеры провайдера.
    flavors: list[str] = Field(default_factory=list)
    min_disk_gb: int = Field(default=20, gt=0)
    max_disk_gb: int = Field(default=500, gt=0)
    max_ttl: timedelta | None = None


def list_templates(session: Session, *, include_inactive: bool = False) -> Sequence[Template]:
    query = select(Template).order_by(Template.name)
    if not include_inactive:
        query = query.where(Template.active.is_(True))
    return session.scalars(query).all()


def get_template(session: Session, template_id: uuid.UUID) -> Template:
    template = session.get(Template, template_id)
    if template is None:
        raise NotFound("Шаблон не найден")
    return template


def validate_template(
    providers: ProviderRegistry,
    provider: str,
    k8s_version: str,
    defaults: TemplateDefaults,
    limits: TemplateLimits,
) -> None:
    """Проверить, что шаблон описывает сочетание, которое провайдер может создать."""
    if provider not in providers:
        raise ValidationFailed(f"Провайдер {provider} не включён")
    options = providers.get(provider).list_options()
    problems: list[str] = []
    if k8s_version not in options.k8s_versions:
        problems.append(f"версия Kubernetes {k8s_version} недоступна у провайдера")
    if defaults.zone not in options.zones:
        problems.append(f"зона {defaults.zone} недоступна у провайдера")
    if defaults.control_plane.count not in (1, 3):
        problems.append("число управляющих узлов должно быть 1 или 3")
    if defaults.public_api and not providers.get(provider).capabilities().public_api_endpoint:
        problems.append("провайдер не даёт публичный адрес API")
    known = {f.name for f in options.flavors}
    used = {defaults.control_plane.flavor, *(p.flavor for p in defaults.node_pools)}
    for flavor in sorted((used | set(limits.flavors)) - known):
        problems.append(f"типоразмер {flavor} неизвестен провайдеру")
    if limits.min_nodes_per_pool > limits.max_nodes_per_pool:
        problems.append("нижний предел узлов в пуле больше верхнего")
    if len(defaults.node_pools) > limits.max_node_pools:
        problems.append("пулов по умолчанию больше, чем разрешено пределом")
    for pool in defaults.node_pools:
        if not limits.min_nodes_per_pool <= pool.count <= limits.max_nodes_per_pool:
            problems.append(f"пул {pool.name}: число узлов по умолчанию вне пределов")
    if problems:
        raise ValidationFailed("; ".join(problems), violations=problems)


def create_template(
    session: Session,
    providers: ProviderRegistry,
    *,
    name: str,
    description: str | None,
    provider: str,
    k8s_version: str,
    defaults: TemplateDefaults,
    limits: TemplateLimits,
    addons: list[Any],
) -> Template:
    validate_template(providers, provider, k8s_version, defaults, limits)
    template = Template(
        name=name,
        description=description,
        provider=provider,
        k8s_version=k8s_version,
        defaults=defaults.model_dump(mode="json"),
        limits=limits.model_dump(mode="json"),
        addons=addons,
    )
    session.add(template)
    try:
        with session.begin_nested():
            session.flush()
    except IntegrityError:
        raise NameConflict(f"Шаблон с именем {name} уже есть") from None
    return template


def update_template(
    session: Session,
    providers: ProviderRegistry,
    template: Template,
    *,
    description: str | None,
    k8s_version: str,
    defaults: TemplateDefaults,
    limits: TemplateLimits,
    addons: list[Any],
    active: bool,
) -> Template:
    """Изменить шаблон. Уже созданные кластеры не меняются: они хранят свои параметры."""
    validate_template(providers, template.provider, k8s_version, defaults, limits)
    template.description = description
    template.k8s_version = k8s_version
    template.defaults = defaults.model_dump(mode="json")
    template.limits = limits.model_dump(mode="json")
    template.addons = addons
    template.active = active
    session.flush()
    return template


def delete_template(session: Session, template: Template) -> bool:
    """Удалить шаблон. Если на него ссылаются кластеры, он выключается, а не удаляется.

    Возвращает True, если запись удалена, False, если выключена.
    """
    in_use = session.scalar(select(Cluster.id).where(Cluster.template_id == template.id).limit(1))
    if in_use is not None:
        template.active = False
        session.flush()
        return False
    session.delete(template)
    session.flush()
    return True
