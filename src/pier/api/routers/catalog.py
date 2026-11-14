"""Справочные операции, шаблоны, квота и аудит."""

from __future__ import annotations

import uuid
from dataclasses import asdict
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Response

from pier import audit, quotas, templates
from pier.api.context import Ctx, get_ctx
from pier.api.schemas import (
    ActionOut,
    AuditList,
    AuditOut,
    CapabilitiesOut,
    FlavorOut,
    MeOut,
    ProviderOptionsOut,
    ProviderOut,
    QuotaIn,
    QuotaOut,
    TemplateIn,
    TemplateList,
    TemplateOut,
    TemplateUpdate,
    decode_seq_cursor,
)
from pier.authz import ACTIONS
from pier.errors import NotFound

router = APIRouter(prefix="/api/v1")

Limit = Annotated[int, Query(ge=1, le=200)]


# --- Только токен ---


@router.get("/me", tags=["Справочники"], summary="Кто я")
def me(ctx: Ctx = Depends(get_ctx)) -> MeOut:
    s = ctx.subject
    return MeOut(id=s.id, groups=list(s.groups), roles=list(s.roles), tenants=list(s.tenants))


@router.get("/actions", tags=["Справочники"], summary="Действия, которые проверяет сервис")
def actions(ctx: Ctx = Depends(get_ctx)) -> list[ActionOut]:
    return [ActionOut(**asdict(a)) for a in ACTIONS]


@router.get("/providers", tags=["Справочники"], summary="Провайдеры и их возможности")
def providers(ctx: Ctx = Depends(get_ctx)) -> list[ProviderOut]:
    registry = ctx.container.providers
    return [
        ProviderOut(
            name=name, capabilities=CapabilitiesOut(**asdict(registry.get(name).capabilities()))
        )
        for name in registry.names()
    ]


@router.get(
    "/providers/{provider}/options",
    tags=["Справочники"],
    summary="Типоразмеры, версии Kubernetes, зоны",
)
def provider_options(provider: str, ctx: Ctx = Depends(get_ctx)) -> ProviderOptionsOut:
    if provider not in ctx.container.providers:
        raise NotFound("Провайдер не найден")
    options = ctx.container.providers.get(provider).list_options()
    return ProviderOptionsOut(
        flavors=[FlavorOut(**asdict(f)) for f in options.flavors],
        k8s_versions=list(options.k8s_versions),
        zones=list(options.zones),
        disk_types=list(options.disk_types),
    )


# --- Шаблоны ---


@router.get("/templates", tags=["Шаблоны"], summary="Список шаблонов")
def list_templates(ctx: Ctx = Depends(get_ctx), include_inactive: bool = False) -> TemplateList:
    ctx.authorize("template.read", tenant=None, resource_id="*")
    with ctx.transaction() as session:
        rows = templates.list_templates(session, include_inactive=include_inactive)
        return TemplateList(items=[TemplateOut.of(t) for t in rows])


@router.get("/templates/{template_id}", tags=["Шаблоны"], summary="Шаблон")
def get_template(template_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> TemplateOut:
    ctx.authorize("template.read", tenant=None, resource_id=str(template_id))
    with ctx.transaction() as session:
        return TemplateOut.of(templates.get_template(session, template_id))


@router.post("/templates", status_code=201, tags=["Шаблоны"], summary="Создать шаблон")
def create_template(body: TemplateIn, ctx: Ctx = Depends(get_ctx)) -> TemplateOut:
    ctx.authorize("template.manage", tenant=None, resource_id="new", properties={"name": body.name})
    with ctx.transaction() as session:
        template = templates.create_template(
            session,
            ctx.container.providers,
            name=body.name,
            description=body.description,
            provider=body.provider,
            k8s_version=body.k8s_version,
            defaults=body.defaults,
            limits=body.limits,
            addons=body.addons,
        )
        ctx.audit(
            session,
            "template.manage",
            tenant=None,
            resource_type="template",
            resource_id=str(template.id),
            outcome="succeeded",
            detail="создан",
        )
        return TemplateOut.of(template)


@router.put("/templates/{template_id}", tags=["Шаблоны"], summary="Изменить шаблон")
def update_template(
    template_id: uuid.UUID, body: TemplateUpdate, ctx: Ctx = Depends(get_ctx)
) -> TemplateOut:
    ctx.authorize("template.manage", tenant=None, resource_id=str(template_id))
    with ctx.transaction() as session:
        template = templates.update_template(
            session,
            ctx.container.providers,
            templates.get_template(session, template_id),
            description=body.description,
            k8s_version=body.k8s_version,
            defaults=body.defaults,
            limits=body.limits,
            addons=body.addons,
            active=body.active,
        )
        ctx.audit(
            session,
            "template.manage",
            tenant=None,
            resource_type="template",
            resource_id=str(template.id),
            outcome="succeeded",
            detail="изменён",
        )
        return TemplateOut.of(template)


@router.delete(
    "/templates/{template_id}",
    status_code=204,
    tags=["Шаблоны"],
    summary="Удалить шаблон",
    description="Шаблон, на который ссылаются кластеры, не удаляется, а выключается.",
)
def delete_template(template_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> Response:
    ctx.authorize("template.manage", tenant=None, resource_id=str(template_id))
    with ctx.transaction() as session:
        removed = templates.delete_template(session, templates.get_template(session, template_id))
        ctx.audit(
            session,
            "template.manage",
            tenant=None,
            resource_type="template",
            resource_id=str(template_id),
            outcome="succeeded",
            detail="удалён" if removed else "выключен",
        )
    return Response(status_code=204)


# --- Квота ---


@router.get("/tenants/{tenant}/quota", tags=["Квоты"], summary="Квота: предел, занято, бронь")
def get_quota(tenant: str, ctx: Ctx = Depends(get_ctx)) -> QuotaOut:
    ctx.authorize("quota.read", tenant=tenant, resource_id=tenant)
    with ctx.transaction() as session:
        record = quotas.find_tenant(session, tenant)
        return QuotaOut.of(tenant, quotas.usage(session, record.id if record else None))


@router.put(
    "/tenants/{tenant}/quota",
    tags=["Квоты"],
    summary="Установить квоту",
    description="Создаёт запись о тенанте, если её нет.",
)
def set_quota(tenant: str, body: QuotaIn, ctx: Ctx = Depends(get_ctx)) -> QuotaOut:
    limit = body.limit.vector()
    ctx.authorize(
        "quota.set", tenant=tenant, resource_id=tenant, properties={"requested": limit.as_dict()}
    )
    with ctx.transaction() as session:
        record = quotas.set_limit(session, tenant, limit)
        ctx.audit(
            session,
            "quota.set",
            tenant=tenant,
            resource_type="tenant",
            resource_id=tenant,
            outcome="succeeded",
        )
        return QuotaOut.of(tenant, quotas.usage(session, record.id))


# --- Аудит ---


@router.get("/tenants/{tenant}/audit", tags=["Аудит"], summary="Журнал действий тенанта")
def list_audit(
    tenant: str,
    ctx: Ctx = Depends(get_ctx),
    since: Annotated[datetime | None, Query(alias="from")] = None,
    until: Annotated[datetime | None, Query(alias="to")] = None,
    limit: Limit = 50,
    cursor: str | None = None,
) -> AuditList:
    ctx.authorize("audit.read", tenant=tenant, resource_id=tenant)
    with ctx.transaction() as session:
        rows = audit.list_records(
            session,
            tenant,
            since=since,
            until=until,
            limit=limit + 1,
            before_seq=decode_seq_cursor(cursor),
        )
    page, more = rows[:limit], len(rows) > limit
    return AuditList(
        items=[AuditOut.of(r) for r in page],
        next_cursor=str(page[-1].seq) if more else None,
    )
