"""Справочные операции, шаблоны, квота и аудит."""

from __future__ import annotations

import uuid
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Response

from pier import audit, clusters, costs, quotas, schedules, templates
from pier.api.context import Ctx, get_ctx
from pier.api.schemas import (
    ActionOut,
    AuditList,
    AuditOut,
    CapabilitiesOut,
    ClusterCreate,
    CostEstimateOut,
    CostReportOut,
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
from pier.errors import InvalidRequest, NotFound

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


# --- Стоимость ---


@router.post(
    "/tenants/{tenant}/cost-estimates",
    tags=["Стоимость"],
    summary="Оценка стоимости кластера до создания",
    description="Запрос того же вида, что запрос на создание кластера. Кластер не создаётся.",
)
def estimate_cost(tenant: str, body: ClusterCreate, ctx: Ctx = Depends(get_ctx)) -> CostEstimateOut:
    ctx.authorize("cost.read", tenant=tenant, resource_id=tenant)
    with ctx.transaction() as session:
        template = templates.get_template(session, body.template_id)
        pools = (
            [clusters.PoolRequest(p.name, p.count, p.flavor, p.disk_gb) for p in body.node_pools]
            if body.node_pools is not None
            else None
        )
        draft = clusters.prepare(
            ctx.container.providers, template, name=body.name, pools=pools, ttl=body.ttl
        )
        catalogs = costs.ensure_catalogs(
            session, ctx.container.providers, template.provider, ctx.now()
        )
        share = None
        if body.sleep_schedule is not None:
            schedules.check_provider(ctx.container.providers, template.provider)
            share = schedules.sleeping_share(
                schedules.validate(body.sleep_schedule.timezone, body.sleep_schedule.raw_windows())
            )
        return CostEstimateOut.of(
            costs.estimate(draft.resources, catalogs[-1], sleeping_share=share)
        )


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


@router.get(
    "/tenants/{tenant}/costs",
    tags=["Стоимость"],
    summary="Отчёт по тенанту: стоимость по кластерам и экономия",
    description=(
        "Период задаётся параметрами from (включительно) и to (не включая). Дата без "
        "времени означает начало суток в UTC. По умолчанию текущий календарный месяц."
    ),
)
def cost_report(
    tenant: str,
    ctx: Ctx = Depends(get_ctx),
    since: Annotated[datetime | None, Query(alias="from")] = None,
    until: Annotated[datetime | None, Query(alias="to")] = None,
) -> CostReportOut:
    ctx.authorize("cost.read", tenant=tenant, resource_id=tenant)
    now = ctx.now()
    start = _utc(since) if since else now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    end = _utc(until) if until else now
    if end <= start:
        raise InvalidRequest("Конец периода должен быть позже начала")
    with ctx.transaction() as session:
        record = quotas.find_tenant(session, tenant)
        report = (
            costs.tenant_report(
                session,
                ctx.container.providers,
                record.id if record else None,
                start,
                # Будущее ещё не наступило: считать его нельзя.
                min(end, now),
                now=now,
                ttl_saving_cap=timedelta(hours=ctx.container.settings.costs.ttl_saving_cap_hours),
            )
            if min(end, now) > start
            else costs.Report(since=start, until=end, currency="RUB")
        )
        report.until = end
        return CostReportOut.of(tenant, report)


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
