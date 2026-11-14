"""Кластеры тенанта."""

from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Response

from pier import clusters, events, quotas, schedules, templates
from pier.api.context import Ctx, get_ctx
from pier.api.schemas import (
    ClusterCreate,
    ClusterList,
    ClusterOut,
    ClusterPatch,
    LifecycleEventList,
    LifecycleEventOut,
    SleepScheduleIn,
    SleepScheduleOut,
    decode_cursor,
    encode_cursor,
)
from pier.errors import (
    AlreadyIssued,
    InvalidRequest,
    InvalidState,
    NotFound,
    ProviderUnavailable,
)
from pier.phases import Phase
from pier.providers.base import ProviderError

router = APIRouter(prefix="/api/v1/tenants/{tenant}/clusters", tags=["Кластеры"])

Limit = Annotated[int, Query(ge=1, le=200)]


@router.get("", summary="Список кластеров тенанта")
def list_clusters(
    tenant: str,
    ctx: Ctx = Depends(get_ctx),
    limit: Limit = 50,
    cursor: str | None = None,
    include_deleted: bool = False,
) -> ClusterList:
    ctx.authorize("cluster.list", tenant=tenant, resource_id=tenant)
    with ctx.transaction() as session:
        record = quotas.find_tenant(session, tenant)
        rows = clusters.list_clusters(
            session,
            record.id if record else None,
            limit=limit + 1,
            after=decode_cursor(cursor),
            include_deleted=include_deleted,
        )
    page, more = rows[:limit], len(rows) > limit
    return ClusterList(
        items=ctx.present(page),
        next_cursor=encode_cursor(page[-1].created_at, page[-1].id) if more else None,
    )


@router.post("", status_code=202, summary="Создать кластер")
def create_cluster(tenant: str, body: ClusterCreate, ctx: Ctx = Depends(get_ctx)) -> ClusterOut:
    with ctx.transaction() as session:
        template = templates.get_template(session, body.template_id)
    draft = clusters.prepare(
        ctx.container.providers,
        template,
        name=body.name,
        pools=[clusters.PoolRequest(p.name, p.count, p.flavor, p.disk_gb) for p in body.node_pools]
        if body.node_pools is not None
        else None,
        ttl=body.ttl,
    )
    if body.sleep_schedule is not None:
        schedules.check_provider(ctx.container.providers, template.provider)
        schedules.validate(body.sleep_schedule.timezone, body.sleep_schedule.raw_windows())
    properties = {
        "name": body.name,
        "provider": template.provider,
        "requested": draft.resources.as_dict(),
    }
    ctx.authorize("cluster.create", tenant=tenant, resource_id="new", properties=properties)
    if body.ttl is not None or body.sleep_schedule is not None:
        # Срок жизни или расписание задал пользователь: это отдельное действие.
        ctx.authorize("cluster.schedule", tenant=tenant, resource_id="new", properties=properties)

    with ctx.transaction() as session:
        cluster = clusters.create_cluster(
            session,
            tenant=quotas.find_tenant(session, tenant),
            draft=draft,
            subject=ctx.subject.id,
            now=ctx.now(),
        )
        if body.sleep_schedule is not None:
            schedules.put(
                session,
                ctx.container.providers,
                cluster,
                timezone=body.sleep_schedule.timezone,
                windows=body.sleep_schedule.raw_windows(),
                enabled=body.sleep_schedule.enabled,
                subject=ctx.subject.id,
                now=ctx.now(),
            )
        ctx.audit(
            session,
            "cluster.create",
            tenant=tenant,
            resource_type="cluster",
            resource_id=str(cluster.id),
        )
    ctx.container.queue.reconcile(cluster.id)
    return ctx.present_one(cluster)


@router.get("/{cluster_id}", summary="Кластер")
def get_cluster(tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> ClusterOut:
    ctx.authorize_cluster(tenant, cluster_id, "cluster.read")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id)
    return ctx.present_one(cluster)


@router.patch(
    "/{cluster_id}",
    summary="Изменить размеры узловых пулов или срок жизни",
    responses={202: {"model": ClusterOut, "description": "Изменение размеров принято"}},
)
def patch_cluster(
    tenant: str,
    cluster_id: uuid.UUID,
    body: ClusterPatch,
    response: Response,
    ctx: Ctx = Depends(get_ctx),
) -> ClusterOut:
    scale = body.node_pools is not None
    schedule = "ttl" in body.model_fields_set
    if not scale and not schedule:
        raise InvalidRequest("Не передано ни одного изменяемого поля")
    # Запрос может менять несколько полей: решение запрашивается по каждому действию.
    actions = [
        a for a, wanted in (("cluster.scale", scale), ("cluster.schedule", schedule)) if wanted
    ]
    requested = {p.name: p.count for p in body.node_pools or []}
    ctx.authorize_cluster(
        tenant,
        cluster_id,
        *actions,
        properties={"requested_node_pools": requested} if scale else None,
    )

    scaled = False
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id, lock=True)
        if scale:
            scaled = clusters.request_scale(
                session, ctx.container.providers, cluster, requested, now=ctx.now()
            )
            ctx.audit(
                session,
                "cluster.scale",
                tenant=tenant,
                resource_type="cluster",
                resource_id=str(cluster.id),
            )
        if schedule:
            clusters.set_ttl(session, cluster, body.ttl, subject=ctx.subject.id, now=ctx.now())
            ctx.audit(
                session,
                "cluster.schedule",
                tenant=tenant,
                resource_type="cluster",
                resource_id=str(cluster.id),
            )
    if scaled:
        ctx.container.queue.reconcile(cluster.id)
        response.status_code = 202
    return ctx.present_one(cluster)


@router.delete("/{cluster_id}", status_code=202, summary="Удалить кластер")
def delete_cluster(tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> ClusterOut:
    ctx.authorize_cluster(tenant, cluster_id, "cluster.delete")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id, lock=True)
        if clusters.request_delete(cluster, now=ctx.now()):
            ctx.audit(
                session,
                "cluster.delete",
                tenant=tenant,
                resource_type="cluster",
                resource_id=str(cluster.id),
            )
    ctx.container.queue.reconcile(cluster.id)
    return ctx.present_one(cluster)


@router.post("/{cluster_id}/sleep", status_code=202, summary="Усыпить")
def sleep_cluster(tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> ClusterOut:
    ctx.authorize_cluster(tenant, cluster_id, "cluster.sleep")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id, lock=True)
        clusters.request_sleep(ctx.container.providers, cluster, now=ctx.now())
        ctx.audit(
            session,
            "cluster.sleep",
            tenant=tenant,
            resource_type="cluster",
            resource_id=str(cluster.id),
        )
    ctx.container.queue.reconcile(cluster.id)
    return ctx.present_one(cluster)


@router.post("/{cluster_id}/wake", status_code=202, summary="Разбудить")
def wake_cluster(tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> ClusterOut:
    ctx.authorize_cluster(tenant, cluster_id, "cluster.wake")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id, lock=True)
        clusters.request_wake(cluster, now=ctx.now())
        ctx.audit(
            session,
            "cluster.wake",
            tenant=tenant,
            resource_type="cluster",
            resource_id=str(cluster.id),
        )
    ctx.container.queue.reconcile(cluster.id)
    return ctx.present_one(cluster)


@router.post("/{cluster_id}/retry", status_code=202, summary="Повторить операцию из фазы «ошибка»")
def retry_cluster(tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> ClusterOut:
    # Проверяется действие исходной операции, поэтому сначала нужно узнать, какой она была.
    with ctx.transaction() as session:
        found = clusters.find_cluster(session, tenant, cluster_id)
        action = clusters.retry_action(found) if found else "cluster.scale"
    ctx.authorize_cluster(tenant, cluster_id, action)
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id, lock=True)
        if clusters.retry_action(cluster) != action:
            raise InvalidState("Состояние кластера изменилось, повторите запрос")
        clusters.request_retry(cluster, now=ctx.now())
        ctx.audit(
            session,
            action,
            tenant=tenant,
            resource_type="cluster",
            resource_id=str(cluster.id),
            detail="повтор",
        )
    ctx.container.queue.reconcile(cluster.id)
    return ctx.present_one(cluster)


@router.post(
    "/{cluster_id}/kubeconfig",
    summary="Получить kubeconfig (один раз)",
    response_class=Response,
    responses={200: {"content": {"application/yaml": {}}, "description": "Файл kubeconfig"}},
)
def issue_kubeconfig(tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> Response:
    ctx.authorize_cluster(tenant, cluster_id, "cluster.access")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id)
    if cluster.phase != Phase.READY:
        raise InvalidState(f"kubeconfig выдаётся в фазе ready, текущая фаза {cluster.phase}")
    if cluster.kubeconfig_issued_at is not None:
        raise AlreadyIssued()

    # Сначала чтение, затем отметка: сбой чтения не расходует единственную выдачу.
    try:
        kubeconfig = ctx.container.providers.get(cluster.provider).get_kubeconfig(
            clusters.ref_of(cluster)
        )
    except ProviderError as exc:
        raise ProviderUnavailable(f"Не удалось прочитать kubeconfig: {exc}") from None

    with ctx.transaction() as session:
        # Файл получает только тот запрос, которому удалось поставить отметку.
        if not clusters.mark_kubeconfig_issued(session, cluster.id, ctx.now()):
            raise AlreadyIssued()
        ctx.audit(
            session,
            "cluster.access",
            tenant=tenant,
            resource_type="cluster",
            resource_id=str(cluster.id),
            outcome="succeeded",
        )
    return Response(
        content=kubeconfig,
        media_type="application/yaml",
        headers={
            "Content-Disposition": f'attachment; filename="{cluster.name}.kubeconfig"',
            "Cache-Control": "no-store",
        },
    )


@router.get("/{cluster_id}/schedule", summary="Расписание сна")
def get_schedule(
    tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)
) -> SleepScheduleOut:
    ctx.authorize_cluster(tenant, cluster_id, "cluster.read")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id)
        schedule = schedules.find(session, cluster.id)
        if schedule is None:
            raise NotFound("У кластера нет расписания сна")
        return SleepScheduleOut.of(schedule, ctx.now())


@router.put(
    "/{cluster_id}/schedule",
    summary="Задать расписание сна",
    description=(
        "Заменяет расписание целиком. Расписание меняет состояние кластера только на "
        "границах окон: если сейчас идёт окно сна, кластер уснёт на следующем начале окна."
    ),
)
def put_schedule(
    tenant: str, cluster_id: uuid.UUID, body: SleepScheduleIn, ctx: Ctx = Depends(get_ctx)
) -> SleepScheduleOut:
    ctx.authorize_cluster(tenant, cluster_id, "cluster.schedule")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id, lock=True)
        schedule = schedules.put(
            session,
            ctx.container.providers,
            cluster,
            timezone=body.timezone,
            windows=body.raw_windows(),
            enabled=body.enabled,
            subject=ctx.subject.id,
            now=ctx.now(),
        )
        ctx.audit(
            session,
            "cluster.schedule",
            tenant=tenant,
            resource_type="cluster",
            resource_id=str(cluster.id),
            detail="расписание сна задано",
        )
        return SleepScheduleOut.of(schedule, ctx.now())


@router.delete("/{cluster_id}/schedule", status_code=204, summary="Убрать расписание сна")
def delete_schedule(tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)) -> Response:
    ctx.authorize_cluster(tenant, cluster_id, "cluster.schedule")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id, lock=True)
        if schedules.remove(session, cluster.id):
            ctx.audit(
                session,
                "cluster.schedule",
                tenant=tenant,
                resource_type="cluster",
                resource_id=str(cluster.id),
                detail="расписание сна убрано",
            )
    return Response(status_code=204)


@router.get("/{cluster_id}/events", summary="История: события жизненного цикла")
def list_events(
    tenant: str, cluster_id: uuid.UUID, ctx: Ctx = Depends(get_ctx)
) -> LifecycleEventList:
    ctx.authorize_cluster(tenant, cluster_id, "cluster.read")
    with ctx.transaction() as session:
        cluster = clusters.get_cluster(session, tenant, cluster_id)
        rows = events.list_lifecycle(session, cluster.id)
    return LifecycleEventList(items=[LifecycleEventOut.of(e) for e in rows])
