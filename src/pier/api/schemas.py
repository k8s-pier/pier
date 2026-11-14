"""Форматы запросов и ответов публичного API."""

from __future__ import annotations

import base64
import uuid
from datetime import datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from pier import costs, quotas, schedules
from pier.errors import InvalidRequest
from pier.models import AuditRecord, Cluster, LifecycleEvent, SleepSchedule, Template
from pier.resources import ResourceVector
from pier.templates import NAME_PATTERN, TemplateDefaults, TemplateLimits


class Strict(BaseModel):
    """Запрос: неизвестные поля отклоняются, чтобы опечатка не прошла незамеченной."""

    model_config = ConfigDict(extra="forbid")


# --- Страницы ---


def encode_cursor(at: datetime, item_id: uuid.UUID) -> str:
    raw = f"{at.isoformat()}|{item_id}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str | None) -> tuple[datetime, uuid.UUID] | None:
    if not cursor:
        return None
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        at, _, item_id = raw.partition("|")
        return datetime.fromisoformat(at), uuid.UUID(item_id)
    except ValueError:
        raise InvalidRequest("Параметр cursor не разобран") from None


def decode_seq_cursor(cursor: str | None) -> int | None:
    if not cursor:
        return None
    if not cursor.isascii() or not cursor.isdigit():
        raise InvalidRequest("Параметр cursor не разобран")
    return int(cursor)


# --- Ресурсы и квота ---


class Resources(BaseModel):
    vcpu: int = Field(default=0, ge=0)
    ram_gb: int = Field(default=0, ge=0)
    disk_gb: int = Field(default=0, ge=0)
    load_balancers: int = Field(default=0, ge=0)
    public_ips: int = Field(default=0, ge=0)
    clusters: int = Field(default=0, ge=0)

    @classmethod
    def of(cls, vector: ResourceVector) -> Resources:
        return cls(**vector.as_dict())

    def vector(self) -> ResourceVector:
        return ResourceVector(**self.model_dump())


class QuotaLimit(Resources):
    model_config = ConfigDict(extra="forbid")


class QuotaIn(Strict):
    limit: QuotaLimit


class QuotaOut(BaseModel):
    tenant: str
    limit: Resources
    committed: Resources
    reserved: Resources
    available: Resources

    @classmethod
    def of(cls, tenant: str, usage: quotas.Usage) -> QuotaOut:
        return cls(
            tenant=tenant,
            limit=Resources.of(usage.limit),
            committed=Resources.of(usage.committed),
            reserved=Resources.of(usage.reserved),
            available=Resources.of(usage.available),
        )


# --- Справочники ---


class MeOut(BaseModel):
    id: str
    groups: list[str]
    roles: list[str]
    tenants: list[str]


class ActionOut(BaseModel):
    name: str
    resource_type: str
    description: str


class CapabilitiesOut(BaseModel):
    suspend: bool
    upgrade: bool
    volume_snapshots: bool
    volume_file_backup: bool
    public_api_endpoint: bool
    capacity_check: bool
    price_source: str


class ProviderOut(BaseModel):
    name: str
    capabilities: CapabilitiesOut


class FlavorOut(BaseModel):
    name: str
    vcpu: int
    ram_gb: int


class ProviderOptionsOut(BaseModel):
    flavors: list[FlavorOut]
    k8s_versions: list[str]
    zones: list[str]
    disk_types: list[str]


# --- Шаблоны ---


class TemplateIn(Strict):
    name: str = Field(pattern=NAME_PATTERN)
    description: str | None = None
    provider: str
    k8s_version: str
    defaults: TemplateDefaults
    limits: TemplateLimits = Field(default_factory=TemplateLimits)
    addons: list[dict[str, Any]] = Field(default_factory=list)


class TemplateUpdate(Strict):
    description: str | None = None
    k8s_version: str
    defaults: TemplateDefaults
    limits: TemplateLimits = Field(default_factory=TemplateLimits)
    addons: list[dict[str, Any]] = Field(default_factory=list)
    active: bool = True


class TemplateOut(BaseModel):
    id: uuid.UUID
    name: str
    description: str | None
    provider: str
    k8s_version: str
    defaults: TemplateDefaults
    limits: TemplateLimits
    addons: list[dict[str, Any]]
    active: bool

    @classmethod
    def of(cls, template: Template) -> TemplateOut:
        return cls(
            id=template.id,
            name=template.name,
            description=template.description,
            provider=template.provider,
            k8s_version=template.k8s_version,
            defaults=TemplateDefaults.model_validate(template.defaults),
            limits=TemplateLimits.model_validate(template.limits),
            addons=list(template.addons),
            active=template.active,
        )


class TemplateList(BaseModel):
    items: list[TemplateOut]
    next_cursor: str | None = None


# --- Кластеры ---


class NodePoolIn(Strict):
    name: str = Field(default="default", pattern=NAME_PATTERN)
    count: int = Field(ge=0)
    flavor: str | None = None
    disk_gb: int | None = Field(default=None, gt=0)


Day = Literal["mon", "tue", "wed", "thu", "fri", "sat", "sun"]


class SleepWindow(Strict):
    """Окно сна. Относится к дню начала; если конец не позже начала, окно
    заканчивается на следующий день."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    days: list[Day] = Field(min_length=1)
    start: str = Field(alias="from", pattern=r"^([01]\d|2[0-3]):[0-5]\d$", examples=["20:00"])
    end: str = Field(alias="to", pattern=r"^(([01]\d|2[0-3]):[0-5]\d|24:00)$", examples=["08:00"])


class SleepScheduleIn(Strict):
    # Название часового пояса из базы IANA, например Europe/Moscow.
    timezone: str = Field(min_length=1, max_length=64)
    windows: list[SleepWindow] = Field(min_length=1, max_length=schedules.MAX_WINDOWS)
    enabled: bool = True

    def raw_windows(self) -> list[dict[str, Any]]:
        return [w.model_dump(by_alias=True) for w in self.windows]


class TransitionOut(BaseModel):
    at: datetime
    action: Literal["sleep", "wake"]


class SleepScheduleOut(BaseModel):
    timezone: str
    windows: list[SleepWindow]
    enabled: bool
    set_by: str
    set_at: datetime
    # Ближайшая граница окна. Время в UTC.
    next: TransitionOut | None

    @classmethod
    def of(cls, schedule: SleepSchedule, now: datetime) -> SleepScheduleOut:
        upcoming = schedules.upcoming(schedule, now)
        return cls(
            timezone=schedule.timezone,
            windows=[SleepWindow.model_validate(w) for w in schedule.windows],
            enabled=schedule.enabled,
            set_by=schedule.set_by,
            set_at=schedule.set_at,
            next=TransitionOut(at=upcoming.at, action=upcoming.kind) if upcoming else None,
        )


class ClusterCreate(Strict):
    name: str = Field(pattern=NAME_PATTERN)
    template_id: uuid.UUID
    node_pools: list[NodePoolIn] | None = None
    # Длительность в формате ISO 8601, например P14D.
    ttl: timedelta | None = None
    sleep_schedule: SleepScheduleIn | None = None


class NodePoolScale(Strict):
    name: str = Field(default="default", pattern=NAME_PATTERN)
    count: int = Field(ge=0)


class ClusterPatch(Strict):
    """Передаются только изменяемые поля. ``ttl: null`` убирает срок жизни."""

    node_pools: list[NodePoolScale] | None = None
    ttl: timedelta | None = None


class ControlPlaneOut(BaseModel):
    count: int
    flavor: str
    disk_gb: int


class NodePoolOut(BaseModel):
    name: str
    flavor: str
    disk_gb: int
    count: int
    ready: int


class MoneyOut(BaseModel):
    amount: str
    currency: str
    period: str


class ClusterOut(BaseModel):
    id: uuid.UUID
    tenant: str
    name: str
    provider: str
    template_id: uuid.UUID
    k8s_version: str
    control_plane: ControlPlaneOut
    node_pools: list[NodePoolOut]
    desired_state: str
    phase: str
    phase_since: datetime
    last_error: str | None
    api_endpoint: str | None
    resources: Resources
    ttl_expires_at: datetime | None
    kubeconfig_issued: bool
    # Оценка стоимости работающего кластера по текущему каталогу цен.
    estimated_cost: MoneyOut | None = None
    created_by: str
    created_at: datetime

    @classmethod
    def of(cls, cluster: Cluster, estimated_cost: MoneyOut | None = None) -> ClusterOut:
        return cls(
            estimated_cost=estimated_cost,
            id=cluster.id,
            tenant=cluster.tenant.external_id,
            name=cluster.name,
            provider=cluster.provider,
            template_id=cluster.template_id,
            k8s_version=cluster.k8s_version,
            control_plane=ControlPlaneOut(**cluster.control_plane),
            node_pools=[
                NodePoolOut(
                    name=p.name,
                    flavor=p.flavor,
                    disk_gb=p.disk_gb,
                    count=p.desired_count,
                    ready=p.ready_count,
                )
                for p in cluster.node_pools
            ],
            desired_state=cluster.desired_state,
            phase=cluster.phase,
            phase_since=cluster.phase_since,
            last_error=cluster.last_error,
            api_endpoint=cluster.api_endpoint,
            resources=Resources.of(cluster.resource_vector()),
            ttl_expires_at=cluster.ttl_expires_at,
            kubeconfig_issued=cluster.kubeconfig_issued_at is not None,
            created_by=cluster.created_by,
            created_at=cluster.created_at,
        )


class ClusterList(BaseModel):
    items: list[ClusterOut]
    next_cursor: str | None = None


class LifecycleEventOut(BaseModel):
    id: uuid.UUID
    type: str
    at: datetime
    reason: str
    resources: dict[str, Resources]

    @classmethod
    def of(cls, event: LifecycleEvent) -> LifecycleEventOut:
        return cls(
            id=event.id,
            type=event.type,
            at=event.at,
            reason=event.reason,
            resources={k: Resources(**v) for k, v in event.resources.items()},
        )


class LifecycleEventList(BaseModel):
    items: list[LifecycleEventOut]
    next_cursor: str | None = None


# --- Стоимость ---


class BreakdownOut(BaseModel):
    resource: str
    quantity: int
    unit_price: str
    per_hour: str


class CatalogOut(BaseModel):
    provider: str
    valid_from: datetime
    source: str


class CostEstimateOut(BaseModel):
    """Денежные значения передаются строками, чтобы не терять точность."""

    currency: str
    per_hour: str
    per_month: str
    # Заполняется, если в запросе есть расписание сна.
    per_month_with_schedule: str | None = None
    breakdown: list[BreakdownOut]
    catalog: CatalogOut
    note: str = "Оценка по каталогу цен, не является счётом"

    @classmethod
    def of(cls, estimate: costs.Estimate) -> CostEstimateOut:
        return cls(
            currency=estimate.currency,
            per_hour=costs.money(estimate.per_hour),
            per_month=costs.money(estimate.per_month),
            per_month_with_schedule=costs.money(estimate.per_month_with_schedule)
            if estimate.per_month_with_schedule is not None
            else None,
            breakdown=[
                BreakdownOut(
                    resource=line.resource,
                    quantity=line.quantity,
                    unit_price=costs.money(line.unit_price),
                    per_hour=costs.money(line.per_hour),
                )
                for line in estimate.breakdown
            ],
            catalog=CatalogOut(
                provider=estimate.catalog.provider,
                valid_from=estimate.catalog.valid_from,
                source=estimate.catalog.source,
            ),
        )


class PeriodOut(BaseModel):
    since: datetime = Field(serialization_alias="from")
    until: datetime = Field(serialization_alias="to")


class SavedOut(BaseModel):
    by_schedule: str
    by_manual_sleep: str
    by_ttl: str


class ClusterCostOut(BaseModel):
    id: uuid.UUID
    name: str
    cost: str
    hours_running: float
    hours_sleeping: float
    saved: str


class CostReportOut(BaseModel):
    tenant: str
    period: PeriodOut
    currency: str
    total: str
    saved: SavedOut
    clusters: list[ClusterCostOut]

    @classmethod
    def of(cls, tenant: str, report: costs.Report) -> CostReportOut:
        return cls(
            tenant=tenant,
            period=PeriodOut(since=report.since, until=report.until),
            currency=report.currency,
            total=costs.money(report.total),
            saved=SavedOut(
                by_schedule=costs.money(report.saved("schedule")),
                by_manual_sleep=costs.money(report.saved("sleep")),
                by_ttl=costs.money(report.saved("ttl")),
            ),
            clusters=[
                ClusterCostOut(
                    id=line.cluster_id,
                    name=line.name,
                    cost=costs.money(line.cost),
                    hours_running=round(float(line.hours_running), 2),
                    hours_sleeping=round(float(line.hours_sleeping), 2),
                    saved=costs.money(line.saved),
                )
                for line in report.clusters
            ],
        )


# --- Аудит ---


class AuditResource(BaseModel):
    type: str
    id: str


class AuditOut(BaseModel):
    id: uuid.UUID
    at: datetime
    subject: str
    action: str
    resource: AuditResource
    decision: Literal["allow", "deny", "unavailable", "not_required"]
    outcome: Literal["accepted", "rejected", "succeeded", "failed"]
    basis: dict[str, Any] | None
    detail: str | None
    request_id: str | None

    @classmethod
    def of(cls, entry: AuditRecord) -> AuditOut:
        return cls(
            id=entry.id,
            at=entry.at,
            subject=entry.subject,
            action=entry.action,
            resource=AuditResource(type=entry.resource_type, id=entry.resource_id),
            decision=entry.decision,
            outcome=entry.outcome,
            basis=entry.basis,
            detail=entry.detail,
            request_id=entry.request_id,
        )


class AuditList(BaseModel):
    items: list[AuditOut]
    next_cursor: str | None = None


class Problem(BaseModel):
    """Ошибка в формате Problem Details (RFC 9457)."""

    model_config = ConfigDict(extra="allow")

    type: str
    title: str
    status: int
    code: str
    detail: str | None = None
    request_id: str | None = None
