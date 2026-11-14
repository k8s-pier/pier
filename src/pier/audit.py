"""Журнал действий (K-14). Записи только добавляются."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from pier.models import AuditRecord

SYSTEM_SCHEDULER = "system:scheduler"
SYSTEM_RECONCILER = "system:reconciler"


def record(
    session: Session,
    *,
    tenant: str | None,
    subject: str,
    action: str,
    resource_type: str,
    resource_id: str,
    decision: str,
    outcome: str,
    at: datetime,
    basis: dict[str, Any] | None = None,
    detail: str | None = None,
    request_id: str | None = None,
) -> AuditRecord:
    entry = AuditRecord(
        tenant=tenant,
        subject=subject,
        action=action,
        resource_type=resource_type,
        resource_id=resource_id,
        decision=decision,
        outcome=outcome,
        at=at,
        basis=basis,
        detail=detail,
        request_id=request_id,
    )
    session.add(entry)
    return entry


def list_records(
    session: Session,
    tenant: str,
    *,
    since: datetime | None = None,
    until: datetime | None = None,
    limit: int = 50,
    before_seq: int | None = None,
) -> Sequence[AuditRecord]:
    """Записи тенанта, новые первыми. ``before_seq`` это номер последней записи прошлой страницы."""
    query = select(AuditRecord).where(AuditRecord.tenant == tenant)
    if since is not None:
        query = query.where(AuditRecord.at >= since)
    if until is not None:
        query = query.where(AuditRecord.at < until)
    if before_seq is not None:
        query = query.where(AuditRecord.seq < before_seq)
    query = query.order_by(AuditRecord.seq.desc()).limit(limit)
    return session.scalars(query).all()
