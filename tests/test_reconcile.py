"""Квоты и цикл согласования на PostgreSQL с адаптером без внешних систем."""

from __future__ import annotations

import threading
import uuid
from datetime import timedelta
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from pier import clusters, events, quotas, scheduler, templates
from pier.config import ReconcileSettings
from pier.errors import ClusterBusy, InvalidState, NameConflict, QuotaExceeded, ValidationFailed
from pier.models import AuditRecord, Cluster, OutboxEvent
from pier.phases import Phase
from pier.providers import ProviderRegistry
from pier.providers.base import InfraState, PermanentError, TransientError
from pier.providers.fake import FakeAdapter
from pier.reconcile import Reconciler
from pier.resources import ResourceVector
from pier.templates import TemplateDefaults, TemplateLimits
from tests.conftest import ROOMY, SMALL, TEMPLATE_BODY, FakeClock

pytestmark = pytest.mark.db

SMALL_VECTOR = ResourceVector(**SMALL)


class Lab:
    """Тенант с квотой и шаблоном и короткие команды над кластером."""

    def __init__(
        self,
        sessions: sessionmaker[Session],
        providers: ProviderRegistry,
        reconciler: Reconciler,
        clock: FakeClock,
    ) -> None:
        self.sessions = sessions
        self.providers = providers
        self.reconciler = reconciler
        self.clock = clock
        with sessions.begin() as session:
            self.tenant_id = quotas.set_limit(session, "team-a", ResourceVector(**ROOMY)).id
            self.template_id = templates.create_template(
                session,
                providers,
                name="small",
                description=None,
                provider="fake",
                k8s_version="1.31",
                defaults=TemplateDefaults.model_validate(TEMPLATE_BODY["defaults"]),
                limits=TemplateLimits.model_validate(TEMPLATE_BODY["limits"]),
                addons=[],
            ).id

    def create(self, name: str = "lab-01", ttl: timedelta | None = None) -> uuid.UUID:
        with self.sessions.begin() as session:
            draft = clusters.prepare(
                self.providers,
                templates.get_template(session, self.template_id),
                name=name,
                pools=None,
                ttl=ttl,
            )
            return clusters.create_cluster(
                session,
                tenant=quotas.find_tenant(session, "team-a"),
                draft=draft,
                subject="alice",
                now=self.clock(),
            ).id

    def ready(self, name: str = "lab-01") -> uuid.UUID:
        cluster_id = self.create(name)
        self.reconciler.run_until_settled(cluster_id)
        assert self.get(cluster_id).phase == Phase.READY
        return cluster_id

    def get(self, cluster_id: uuid.UUID) -> Cluster:
        with self.sessions() as session:
            cluster = session.get(Cluster, cluster_id)
            assert cluster is not None
            return cluster

    def change(self, cluster_id: uuid.UUID, action: Any) -> None:
        with self.sessions.begin() as session:
            action(session, clusters.get_cluster(session, "team-a", cluster_id, lock=True))

    def usage(self) -> quotas.Usage:
        with self.sessions() as session:
            return quotas.usage(session, self.tenant_id)

    def lifecycle(self, cluster_id: uuid.UUID) -> list[tuple[str, str]]:
        with self.sessions() as session:
            return [(e.type, e.reason) for e in events.list_lifecycle(session, cluster_id)]

    def outbox(self) -> list[str]:
        with self.sessions() as session:
            return list(session.scalars(select(OutboxEvent.type).order_by(OutboxEvent.seq)))


@pytest.fixture
def lab(
    sessions: sessionmaker[Session],
    providers: ProviderRegistry,
    reconciler: Reconciler,
    clock: FakeClock,
) -> Lab:
    return Lab(sessions, providers, reconciler, clock)


# --- Квоты ---


def test_reservation_counts_from_the_moment_of_request(lab: Lab) -> None:
    lab.create()
    usage = lab.usage()
    assert usage.reserved == SMALL_VECTOR
    assert usage.committed.is_zero()
    assert usage.available == ResourceVector(**ROOMY) - SMALL_VECTOR


def test_quota_exceeded_lists_lacking_resources(lab: Lab) -> None:
    with lab.sessions.begin() as session:
        quotas.set_limit(session, "team-a", ResourceVector(vcpu=4, ram_gb=64, clusters=1))
    with pytest.raises(QuotaExceeded) as caught:
        lab.create()
    lacking = {v["resource"]: v for v in caught.value.extra["violations"]}
    assert lacking["vcpu"] == {"resource": "vcpu", "requested": 6, "available": 4}
    assert "ram_gb" not in lacking
    # Отклонённый запрос не оставляет ни кластера, ни брони.
    assert lab.usage().reserved.is_zero()
    with lab.sessions() as session:
        assert session.scalars(select(Cluster)).all() == []


def test_tenant_without_quota_cannot_create(lab: Lab) -> None:
    with lab.sessions.begin() as session:
        draft = clusters.prepare(
            lab.providers,
            templates.get_template(session, lab.template_id),
            name="x",
            pools=None,
            ttl=None,
        )
        with pytest.raises(QuotaExceeded):
            clusters.create_cluster(
                session, tenant=None, draft=draft, subject="alice", now=lab.clock()
            )


def test_lowering_quota_below_usage_keeps_clusters(lab: Lab) -> None:
    cluster_id = lab.ready()
    with lab.sessions.begin() as session:
        quotas.set_limit(session, "team-a", ResourceVector(vcpu=1, clusters=1))
    assert lab.get(cluster_id).phase == Phase.READY
    assert lab.usage().available.is_zero()
    with pytest.raises(QuotaExceeded):
        lab.create("lab-02")


def test_concurrent_requests_cannot_exceed_quota(lab: Lab) -> None:
    """Квоты хватает на один кластер, запросов восемь одновременно: проходит ровно один."""
    with lab.sessions.begin() as session:
        quotas.set_limit(session, "team-a", SMALL_VECTOR)
    barrier = threading.Barrier(8)
    outcomes: list[str] = []

    def attempt(index: int) -> None:
        barrier.wait()
        try:
            lab.create(f"lab-{index:02d}")
            outcomes.append("created")
        except QuotaExceeded:
            outcomes.append("quota")

    threads = [threading.Thread(target=attempt, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert sorted(outcomes) == ["created"] + ["quota"] * 7
    assert lab.usage().reserved == SMALL_VECTOR


def test_name_is_unique_among_living_clusters(lab: Lab) -> None:
    first = lab.ready("lab-01")
    with pytest.raises(NameConflict):
        lab.create("lab-01")
    # Отклонённый повтор не занял квоту.
    assert lab.usage().reserved.is_zero()
    lab.change(first, lambda s, c: clusters.request_delete(c, now=lab.clock()))
    lab.reconciler.run_until_settled(first)
    lab.create("lab-01")  # имя удалённого кластера свободно


# --- Создание ---


def test_create_reaches_ready(lab: Lab, adapter: FakeAdapter) -> None:
    cluster_id = lab.create()
    assert lab.get(cluster_id).phase == Phase.PENDING

    lab.reconciler.run_until_settled(cluster_id)

    cluster = lab.get(cluster_id)
    assert cluster.phase == Phase.READY
    assert cluster.observed_generation == cluster.generation
    assert cluster.api_endpoint
    assert [p.ready_count for p in cluster.node_pools] == [2]
    assert cluster.lease_until is None
    usage = lab.usage()
    assert usage.committed == SMALL_VECTOR
    assert usage.reserved.is_zero()
    assert lab.lifecycle(cluster_id) == [("created", "user")]
    assert lab.outbox() == ["cluster.ready"]
    assert adapter.exists(str(cluster_id))


def test_cost_accounting_starts_before_the_provider_is_called(
    lab: Lab, adapter: FakeAdapter
) -> None:
    cluster_id = lab.create()
    lab.reconciler.reconcile(cluster_id)
    assert lab.get(cluster_id).phase == Phase.PROVISIONING
    assert lab.lifecycle(cluster_id) == [("created", "user")]
    assert adapter.calls == []


def test_slow_provider_takes_several_passes(lab: Lab, adapter: FakeAdapter) -> None:
    adapter.settle_ticks = 3
    cluster_id = lab.create()
    phases = []
    for _ in range(10):
        result = lab.reconciler.reconcile(cluster_id)
        phases.append(result.phase)
        if not result.requeue:
            break
    assert phases[0] == Phase.PROVISIONING
    assert phases.count(Phase.PROVISIONING) >= 3
    assert phases[-1] == Phase.READY


def test_failed_create_is_cleaned_up(lab: Lab, adapter: FakeAdapter) -> None:
    adapter.fail_next("apply_cluster", PermanentError("в облаке нет ресурсов"))
    cluster_id = lab.create()

    lab.reconciler.run_until_settled(cluster_id)

    cluster = lab.get(cluster_id)
    assert cluster.phase == Phase.FAILED
    assert cluster.last_error == "в облаке нет ресурсов"
    assert lab.usage().reserved.is_zero()
    assert lab.usage().committed.is_zero()
    # Неудачное создание тоже попадает в учёт стоимости.
    assert lab.lifecycle(cluster_id) == [("created", "user"), ("deleted", "create_failed")]
    assert lab.outbox() == ["cluster.create_failed"]
    assert not adapter.exists(str(cluster_id))


def test_reservation_is_held_until_cleanup_is_confirmed(lab: Lab, adapter: FakeAdapter) -> None:
    adapter.settle_ticks = 1
    cluster_id = lab.create()
    lab.reconciler.reconcile(cluster_id)  # принят -> создаётся
    lab.reconciler.reconcile(cluster_id)  # применено, машины создаются
    adapter.stuck = True  # облако перестало отвечать на удаление
    lab.clock.advance(hours=1)

    for _ in range(3):
        lab.reconciler.reconcile(cluster_id)

    assert lab.get(cluster_id).phase == Phase.CLEANING_UP
    assert lab.usage().reserved == SMALL_VECTOR

    adapter.stuck = False
    lab.reconciler.run_until_settled(cluster_id)
    assert lab.get(cluster_id).phase == Phase.FAILED
    assert lab.usage().reserved.is_zero()


def test_transient_error_is_retried(lab: Lab, adapter: FakeAdapter) -> None:
    adapter.fail_next("apply_cluster", TransientError("нет связи с MGMT"), times=2)
    cluster_id = lab.create()
    lab.reconciler.reconcile(cluster_id)
    result = lab.reconciler.reconcile(cluster_id)
    assert result.requeue
    assert lab.get(cluster_id).phase == Phase.PROVISIONING
    assert lab.get(cluster_id).last_error == "нет связи с MGMT"

    lab.reconciler.run_until_settled(cluster_id)
    cluster = lab.get(cluster_id)
    assert cluster.phase == Phase.READY
    assert cluster.last_error is None


# --- Масштабирование ---


def _scale(lab: Lab, cluster_id: uuid.UUID, count: int) -> None:
    lab.change(
        cluster_id,
        lambda s, c: clusters.request_scale(
            s, lab.providers, c, {"default": count}, now=lab.clock()
        ),
    )


def test_scale_up_reserves_the_difference(lab: Lab) -> None:
    cluster_id = lab.ready()
    _scale(lab, cluster_id, 4)

    usage = lab.usage()
    assert usage.committed == SMALL_VECTOR
    assert usage.reserved == ResourceVector(vcpu=4, ram_gb=8, disk_gb=100)
    with pytest.raises(ClusterBusy):
        _scale(lab, cluster_id, 5)

    lab.reconciler.run_until_settled(cluster_id)
    cluster = lab.get(cluster_id)
    assert cluster.phase == Phase.READY
    assert [p.ready_count for p in cluster.node_pools] == [4]
    assert lab.usage().committed == SMALL_VECTOR + ResourceVector(vcpu=4, ram_gb=8, disk_gb=100)
    assert lab.usage().reserved.is_zero()
    assert lab.lifecycle(cluster_id)[-1] == ("scaled", "user")


def test_scale_down_frees_quota_only_after_confirmation(lab: Lab, adapter: FakeAdapter) -> None:
    cluster_id = lab.ready()
    adapter.settle_ticks = 2
    _scale(lab, cluster_id, 1)
    lab.reconciler.reconcile(cluster_id)
    assert lab.get(cluster_id).phase == Phase.UPDATING
    assert lab.usage().committed == SMALL_VECTOR  # узел ещё не убран

    lab.reconciler.run_until_settled(cluster_id)
    assert lab.usage().committed == SMALL_VECTOR - ResourceVector(vcpu=2, ram_gb=4, disk_gb=50)


def test_scale_is_checked_against_template_and_quota(lab: Lab) -> None:
    cluster_id = lab.ready()
    with pytest.raises(ValidationFailed):
        _scale(lab, cluster_id, 6)  # предел шаблона 5
    with pytest.raises(ValidationFailed):
        lab.change(
            cluster_id,
            lambda s, c: clusters.request_scale(s, lab.providers, c, {"gpu": 1}, now=lab.clock()),
        )
    with lab.sessions.begin() as session:
        quotas.set_limit(session, "team-a", SMALL_VECTOR)
    with pytest.raises(QuotaExceeded):
        _scale(lab, cluster_id, 3)
    cluster = lab.get(cluster_id)
    assert cluster.generation == cluster.observed_generation
    assert [p.desired_count for p in cluster.node_pools] == [2]


def test_failed_update_waits_for_a_human(lab: Lab, adapter: FakeAdapter) -> None:
    cluster_id = lab.ready()
    _scale(lab, cluster_id, 3)
    adapter.fail_next("apply_cluster", PermanentError("исчерпана квота облака"))
    lab.reconciler.run_until_settled(cluster_id)

    cluster = lab.get(cluster_id)
    assert cluster.phase == Phase.ERROR
    assert cluster.error_phase == Phase.UPDATING
    assert "cluster.error" in lab.outbox()
    # Бронь остаётся: часть ресурсов могла быть создана.
    assert not lab.usage().reserved.is_zero()
    # Сам сервис из ошибки не выходит.
    assert lab.reconciler.reconcile(cluster_id).requeue is False
    assert lab.get(cluster_id).phase == Phase.ERROR

    lab.change(cluster_id, lambda s, c: clusters.request_retry(c, now=lab.clock()))
    lab.reconciler.run_until_settled(cluster_id)
    assert lab.get(cluster_id).phase == Phase.READY
    assert lab.usage().reserved.is_zero()


def test_phase_timeout_moves_update_to_error(lab: Lab, adapter: FakeAdapter) -> None:
    cluster_id = lab.ready()
    adapter.stuck = True
    _scale(lab, cluster_id, 3)
    lab.reconciler.reconcile(cluster_id)
    lab.reconciler.reconcile(cluster_id)
    assert lab.get(cluster_id).phase == Phase.UPDATING
    lab.clock.advance(hours=2)
    lab.reconciler.reconcile(cluster_id)
    cluster = lab.get(cluster_id)
    assert cluster.phase == Phase.ERROR
    assert cluster.last_error == "истекло время фазы"


# --- Сон ---


def test_sleep_and_wake(lab: Lab, adapter: FakeAdapter) -> None:
    cluster_id = lab.ready()
    lab.change(cluster_id, lambda s, c: clusters.request_sleep(lab.providers, c, now=lab.clock()))
    lab.reconciler.run_until_settled(cluster_id)

    cluster = lab.get(cluster_id)
    assert cluster.phase == Phase.SLEEPING
    assert adapter.get_status(clusters.ref_of(cluster)).state is InfraState.SUSPENDED
    # Спящий кластер держит квоту полностью.
    assert lab.usage().committed == SMALL_VECTOR
    with pytest.raises(InvalidState):
        _scale(lab, cluster_id, 3)

    lab.change(cluster_id, lambda s, c: clusters.request_wake(c, now=lab.clock()))
    lab.reconciler.run_until_settled(cluster_id)
    cluster = lab.get(cluster_id)
    assert cluster.phase == Phase.READY
    assert [p.ready_count for p in cluster.node_pools] == [2]
    assert [t for t, _ in lab.lifecycle(cluster_id)] == ["created", "suspended", "resumed"]
    assert lab.outbox() == ["cluster.ready", "cluster.sleeping", "cluster.resumed"]


def test_sleep_requires_provider_capability(
    sessions: sessionmaker[Session], clock: FakeClock
) -> None:
    providers = ProviderRegistry([FakeAdapter(suspend=False)])
    reconciler = Reconciler(sessions, providers, ReconcileSettings(), clock=clock)
    lab = Lab(sessions, providers, reconciler, clock)
    cluster_id = lab.ready()
    with pytest.raises(ValidationFailed):
        lab.change(cluster_id, lambda s, c: clusters.request_sleep(providers, c, now=clock()))


def test_wake_after_failed_suspend(lab: Lab, adapter: FakeAdapter) -> None:
    cluster_id = lab.ready()
    lab.change(cluster_id, lambda s, c: clusters.request_sleep(lab.providers, c, now=lab.clock()))
    adapter.fail_next("suspend_cluster", PermanentError("облако отказало"))
    lab.reconciler.run_until_settled(cluster_id)
    assert lab.get(cluster_id).phase == Phase.ERROR

    lab.change(cluster_id, lambda s, c: clusters.request_wake(c, now=lab.clock()))
    lab.reconciler.run_until_settled(cluster_id)
    assert lab.get(cluster_id).phase == Phase.READY


# --- Удаление ---


def test_delete_releases_quota_after_confirmation(lab: Lab, adapter: FakeAdapter) -> None:
    cluster_id = lab.ready()
    adapter.settle_ticks = 2
    lab.change(cluster_id, lambda s, c: clusters.request_delete(c, now=lab.clock()))
    assert lab.get(cluster_id).phase == Phase.DELETING  # фаза видна сразу после запроса
    lab.reconciler.reconcile(cluster_id)
    assert lab.get(cluster_id).phase == Phase.DELETING
    assert lab.usage().committed == SMALL_VECTOR  # облако ещё не подтвердило удаление

    lab.reconciler.run_until_settled(cluster_id)
    cluster = lab.get(cluster_id)
    assert cluster.phase == Phase.DELETED
    assert lab.usage().committed.is_zero()
    assert lab.lifecycle(cluster_id) == [("created", "user"), ("deleted", "user")]
    assert lab.outbox()[-1] == "cluster.deleted"
    assert not adapter.exists(str(cluster_id))
    with pytest.raises(InvalidState):
        lab.change(cluster_id, lambda s, c: clusters.request_delete(c, now=lab.clock()))


def test_delete_never_ends_in_error(lab: Lab, adapter: FakeAdapter) -> None:
    cluster_id = lab.ready()
    lab.change(cluster_id, lambda s, c: clusters.request_delete(c, now=lab.clock()))
    adapter.fail_next("delete_cluster", PermanentError("отказано"), times=3)
    for _ in range(3):
        lab.reconciler.reconcile(cluster_id)
    assert lab.get(cluster_id).phase == Phase.DELETING
    assert lab.get(cluster_id).last_error == "отказано"
    lab.reconciler.run_until_settled(cluster_id)
    assert lab.get(cluster_id).phase == Phase.DELETED


def test_delete_of_a_cluster_that_never_started(lab: Lab, adapter: FakeAdapter) -> None:
    cluster_id = lab.create()
    lab.change(cluster_id, lambda s, c: clusters.request_delete(c, now=lab.clock()))
    lab.reconciler.run_until_settled(cluster_id)
    assert lab.get(cluster_id).phase == Phase.DELETED
    assert lab.usage().reserved.is_zero()
    assert lab.lifecycle(cluster_id) == []  # ресурсов не было, считать нечего


def test_delete_during_creation(lab: Lab, adapter: FakeAdapter) -> None:
    adapter.settle_ticks = 5
    cluster_id = lab.create()
    lab.reconciler.reconcile(cluster_id)
    lab.reconciler.reconcile(cluster_id)
    assert adapter.exists(str(cluster_id))
    lab.change(cluster_id, lambda s, c: clusters.request_delete(c, now=lab.clock()))
    lab.reconciler.run_until_settled(cluster_id)
    assert lab.get(cluster_id).phase == Phase.DELETED
    assert not adapter.exists(str(cluster_id))
    assert [t for t, _ in lab.lifecycle(cluster_id)] == ["created", "deleted"]


# --- Аренда и одновременная работа ---


def test_lease_admits_one_worker(lab: Lab) -> None:
    cluster_id = lab.create()
    assert lab.reconciler._take_lease(cluster_id)
    assert lab.reconciler.reconcile(cluster_id).worked is False
    assert lab.get(cluster_id).phase == Phase.PENDING

    lab.clock.advance(minutes=10)  # исполнитель упал, аренда истекла
    assert lab.reconciler.reconcile(cluster_id).worked is True
    assert lab.get(cluster_id).phase == Phase.PROVISIONING


def test_step_result_is_dropped_if_the_request_changed_the_cluster(
    lab: Lab, adapter: FakeAdapter
) -> None:
    """Пока шёл шаг создания, пользователь запросил удаление: шаг не должен его затереть."""
    cluster_id = lab.create()
    lab.reconciler.reconcile(cluster_id)

    original = adapter.get_status

    def racing_status(ref: Any) -> Any:
        adapter.get_status = original  # type: ignore[method-assign]
        lab.change(cluster_id, lambda s, c: clusters.request_delete(c, now=lab.clock()))
        return original(ref)

    adapter.get_status = racing_status  # type: ignore[method-assign]
    result = lab.reconciler.reconcile(cluster_id)

    assert result.requeue
    assert lab.get(cluster_id).phase == Phase.DELETING
    lab.reconciler.run_until_settled(cluster_id)
    assert lab.get(cluster_id).phase == Phase.DELETED


def test_sweep_finds_clusters_with_work(lab: Lab) -> None:
    idle = lab.ready("lab-01")
    waiting = lab.create("lab-02")
    with lab.sessions() as session:
        assert list(clusters.ids_needing_work(session)) == [waiting]
    _scale(lab, idle, 3)
    with lab.sessions() as session:
        assert set(clusters.ids_needing_work(session)) == {idle, waiting}


# --- Срок жизни ---


def test_ttl_deletes_the_cluster_and_names_the_basis(lab: Lab) -> None:
    cluster_id = lab.create(ttl=timedelta(days=1))
    lab.reconciler.run_until_settled(cluster_id)
    assert scheduler.expire_clusters(lab.sessions, lab.clock()) == []

    lab.clock.advance(days=1, minutes=1)
    assert scheduler.expire_clusters(lab.sessions, lab.clock()) == [cluster_id]
    assert scheduler.expire_clusters(lab.sessions, lab.clock()) == []  # повтор безопасен

    lab.reconciler.run_until_settled(cluster_id)
    assert lab.get(cluster_id).phase == Phase.DELETED
    assert lab.lifecycle(cluster_id)[-1] == ("deleted", "ttl")
    with lab.sessions() as session:
        entry = session.scalars(
            select(AuditRecord).where(AuditRecord.subject == "system:scheduler")
        ).one()
    assert entry.decision == "not_required"
    assert entry.basis is not None
    assert entry.basis["type"] == "ttl"
    assert entry.basis["set_by"] == "alice"


def test_ttl_is_limited_by_the_template(lab: Lab) -> None:
    with pytest.raises(ValidationFailed):
        lab.create(ttl=timedelta(days=31))
    cluster_id = lab.ready()
    with pytest.raises(ValidationFailed):
        lab.change(
            cluster_id,
            lambda s, c: clusters.set_ttl(
                s, c, timedelta(days=-1), subject="alice", now=lab.clock()
            ),
        )


# --- Предупреждения для платформы ---


def test_expiring_warning_is_sent_once_per_ttl(lab: Lab) -> None:
    cluster_id = lab.create(ttl=timedelta(days=3))
    lab.reconciler.run_until_settled(cluster_id)
    day = timedelta(hours=24)
    assert scheduler.warn_expiring(lab.sessions, lab.clock(), day) == 0

    lab.clock.advance(days=2, hours=1)
    assert scheduler.warn_expiring(lab.sessions, lab.clock(), day) == 1
    assert scheduler.warn_expiring(lab.sessions, lab.clock(), day) == 0  # повтор не шлёт заново
    with lab.sessions() as session:
        event = session.scalars(
            select(OutboxEvent).where(OutboxEvent.type == "cluster.expiring")
        ).one()
    assert event.payload["cluster_id"] == str(cluster_id)
    assert event.payload["expires_at"] == "2026-11-17T09:00:00Z"

    # Срок продлили: предупреждение придёт заново, когда подойдёт новый срок.
    lab.change(
        cluster_id,
        lambda s, c: clusters.set_ttl(s, c, timedelta(days=5), subject="alice", now=lab.clock()),
    )
    assert scheduler.warn_expiring(lab.sessions, lab.clock(), day) == 0
    lab.clock.advance(days=4, hours=1)
    assert scheduler.warn_expiring(lab.sessions, lab.clock(), day) == 1
    assert lab.outbox().count("cluster.expiring") == 2


def test_quota_warning_is_sent_once_per_crossing(lab: Lab) -> None:
    cluster_id = lab.ready()
    assert scheduler.warn_quota(lab.sessions, lab.clock(), 0.9) == 0  # занято 6 ядер из 32

    # Предел опустили до занятого: квота исчерпана.
    with lab.sessions.begin() as session:
        quotas.set_limit(session, "team-a", SMALL_VECTOR)
    assert scheduler.warn_quota(lab.sessions, lab.clock(), 0.9) == 1
    assert scheduler.warn_quota(lab.sessions, lab.clock(), 0.9) == 0
    with lab.sessions() as session:
        event = session.scalars(
            select(OutboxEvent).where(OutboxEvent.type == "quota.almost_exhausted")
        ).one()
    assert event.tenant == "team-a"
    assert event.payload["resources"]["vcpu"] == {"used": 6, "limit": 6}

    # Кластер удалён, квота свободна: отметка снята, следующее превышение сообщит снова.
    lab.change(cluster_id, lambda s, c: clusters.request_delete(c, now=lab.clock()))
    lab.reconciler.run_until_settled(cluster_id)
    assert scheduler.warn_quota(lab.sessions, lab.clock(), 0.9) == 0
    lab.ready("lab-02")
    assert scheduler.warn_quota(lab.sessions, lab.clock(), 0.9) == 1
