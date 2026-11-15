"""Настройки сервиса.

Все значения читаются из переменных окружения с приставкой ``PIER_``.
Вложенные группы отделяются двумя подчёркиваниями: ``PIER_AUTH__ISSUER``.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import BaseModel, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class AuthSettings(BaseModel):
    """Проверка токена (K-02). Имена полей токена задаются настройками."""

    issuer: str = ""
    audience: str = "pier"
    jwks_url: str | None = None
    # Файл с набором ключей вместо адреса: локальная разработка и закрытые контуры.
    jwks_file: str | None = None
    algorithms: list[str] = Field(default_factory=lambda: ["RS256", "ES256"])
    subject_claim: str = "sub"
    groups_claim: str = "groups"
    roles_claim: str = "roles"
    tenants_claim: str = "groups"
    leeway_seconds: int = 10

    @model_validator(mode="after")
    def _only_asymmetric(self) -> AuthSettings:
        for alg in self.algorithms:
            if alg.upper().startswith("HS") or alg.lower() == "none":
                raise ValueError(f"алгоритм {alg} запрещён: подпись должна быть асимметричной")
        return self


class AuthzSettings(BaseModel):
    """Запрос решения о правах (K-03)."""

    mode: Literal["pdp", "roles"] = "pdp"
    pdp_url: str | None = None
    # Служебный токен, которым сервис подтверждает платформе свою подлинность.
    pdp_token: str | None = None
    timeout_seconds: float = 2.0
    retries: int = 1
    forward_token: bool = False
    # Упрощённый режим: роль -> действия, допускаются "*" и "cluster.*".
    roles: dict[str, list[str]] = Field(default_factory=dict)


class ReconcileSettings(BaseModel):
    """Цикл согласования (K-07). Значения начальные, уточняются по замерам на стенде."""

    lease_seconds: int = 120
    requeue_seconds: int = 10
    provisioning_timeout_seconds: int = 30 * 60
    configuring_timeout_seconds: int = 20 * 60
    updating_timeout_seconds: int = 30 * 60
    suspending_timeout_seconds: int = 15 * 60
    resuming_timeout_seconds: int = 20 * 60
    sweep_interval_seconds: int = 30
    schedule_interval_seconds: int = 60


class CapiSettings(BaseModel):
    """Доступ к MGMT-кластеру для адаптеров, работающих через Cluster API."""

    # Файл kubeconfig MGMT-кластера. Пусто: учётные данные пода (сервис внутри кластера).
    kubeconfig: str | None = None
    context: str | None = None
    # Приставка пространств имён тенантов в MGMT-кластере.
    namespace_prefix: str = "pier-"
    # Версии Kubernetes адаптера Docker: для них должны быть образы kindest/node.
    docker_k8s_versions: list[str] = Field(default_factory=lambda: ["1.35.8"])


class CostSettings(BaseModel):
    """Учёт стоимости (K-12)."""

    # Предел, за который считается экономия от удаления по сроку жизни. Уточняется в T-19.
    ttl_saving_cap_hours: int = 30 * 24
    refresh_interval_seconds: int = 24 * 60 * 60


class EventSettings(BaseModel):
    """Доставка событий платформе (K-15)."""

    # Адрес приёмника. Пусто: события копятся и не отправляются.
    webhook_url: str | None = None
    # Общий секрет подписи в виде whsec_<base64>, от 24 до 64 байт.
    webhook_secret: str | None = None
    timeout_seconds: float = 15.0
    deliver_interval_seconds: int = 10
    batch_size: int = 50
    # Задержки между попытками. После последней задержка не растёт.
    retry_delays_seconds: list[int] = Field(
        default_factory=lambda: [5, 5 * 60, 30 * 60, 2 * 3600, 5 * 3600, 10 * 3600]
    )
    # Сколько событие пытаются доставить. Потом оно помечается недоставленным.
    max_age_hours: int = 24
    # За сколько до удаления по сроку жизни отправить cluster.expiring.
    expiring_lead_hours: int = 24
    # Доля квоты, после которой отправляется quota.almost_exhausted.
    quota_warning_share: float = Field(default=0.9, gt=0, le=1)


class BackupSettings(BaseModel):
    """Резервные копии (K-11)."""

    # Исполнитель копий: "fake" (без внешних систем). Velero появится отдельно.
    engine: str = "fake"
    interval_seconds: int = 10


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="PIER_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
    )

    database_url: str = "postgresql+psycopg://pier:pier@localhost:5432/pier"
    broker_url: str = "redis://localhost:6379/0"
    log_level: str = "INFO"

    # Какие адаптеры провайдеров включены: "fake" (без внешних систем, для разработки
    # и тестов), "docker" (Cluster API и CAPD, нужен MGMT-кластер).
    providers: list[str] = Field(default_factory=lambda: ["fake"])

    auth: AuthSettings = Field(default_factory=AuthSettings)
    authz: AuthzSettings = Field(default_factory=AuthzSettings)
    reconcile: ReconcileSettings = Field(default_factory=ReconcileSettings)
    costs: CostSettings = Field(default_factory=CostSettings)
    capi: CapiSettings = Field(default_factory=CapiSettings)
    events: EventSettings = Field(default_factory=EventSettings)
    backups: BackupSettings = Field(default_factory=BackupSettings)


@lru_cache
def get_settings() -> Settings:
    return Settings()
