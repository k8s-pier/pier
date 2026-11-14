"""Аутентификация (K-02): проверка JWT по открытым ключам издателя.

Сервис не хранит пользователей и не выдаёт токены. Он проверяет подпись, издателя,
получателя и срок действия, а затем извлекает сведения о пользователе из полей,
имена которых заданы настройками.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import jwt
from jwt import PyJWK, PyJWKClient

from pier.config import AuthSettings
from pier.errors import Unauthenticated


@dataclass(frozen=True)
class Subject:
    """Кто делает запрос. Заполняется из проверенного токена."""

    id: str
    groups: tuple[str, ...] = ()
    roles: tuple[str, ...] = ()
    tenants: tuple[str, ...] = ()
    token: str = field(default="", repr=False)


class KeySource(Protocol):
    """Откуда брать открытый ключ для проверки подписи токена."""

    def signing_key(self, token: str) -> Any: ...


class JwksUrlKeySource:
    """Ключи по адресу JWKS.

    Набор ключей хранится в памяти и обновляется по истечении срока, а также при
    встрече токена с неизвестным идентификатором ключа. Так сервис переживает
    плановую смену ключей у издателя.
    """

    def __init__(self, url: str, *, lifespan_seconds: int = 300, timeout_seconds: int = 5) -> None:
        self._client = PyJWKClient(
            url, cache_jwk_set=True, lifespan=lifespan_seconds, timeout=timeout_seconds
        )

    def signing_key(self, token: str) -> Any:
        return self._client.get_signing_key_from_jwt(token).key


class StaticKeySource:
    """Ключи из заранее известного набора: файл JWKS или тесты."""

    def __init__(self, jwks: dict[str, Any]) -> None:
        self._keys: list[PyJWK] = [PyJWK.from_dict(key) for key in jwks.get("keys", [])]

    @classmethod
    def from_file(cls, path: str) -> StaticKeySource:
        return cls(json.loads(Path(path).read_text(encoding="utf-8")))

    def signing_key(self, token: str) -> Any:
        kid = jwt.get_unverified_header(token).get("kid")
        for key in self._keys:
            if kid is None or key.key_id == kid:
                return key.key
        raise jwt.PyJWKClientError(f"ключ {kid} не найден")


class TokenVerifier:
    def __init__(self, settings: AuthSettings, keys: KeySource) -> None:
        self._settings = settings
        self._keys = keys

    def verify(self, token: str) -> Subject:
        """Проверить токен и вернуть субъекта. Любая неудача это ``Unauthenticated``."""
        settings = self._settings
        try:
            key = self._keys.signing_key(token)
            claims = jwt.decode(
                token,
                key,
                algorithms=settings.algorithms,
                issuer=settings.issuer,
                audience=settings.audience,
                leeway=settings.leeway_seconds,
                options={"require": ["exp", "iss", "aud"]},
            )
        except jwt.PyJWTError as exc:
            # Причина не раскрывается клиенту подробно, но помогает при настройке.
            raise Unauthenticated(f"Токен не принят: {type(exc).__name__}") from None

        subject_id = claims.get(settings.subject_claim)
        if not isinstance(subject_id, str) or not subject_id:
            raise Unauthenticated(f"В токене нет поля {settings.subject_claim}")
        return Subject(
            id=subject_id,
            groups=_strings(claims.get(settings.groups_claim)),
            roles=_strings(claims.get(settings.roles_claim)),
            tenants=_strings(claims.get(settings.tenants_claim)),
            token=token,
        )


def _strings(value: Any) -> tuple[str, ...]:
    """Привести поле токена к списку строк.

    Keycloak записывает группы с ведущей косой чертой («/team-a»); она отбрасывается,
    чтобы имя группы совпадало с идентификатором тенанта.
    """
    if value is None:
        return ()
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, list | tuple):
        return ()
    return tuple(str(v).lstrip("/") for v in value if isinstance(v, str) and v)


def build_verifier(settings: AuthSettings) -> TokenVerifier:
    if settings.jwks_file:
        return TokenVerifier(settings, StaticKeySource.from_file(settings.jwks_file))
    if settings.jwks_url:
        return TokenVerifier(settings, JwksUrlKeySource(settings.jwks_url))
    raise RuntimeError("Не задан источник ключей: PIER_AUTH__JWKS_URL или PIER_AUTH__JWKS_FILE")
