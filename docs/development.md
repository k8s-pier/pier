# Разработка

## Что нужно

- [uv](https://docs.astral.sh/uv/): управляет версией Python (3.13, задана в `.python-version`) и зависимостями;
- Docker с `docker compose`: PostgreSQL, Redis, база для тестов.

`make` не нужен: команды собраны в `pyproject.toml` (`[tool.poe.tasks]`) и одинаково работают в Windows, Linux и macOS. Список команд: `uv run poe`.

## Первый запуск

```sh
uv sync
cp .env.example .env
uv run pre-commit install     # проверки стиля перед коммитом, по желанию
uv run poe dev-token          # создаёт .dev/private.pem и .dev/jwks.json
```

Дальше один из двух способов.

**Всё в контейнерах.** Подходит, чтобы посмотреть на сервис или проверить образ:

```sh
uv run poe stack
uv run poe smoke
docker compose --profile app logs -f worker
docker compose --profile app down        # с ключом -v удалит и данные
```

**Сервис из исходников.** Подходит для разработки: сервер API перезапускается при изменении кода.

```sh
uv run poe up
uv run poe migrate
uv run poe api
uv run poe worker     # отдельное окно
uv run poe beat       # отдельное окно
```

Исполнитель запускается одним процессом (`--pool solo`): адаптер `fake` хранит кластеры в памяти процесса. По той же причине после перезапуска исполнителя кластеры `fake` «исчезают» из облака: цикл согласования увидит расхождение при следующем изменении.

## Токен и права без платформы

Сервис не выдаёт токены и не хранит пользователей. Для разработки без поставщика удостоверений есть два упрощения:

- `scripts/dev_token.py` создаёт пару ключей и подписывает токен. Сервис читает открытый ключ из файла (`PIER_AUTH__JWKS_FILE`).
- Режим `PIER_AUTHZ__MODE=roles`: роли берутся из токена, соответствие ролей действиям задано в `PIER_AUTHZ__ROLES`.

```sh
uv run poe dev-token --sub bob --groups team-b --roles developer --hours 1
```

Группы токена это тенанты пользователя: в упрощённом режиме действовать можно только в них.

Для проверки с настоящими Keycloak и OPA используется стенд из репозитория `pier-stand`. Настройки для него закомментированы в `.env.example`.

## Тесты

| Команда | Что запускает |
|---|---|
| `uv run poe test-unit` | тесты без базы: ресурсы, фазы, токен, права, контракт адаптера |
| `uv run poe test` | все тесты |
| `uv run pytest tests/test_reconcile.py -k sleep` | часть тестов |
| `uv run pytest --cov --cov-report=html` | покрытие, отчёт в `htmlcov/` |

Устройство тестов:

- `tests/conftest.py`: база (схема создаётся миграциями, таблицы очищаются перед каждым тестом), часы под управлением теста, подпись токенов, точка принятия решений под управлением теста;
- `tests/test_unit.py`: без базы;
- `tests/test_reconcile.py`: квоты и цикл согласования на PostgreSQL с адаптером `fake`;
- `tests/test_api.py`: сценарии API от запроса до базы;
- `tests/test_capi.py`: адаптер Cluster API и адаптер Docker без кластера;
- `tests/test_contract.py`: контрактные тесты адаптеров (для `docker` на настоящем MGMT-кластере, пометка `mgmt`), соответствие миграций моделям, актуальность файла OpenAPI.

Время в тестах не идёт само: `clock.advance(hours=1)`. Облако тоже под управлением теста: `adapter.settle_ticks = 3` (переход занимает три чтения статуса), `adapter.fail_next("apply_cluster", PermanentError(...))`, `adapter.stuck = True`.

## Настоящие кластеры: адаптер Docker

Адаптер `docker` создаёт кластеры через Cluster API и провайдер CAPD: узлы кластера это контейнеры на той же машине, Kubernetes в них настоящий. Нужен Linux или WSL 2 с Docker Engine внутри дистрибутива (не Docker Desktop: адреса контейнеров должны быть доступны с машины, где работает исполнитель).

```sh
uv run poe tools        # kind, clusterctl, kubectl в ~/.local/bin
uv run poe mgmt-up      # MGMT-кластер: kind, Cluster API, CAPD; kubeconfig в .dev/mgmt.kubeconfig
uv run poe mgmt-down    # удалить MGMT-кластер и его WL-кластеры
```

Контрактные тесты адаптера на этом кластере (создают настоящий кластер, около 10 минут):

```sh
PIER_TEST_MGMT_KUBECONFIG=$PWD/.dev/mgmt.kubeconfig uv run poe test-mgmt
```

Сервис с адаптером `docker`:

```sh
export PIER_PROVIDERS='["docker"]'
export PIER_CAPI__KUBECONFIG=$PWD/.dev/mgmt.kubeconfig
uv run poe api          # и worker, beat в отдельных окнах
```

Шаблон для такого кластера: `provider: docker`, `k8s_version: 1.35.8` (версия должна совпадать с образом `kindest/node`), зона `local`.

Что нужно знать:

- **Пределы inotify.** При значениях по умолчанию рабочие узлы не присоединяются, в журнале containerd «too many open files». `mgmt-up` проверяет предел и подсказывает команду. В WSL она выполняется под root: `wsl -u root`.
- **WSL выгружает дистрибутив**, когда в нём не остаётся процессов, и вместе с ним останавливаются Docker и все кластеры. На время работы держите открытый терминал WSL.
- **Работать нужно в файловой системе WSL** (`~/...`), а не в `/mnt/c`: там нет прав Unix и всё заметно медленнее.
- Объекты кластера в MGMT: пространство имён `pier-<тенант>-<хэш>`, имя `c-<идентификатор без дефисов>`. Контейнеры узлов называются так же.

Без кластера адаптер проверяют тесты `tests/test_capi.py`: MGMT-кластер и Docker в них заменены объектами в памяти.

## Изменение схемы базы

1. Изменить модели в `src/pier/models.py`.
2. `uv run poe up && uv run poe migrate`, затем `uv run alembic revision --autogenerate -m "что изменилось"`.
3. Проверить созданный файл в `migrations/versions/`: автоматическое сравнение не видит переименований.
4. `uv run poe test`: тест `test_migrations_match_models` упадёт, если миграция не соответствует моделям.

## Изменение API

После изменения маршрутов или форматов обновить файл спецификации:

```sh
uv run poe openapi
```

Тест `test_openapi_file_is_up_to_date` упадёт, если файл отстал от кода. Из этого файла генерируется клиент веб-интерфейса (`pier-ui`).

## Новый адаптер провайдера

1. Класс с операциями из `pier.providers.base.ProviderAdapter`. Операции идемпотентны и не ждут завершения.
2. Для облака с провайдером Cluster API: наследник `pier.providers.capi.CapiAdapter`. Ему остаются объекты инфраструктуры, остановка и запуск машин, справочники и цены.
3. Регистрация имени в `pier.providers.build_registry`.
4. Добавить адаптер в `ADAPTERS` в `tests/test_contract.py` и пройти контрактные тесты.

Остальной код при этом не меняется. Если меняется, это недостаток интерфейса.

## Правила

- Ветка и PR на каждое изменение, в `main` напрямую не пишем.
- Перед PR: `uv run poe check`.
- Комментарии и документация на русском, имена в коде на английском.
