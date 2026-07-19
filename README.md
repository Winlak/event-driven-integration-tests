# Event-Driven Integration Tests

Портфолио-проект уровня Middle AQA Engineer: воспроизводимый фреймворк для
интеграционного тестирования цепочки `REST API → Kafka-compatible broker →
обработчики → PostgreSQL`. В комплекте есть небольшой локальный SUT обработки
заказов — он нужен только для того, чтобы тесты можно было честно запустить с
нуля на любой машине с Docker.

## Что проверяет проект

- успешную обработку `CREATED → PAID`;
- отказ платежа и финальный статус `PAYMENT_FAILED`;
- JSON Schema, обязательный envelope и версию событий;
- одну `correlation_id` в HTTP-запросе, Kafka-событиях и PostgreSQL;
- идемпотентность точного повтора и защиту от повторного списания при retry;
- невалидное сообщение и неизвестную версию в `orders.dlq`;
- eventual consistency через ограниченный polling, без статических задержек;
- REST-валидацию и отсутствие побочных эффектов после ошибочного запроса.

## Архитектура

```mermaid
flowchart LR
    T[Pytest] -->|HTTP + X-Correlation-Id| A[Orders API]
    A -->|INSERT CREATED| D[(PostgreSQL)]
    A -->|OrderCreated v1| K[(Redpanda)]
    K --> P[Payment worker]
    P -->|payment + processed_events| D
    P -->|PaymentAuthorized / PaymentRejected| K
    K --> S[Order status worker]
    S -->|PAID / PAYMENT_FAILED| D
    P -->|invalid event| Q[orders.dlq]
    T -->|unique consumer group| K
    T -->|SQL assertions| D
```

| Компонент | Ответственность |
| --- | --- |
| `services/api.py` | Принимает заказ, сохраняет `CREATED`, публикует `OrderCreated` |
| `services/payment_worker.py` | Валидирует событие, проводит или отклоняет платёж, защищает от дублей |
| `services/order_status_worker.py` | Проецирует результат платежа в итоговый статус заказа |
| `schemas/` | Версионированные JSON Schema внешних доменных событий |
| `tests/clients` | Изолированный HTTP-клиент |
| `tests/helpers` | Kafka probe, DB gateway, polling и Allure-вложения |

## Поток событий

1. `POST /orders` с заголовком `X-Correlation-Id` создаёт строку со статусом
   `CREATED` и публикует `OrderCreated v1`.
2. Payment worker проверяет JSON Schema, записывает обработанный `event_id` и
   создаёт единственную запись `payments` на заказ. Токен с префиксом
   `decline_` детерминированно моделирует отказ.
3. Worker публикует `PaymentAuthorized` или `PaymentRejected`.
4. Order status worker в отдельной consumer group обновляет заказ на `PAID` или
   `PAYMENT_FAILED`.
5. Сообщение, не прошедшее контракт, переносится в `orders.dlq` вместе с
   причиной и исходным payload.

## Быстрый старт

Нужен Docker Desktop / Docker Engine с Compose v2. Один чистый полный прогон:

```bash
make verify
```

Команда удаляет только Docker-ресурсы этого Compose-проекта, собирает образы,
ожидает healthchecks, запускает ruff, mypy и параллельный Pytest. После тестов
результаты Allure находятся в `allure-results/`.

Для отдельных действий:

```bash
make up          # поднять SUT
make test        # интеграционные тесты
make lint        # ruff
make typecheck   # mypy
make logs        # последние логи контейнеров
make down        # остановить контейнеры, оставить данные
make clean       # остановить и удалить только данные Compose-проекта
```

Локальный запуск тестов вне контейнера поддерживается после установки
`pip install -e '.[test]'`: скопируйте `.env.example` в `.env`, поднимите
`make up` и экспортируйте значения из `.env`. По умолчанию тесты работают с
`localhost`; внутри Docker Compose автоматически используется профиль `docker`
с именами сервисов.

## Конфигурация

| Переменная | Local | Docker / CI | Назначение |
| --- | --- | --- | --- |
| `APP_ENV` | `local` | `docker` | Явное имя профиля окружения |
| `API_BASE_URL` | `http://localhost:18000` | `http://api:8000` | API для тестов |
| `DATABASE_DSN` | `localhost:55432` | `postgres:5432` | PostgreSQL gateway |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | `redpanda:9092` | Kafka-compatible broker |
| `ASYNC_TIMEOUT_SECONDS` | `15` | `15` | Верхняя граница ожиданий |
| `POLL_INTERVAL_SECONDS` | `0.2` | `0.2` | Интервал bounded polling |

`.env.example` не содержит реальных секретов. Вложение Allure рекурсивно
маскирует поля наподобие `payment_token`, `token`, `password` и `authorization`.

## Почему тесты устойчивы

### Correlation

Каждый тест генерирует UUID и передаёт его в HTTP header. API кладёт его в
заказ и все последующие event envelopes. Kafka probe и DB gateway выбирают
результаты именно по этому идентификатору, поэтому параллельные тесты не
смешивают наблюдения.

### Idempotency и защита от повторной обработки

`processed_events.event_id` — первичный ключ: один и тот же `event_id`
обрабатывается payment worker ровно один раз. `payments.order_id` также
уникален: даже retry с новым идентификатором не создаст второе списание.
Повтор исходного сообщения попадает в аудит как `DuplicateIgnored`, что
позволяет тесту дождаться именно факта обработки retry, а не просто проверить
состояние слишком рано.

### Consumer isolation и offsets

У сервисов постоянные production-like consumer groups. Каждый тестовый Kafka
probe создаёт новую группу `test-probe-<uuid>`, читает с `earliest`, фильтрует
по `correlation_id` и синхронно коммитит offset каждого прочитанного сообщения.
Это исключает конфликт с сервисами и делает rerun независимым от предыдущих
offsets.

### Eventual consistency

Тесты не используют фиксированные задержки. Ожидания строятся на `monotonic()` и
ограниченном polling: условие проверяется сразу, затем ожидается короткий
интервал через event wait; по истечении timeout ошибка сообщает ожидаемое
условие. Kafka ожидается через `consumer.poll` с тем же верхним пределом.

### DLQ и эволюция контракта

Consumer валидирует входной envelope Draft 2020-12 JSON Schema до изменения
данных. Отсутствующее обязательное поле, неизвестный `event_type` или версия
отличная от `1` не допускаются к бизнес-логике: они уходят в `orders.dlq` с
описанием причины и исходным сообщением. Сценарии проверяются реальным
producer/consumer, а не вызовом внутренней функции.

## Структура репозитория

```text
app/                 общие настройки, DB и event primitives
services/            минимальный SUT: API и два consumers
schemas/             JSON Schema-контракты v1
tests/clients/       HTTP-адаптеры
tests/helpers/       Kafka, PostgreSQL, polling, Allure
tests/factories.py   уникальные тестовые данные
tests/test_*.py      независимые интеграционные сценарии
compose.yaml         Postgres, Redpanda, SUT и test runner
.github/workflows/   lint, type-check, integration, артефакты
```

## Диагностика

- `make logs` показывает последние логи всех контейнеров.
- При падении в GitHub Actions сохраняются `allure-results` и логи контейнеров.
- В Allure к шагам добавлены замаскированные HTTP request/response, Kafka
  сообщения и результаты SQL-ожиданий.
- Если инфраструктура была остановлена в нестабильном состоянии, выполните
  `make clean`, затем `make verify`: это создаст свежие PostgreSQL volume и
  broker с нулевыми offsets.

## Ограничения примера

Это учебный SUT, а не шаблон production-архитектуры. В частности, публикация
события выполняется после DB-транзакции для прозрачности тестового примера. В
боевом сервисе это место обычно усиливают transactional outbox и механизмом
ретраев публикации. Тестовый каркас при этом остаётся применим: клиенты,
контракты, изоляция consumer group, polling и cross-layer assertions не
зависят от конкретной реализации доставки.
