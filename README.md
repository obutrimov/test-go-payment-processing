# test-go-payment-processing

Go версия сервиса процессинга платежей `test-basis-payment-processing`

## Архитектура

Четыре независимых процесса, взаимодействующих через PostgreSQL и RabbitMQ

```
  client ──HTTP :8000──▶ api
                           │ POST /api/v1/payments:
                           │ INSERT payments + outbox
                           │ (одна транзакция, идемпотентность)
                           ▼
                  ┌────────┴──────────────────┐
                  │         PostgreSQL        │
                  │ payments · outbox ·       │
                  │ webhook_deliveries ·      │
                  │ dead_letters              │
                  └──▲────────────────────▲───┘
                     │                    │
   короткие          │  FOR UPDATE SKIP   │
   транзакции        │  LOCKED (N реплик) │
                     │                    │
            ┌────────┴───────┐    ┌───────┴──────────────────────┐
            │   consumer     │    │            relay             │
            │ эмуляция шлюза │    │ outbox → broker: 5 с,        │
            │ (2–5 с, 90 %)  │    │ батч 100, confirms           │
            │ complete_if_   │    │ вебхуки → HTTP: 2 с,         ┤───────────┐
            │ pending        │    │ батч 100, N воркеров         │           │
            └──▲──────────┬──┘    └───────┬──────────────────────┘           │
               │          │ retry, DLX    │ publish                          │
     consume   │          ▼               ▼                                  ▼ HTTP POST
               │    ┌─────┴───────────────┴───────────────┐         ┌────────┴────────┐
               │    │          RabbitMQ                   │         │ webhook-receiver│
               │    │ payments.new                        │         │     :9000       │
               │    │ payments.new.retry                  │         └─────────────────┘
               │    │ payments.new.dlq                    │
               ├────├                                     │
                    └─────────────────────────────────────┘
```

- **api** (:8000) — REST-сервис. `POST /api/v1/payments` в одной транзакции пишет `payments` + `outbox` (Transactional Outbox); `GET /api/v1/payments/{id}`; `GET /health` — проверка БД. Миграции применяются при старте.
- **relay** — два параллельных цикла: outbox-релей (каждые 5 с, батч 100, `FOR UPDATE SKIP LOCKED`, publish с confirms) и диспетчер вебхуков (каждые 2 с, батч 100, bounded worker pool). At-least-once: ошибка публикации не удаляет строку outbox.
- **consumer** — подписчик `payments.new` (QoS prefetch + воркеры): эмуляция платёжного шлюза (2–5 с, 90 % успех) вне транзакций БД, затем атомарное `complete_if_pending`. Транзиентные ошибки — републикация в `payments.new.retry` с per-message TTL (backoff `min(5*2^attempts, 60)` с); исчерпанные ретраи — nack без requeue, DLX в `payments.new.dlq`, DLQ-хендлер сохраняет сообщение в `dead_letters`.
- **webhook-receiver** (:9000) — dev-приёмник вебхуков: кольцевой буфер (последние 100 записей), `POST /webhook` (200), `POST /webhook/fail` (500), `GET /webhooks`.

Топология RabbitMQ (default exchange, очереди durable): `payments.new` → DLX → `payments.new.dlq`; `payments.new.retry` (per-message TTL) → обратно в `payments.new`. Сообщение: `{"payment_id": "<uuid>", "attempts": <int>}`, publish persist.

## Быстрый старт

```bash
cp .env.example .env
docker compose up --build
```

Порты `8000`, `9000`, `5432`, `5672`, `15672`, `8081`, `8082` должны быть свободны на хосте (compose публикует их; конфликт виден как `Bind for 127.0.0.1:... failed: port is already allocated`).

| Адрес | Назначение |
|---|---|
| http://localhost:8000 | REST API: `POST /api/v1/payments`, `GET /api/v1/payments/{id}`, `GET /health` |
| http://localhost:15672 | RabbitMQ Management UI (логин/пароль — `RABBITMQ_DEFAULT_USER`/`RABBITMQ_DEFAULT_PASS` из `.env`) |
| http://localhost:9000 | webhook-receiver: `GET /webhooks`, `POST /webhook`, `POST /webhook/fail` |
| http://localhost:8081 | health consumer: `GET /healthz`, `GET /readyz`, `/debug/pprof/*` (при `PPROF_ENABLED=true`) |
| http://localhost:8082 | health relay: `GET /healthz`, `GET /readyz`, `/debug/pprof/*` (при `PPROF_ENABLED=true`) |
| http://localhost:5432 | PostgreSQL (том `postgres_data`) |

Пример запроса:

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: super-secret-api-key' \
  -H 'Idempotency-Key: 3f6f1a2e-1111-4222-8333-abcdefabcdef' \
  -d '{"amount":"1500.50","currency":"RUB","description":"test","webhook_url":"http://localhost:9000/webhook"}'
```

Ответ `202`: `{"payment_id":"...","status":"pending","created_at":"..."}`. Через ~10–30 с consumer завершает платёж (`succeeded`/`failed`), а relay доставляет вебхук — запись видна в `GET http://localhost:9000/webhooks`. Повторный POST с тем же `Idempotency-Key` и тем же телом → `200` (реплей); с другим телом → `409`.

## Локальная разработка

Нужны запущенные PostgreSQL и RabbitMQ (можно только их из compose):

```bash
docker compose up -d postgres rabbitmq
```

Процессы на хосте по умолчанию смотрят на хосты `postgres`/`rabbitmq`, которые резолвятся только внутри compose-сети, а профиль api требует `API_KEY` — для локального запуска переопределите адреса на опубликованные порты:

```bash
export API_KEY=super-secret-api-key
export POSTGRES_HOST=localhost RABBITMQ_HOST=localhost
```

Сборка и запуск процессов (каждый — в отдельном терминале):

```bash
go build -o bin/api ./cmd/api                       && ./bin/api
go build -o bin/consumer ./cmd/consumer             && ./bin/consumer
go build -o bin/relay ./cmd/relay                   && ./bin/relay
go build -o bin/webhook-receiver ./cmd/webhook-receiver && ./bin/webhook-receiver
```

Миграции отдельным шагом не применяются: `api` при каждом старте выполняет `migrate` (идемпотентно, версия хранится в `schema_migrations`). Конфигурация — переменные окружения (таблица ниже); обязательные — по профилю процесса (`config.Load`): api — `API_KEY` + `POSTGRES_*`, consumer/relay — `POSTGRES_*` + `RABBITMQ_*`, webhook-receiver — обязательных нет (только `WEBHOOK_RECEIVER_PORT`) — при отсутствии процесс падает при старте со сводной ошибкой.

## Тесты

Unit-тесты (без внешних сервисов; интеграционные без флага пропускаются):

```bash
bash /home/astralinux.ru/obutrimov/_tools/go_run_in_docker.sh test -race ./...
```

Интеграционные тесты — с поднятыми PostgreSQL и RabbitMQ. Важно: `go_run_in_docker.sh` не пробрасывает переменные окружения в контейнер и запускает его без `--network host`, поэтому `RUN_INTEGRATION_TESTS=1 bash go_run_in_docker.sh test ...` оставляет интеграционные тесты пропущенными (SKIP). Нужен явный `docker run` с адресами на `localhost`:

```bash
docker compose up -d postgres rabbitmq
docker run --rm --network host \
  -v "$PWD:$PWD" -v go_build_cache:/go-cache/build -v go_mod_cache:/go-cache/mod -w "$PWD" \
  -e RUN_INTEGRATION_TESTS=1 \
  -e TEST_DATABASE_URL=postgres://user:password@localhost:5432/payments \
  -e TEST_AMQP_URL=amqp://user:password@localhost:5672 \
  alse17go go test -race -count=1 ./...
```

Через compose (профиль `test`: builder-образ с исходниками, зависимости healthy, `go vet ./... && go test -race ./...`, интеграционные тесты включены — внутри compose-сети имена `postgres`/`rabbitmq` резолвятся):

```bash
docker compose up -d postgres rabbitmq
docker compose --profile test run --rm test
```

Drain-тесты consumer работают в собственных очередях (`payments.new.test.*`, `payments.new.dlq.test.*`) и не конфликтуют с запущенными сервисами на том же брокере.

## Конфигурация

| Переменная | Обязательно | Умолчание | Назначение |
|---|---|---|---|
| `API_KEY` | api | — | ключ заголовка `X-API-Key` |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | api, consumer, relay | — | учётные данные БД |
| `POSTGRES_HOST` | нет | `postgres` | хост БД |
| `POSTGRES_PORT` | нет | `5432` | порт БД |
| `RABBITMQ_DEFAULT_USER` / `RABBITMQ_DEFAULT_PASS` | consumer, relay | — | учётные данные брокера |
| `RABBITMQ_HOST` | нет | `rabbitmq` | хост брокера |
| `RABBITMQ_PORT` | нет | `5672` | порт AMQP |
| `API_PORT` | нет | `8000` | порт HTTP api |
| `WEBHOOK_RECEIVER_PORT` | нет | `9000` | порт webhook-receiver |
| `HEALTH_PORT` | нет | `0` — дефолт процесса (consumer `8081`, relay `8082`) | порт health-сервера (одна переменная на оба процесса; `0`/не задан — дефолт процесса) |
| `PPROF_ENABLED` | нет | `false` | `/debug/pprof/*` на health-сервере (выключено по умолчанию; в compose health-порты проброшены только на `127.0.0.1`) |
| `PGX_POOL_MAX_CONNS` / `PGX_POOL_MIN_CONNS` | нет | `0` — размер по профилю процесса: consumer `CONSUMER_CONCURRENCY+2`, relay `WEBHOOK_DISPATCH_CONCURRENCY+3`, api `10` (min: `0`) | размеры пула соединений |
| `CONSUMER_PREFETCH` | нет | `10` | QoS prefetch канала consumer |
| `CONSUMER_CONCURRENCY` | нет | `5` | воркеры обработки consumer |
| `PUBLISH_CONFIRM_TIMEOUT_SECONDS` | нет | `10.0` | таймаут ожидания publisher confirm от брокера (consumer, relay) |
| `DB_OPERATION_TIMEOUT_SECONDS` | нет | `30.0` | таймаут отдельной операции БД (consumer, relay) |
| `SHUTDOWN_DRAIN_TIMEOUT_SECONDS` | нет | `15.0` | время на завершение in-flight сообщений при остановке consumer |
| `PROCESSING_MAX_RETRIES` | нет | `3` | ретраев обработки до DLQ |
| `PROCESSING_RETRY_INITIAL_SECONDS` | нет | `5.0` | начальный backoff ретраев обработки |
| `PROCESSING_RETRY_MAX_SECONDS` | нет | `60.0` | потолок backoff обработки |
| `OUTBOX_POLL_INTERVAL_SECONDS` | нет | `5.0` | интервал outbox-цикла relay |
| `OUTBOX_BATCH_SIZE` | нет | `100` | размер батча outbox |
| `WEBHOOK_MAX_ATTEMPTS` | нет | `5` | попыток доставки вебхука, затем `FAILED` |
| `WEBHOOK_BACKOFF_INITIAL_SECONDS` | нет | `2.0` | начальный backoff ретраев вебхука |
| `WEBHOOK_BACKOFF_MAX_SECONDS` | нет | `60.0` | потолок backoff вебхука |
| `WEBHOOK_HTTP_TIMEOUT_SECONDS` | нет | `10.0` | таймаут HTTP-вызова вебхука |
| `WEBHOOK_DISPATCH_POLL_INTERVAL_SECONDS` | нет | `2.0` | интервал опроса диспетчера вебхуков |
| `WEBHOOK_DISPATCH_BATCH_SIZE` | нет | `100` | размер батча диспетчера |
| `WEBHOOK_DISPATCH_CONCURRENCY` | нет | `4` | воркеры диспетчера вебхуков |

Обязательные переменные (набор зависит от профиля процесса, см. столбец «Обязательно») должны быть заданы и непустыми; значения валидируются по диапазонам (таймауты, попытки, размеры — положительные, порты — `1..65535`). Отсутствие переменной, пустое значение или выход за диапазон отклоняются при старте одной сводной ошибкой.

## DLQ и ручной replay

Автоматического replay в коде нет. Сообщения, исчерпавшие ретраи обработки, попадают в очередь `payments.new.dlq`, где DLQ-хендлер consumer сохраняет их в таблицу `dead_letters` (`queue = 'payments.new.dlq'`, `error = 'Payment processing failed: retries exhausted'`). Повторная обработка — вручную: в RabbitMQ Management UI (http://localhost:15672, Queues → `payments.new.dlq`) или через HTTP API брокера получить сообщения из DLQ и переиздать их в очередь `payments.new` (routing key `payments.new`).
