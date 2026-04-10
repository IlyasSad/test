# Async Payment Processing Service

Микросервис асинхронной обработки платежей на FastAPI + PostgreSQL + RabbitMQ.

## Быстрый старт

```bash
# 1. Запустить всё (PostgreSQL, RabbitMQ, migrate, api, consumer)
docker-compose up --build

# API доступен на http://localhost:8000
# RabbitMQ Management UI на http://localhost:15672 (guest/guest)
# Swagger UI на http://localhost:8000/docs
```

После первого `docker-compose up` сервис `migrate` автоматически применит миграции
и завершится. `api` и `consumer` стартуют только после успешного завершения миграций.

---

## API

Все запросы требуют заголовок `X-API-Key`.

### Создание платежа

```http
POST /api/v1/payments
X-API-Key: test-api-key-12345
Idempotency-Key: order-abc-001
Content-Type: application/json

{
  "amount": "250.00",
  "currency": "RUB",
  "description": "Оплата заказа #42",
  "metadata": {"order_id": "42", "user_id": "7"},
  "webhook_url": "https://example.com/webhooks/payments"
}
```

**Ответ 202 Accepted:**
```json
{
  "payment_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "pending",
  "created_at": "2025-01-15T12:00:00"
}
```

Повторный запрос с тем же `Idempotency-Key` вернёт тот же платёж без дублирования.

### Получение платежа

```http
GET /api/v1/payments/550e8400-e29b-41d4-a716-446655440000
X-API-Key: test-api-key-12345
```

**Ответ 200:**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "amount": "250.00",
  "currency": "RUB",
  "description": "Оплата заказа #42",
  "metadata": {"order_id": "42", "user_id": "7"},
  "status": "succeeded",
  "idempotency_key": "order-abc-001",
  "webhook_url": "https://example.com/webhooks/payments",
  "created_at": "2025-01-15T12:00:00",
  "processed_at": "2025-01-15T12:00:03"
}
```

---

## Архитектура

```
┌──────────┐  POST /payments   ┌─────────────┐
│  Client  │ ────────────────► │  FastAPI    │
└──────────┘                   │  (api)      │
                               └──────┬──────┘
                                      │ 1. INSERT payments (pending)
                                      │ 2. INSERT outbox (unpublished)
                                      │    — одна транзакция —
                                      ▼
                               ┌─────────────┐    poll every 1s
                               │  PostgreSQL │ ◄──────────────────┐
                               └─────────────┘                    │
                                                       ┌──────────┴──────────┐
                               ┌─────────────┐         │  Outbox Publisher   │
                               │  RabbitMQ   │ ◄───────│  (фоновый таск API) │
                               │             │         └─────────────────────┘
                               │  payments   │
                               │  exchange   │
                               └──────┬──────┘
                                      │ payments.new
                                      ▼
                               ┌─────────────┐
                               │  Consumer   │
                               └──────┬──────┘
                                      │
                          ┌───────────┼───────────┐
                       success      retry         DLQ
                          │           │             │
                    UPDATE status   TTL queue   payments.dlq
                    + webhook       → retry     + UPDATE failed
```

### Outbox pattern

Создание платежа и запись в `outbox` выполняются в **одной транзакции**. Фоновый
`_outbox_publisher` опрашивает таблицу `outbox` каждую секунду с
`SELECT … FOR UPDATE SKIP LOCKED` (безопасно для нескольких реплик API),
публикует непубликованные сообщения в обменник `payments` и помечает их как
опубликованные.

### Retry и DLQ

Consumer при ошибке обработки:

| Попытка | Действие                                        | Задержка |
|---------|--------------------------------------------------|----------|
| 1       | Публикует в `payments.retry.1` (TTL → `payments.new`) | 5 с  |
| 2       | Публикует в `payments.retry.2`                   | 15 с     |
| 3       | Публикует в `payments.retry.3`                   | 45 с     |
| >3      | Статус `failed` в БД, сообщение → `payments.dlq` | —        |

TTL-очереди реализованы через `x-message-ttl` + `x-dead-letter-exchange`,
что гарантирует задержку без блокировки воркера.

### Webhook

После успешной обработки consumer отправляет POST на `webhook_url` с 3 попытками
(экспоненциальный backoff: 1 с, 2 с). Ошибка доставки вебхука не влияет на
статус платежа.

---

## Локальная разработка (без Docker)

```bash
# Предварительно: запустить postgres и rabbitmq

pip install -r requirements.txt
cp .env.example .env
# Отредактировать .env: указать localhost вместо db/rabbitmq

# Миграции
alembic upgrade head

# API
uvicorn app.main:app --reload

# Consumer (отдельный терминал)
python -m consumer.main
```
