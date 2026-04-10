"""
Payment consumer.

Topology
--------
Exchange  payments          (direct, durable)  – main
Exchange  payments.retry    (direct, durable)  – delayed retry
Exchange  payments.dead     (direct, durable)  – dead-letter

Queue  payments.new
    routing_key  = new
    DLX          = payments.dead / dead        (fallback for un-acked msgs)

Queue  payments.retry.1   TTL=5 s  → payments / new
Queue  payments.retry.2   TTL=15 s → payments / new
Queue  payments.retry.3   TTL=45 s → payments / new

Queue  payments.dlq
    routing_key = dead

Retry flow
----------
On processing failure:
  retry_count < 3  → publish to payments.retry.{retry_count+1}, ack original
  retry_count >= 3 → mark payment failed in DB, send to DLQ, ack original
"""

import asyncio
import json
import logging
import random
from datetime import datetime, timezone

import aio_pika
import httpx
from sqlalchemy import select

from app.config import settings
from app.database import async_session_maker
from app.models import Payment

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

MAX_RETRIES = 3
# Exponential backoff: 5 s, 15 s, 45 s
RETRY_TTL_MS = [5_000, 15_000, 45_000]

PAYMENTS_EXCHANGE = "payments"
RETRY_EXCHANGE = "payments.retry"
DEAD_EXCHANGE = "payments.dead"


# ---------------------------------------------------------------------------
# RabbitMQ topology
# ---------------------------------------------------------------------------


async def declare_topology(channel: aio_pika.Channel):
    payments_ex = await channel.declare_exchange(
        PAYMENTS_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
    )
    retry_ex = await channel.declare_exchange(
        RETRY_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
    )
    dead_ex = await channel.declare_exchange(
        DEAD_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
    )

    # Main queue – DLX handles messages that are nacked without requeue
    payments_queue = await channel.declare_queue(
        "payments.new",
        durable=True,
        arguments={
            "x-dead-letter-exchange": DEAD_EXCHANGE,
            "x-dead-letter-routing-key": "dead",
        },
    )
    await payments_queue.bind(payments_ex, routing_key="new")

    # Retry queues: TTL expires → message re-routed back to payments.new
    for i, ttl_ms in enumerate(RETRY_TTL_MS):
        q = await channel.declare_queue(
            f"payments.retry.{i + 1}",
            durable=True,
            arguments={
                "x-message-ttl": ttl_ms,
                "x-dead-letter-exchange": PAYMENTS_EXCHANGE,
                "x-dead-letter-routing-key": "new",
            },
        )
        await q.bind(retry_ex, routing_key=f"retry.{i + 1}")

    # Dead-letter queue
    dlq = await channel.declare_queue("payments.dlq", durable=True)
    await dlq.bind(dead_ex, routing_key="dead")

    return payments_queue, retry_ex, dead_ex


# ---------------------------------------------------------------------------
# Business logic
# ---------------------------------------------------------------------------


async def simulate_payment() -> bool:
    """Simulate external gateway: 2-5 s latency, 90 % success rate."""
    await asyncio.sleep(random.uniform(2, 5))
    return random.random() < 0.9


async def send_webhook(url: str, payload: dict) -> None:
    """Deliver webhook with up to 3 attempts (exp backoff: 1 s, 2 s)."""
    async with httpx.AsyncClient(timeout=10.0) as client:
        for attempt in range(3):
            try:
                resp = await client.post(url, json=payload)
                if resp.status_code < 500:
                    logger.info("Webhook delivered to %s (HTTP %s)", url, resp.status_code)
                    return
                logger.warning("Webhook attempt %d → HTTP %s", attempt + 1, resp.status_code)
            except Exception as exc:
                logger.warning("Webhook attempt %d error: %s", attempt + 1, exc)
            if attempt < 2:
                await asyncio.sleep(2**attempt)  # 1 s, 2 s
    logger.error("Webhook delivery exhausted for %s", url)


# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------


async def handle_message(
    message: aio_pika.IncomingMessage,
    retry_ex: aio_pika.Exchange,
    dead_ex: aio_pika.Exchange,
) -> None:
    body = json.loads(message.body)
    payment_id: str = body.get("payment_id", "unknown")
    retry_count = int((message.headers or {}).get("x-retry-count", 0))
    logger.info("Processing payment %s (attempt %d/%d)", payment_id, retry_count + 1, MAX_RETRIES + 1)

    try:
        # ── 1. Load payment ────────────────────────────────────────────────
        async with async_session_maker() as db:
            result = await db.execute(select(Payment).where(Payment.id == payment_id))
            payment = result.scalar_one_or_none()

        if payment is None:
            logger.error("Payment %s not found in DB – discarding", payment_id)
            await message.ack()
            return

        if payment.status != "pending":
            logger.info("Payment %s already %s – skipping", payment_id, payment.status)
            await message.ack()
            return

        # ── 2. Simulate gateway ────────────────────────────────────────────
        success = await simulate_payment()
        if not success:
            raise RuntimeError("Payment gateway rejected the transaction")

        # ── 3. Persist success ─────────────────────────────────────────────
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        async with async_session_maker() as db:
            result = await db.execute(select(Payment).where(Payment.id == payment_id))
            payment = result.scalar_one_or_none()
            payment.status = "succeeded"
            payment.processed_at = now
            await db.commit()
            webhook_url = payment.webhook_url

        logger.info("Payment %s succeeded", payment_id)

        # ── 4. Send webhook (best-effort) ──────────────────────────────────
        await send_webhook(
            webhook_url,
            {
                "payment_id": payment_id,
                "status": "succeeded",
                "processed_at": now.isoformat(),
            },
        )
        await message.ack()

    except Exception as exc:
        logger.error("Payment %s failed: %s", payment_id, exc)

        if retry_count < MAX_RETRIES:
            # ── Retry via TTL queue ────────────────────────────────────────
            new_headers = {**(message.headers or {}), "x-retry-count": retry_count + 1}
            await retry_ex.publish(
                aio_pika.Message(
                    body=message.body,
                    headers=new_headers,
                    content_type="application/json",
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=f"retry.{retry_count + 1}",
            )
            logger.info(
                "Payment %s scheduled for retry %d (delay %d ms)",
                payment_id,
                retry_count + 1,
                RETRY_TTL_MS[retry_count],
            )
        else:
            # ── All retries exhausted → DLQ ────────────────────────────────
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            webhook_url = None
            async with async_session_maker() as db:
                result = await db.execute(select(Payment).where(Payment.id == payment_id))
                payment = result.scalar_one_or_none()
                if payment and payment.status == "pending":
                    payment.status = "failed"
                    payment.processed_at = now
                    await db.commit()
                    webhook_url = payment.webhook_url

            await dead_ex.publish(
                aio_pika.Message(
                    body=message.body,
                    headers={
                        **(message.headers or {}),
                        "x-final-error": str(exc),
                    },
                    content_type="application/json",
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key="dead",
            )
            logger.error("Payment %s moved to DLQ after %d retries", payment_id, MAX_RETRIES)

            if webhook_url:
                await send_webhook(webhook_url, {"payment_id": payment_id, "status": "failed"})

        # Always ack – retry/DLQ copies have been published manually
        await message.ack()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


async def main() -> None:
    logger.info("Starting payment consumer…")

    while True:
        try:
            connection = await aio_pika.connect_robust(settings.rabbitmq_url)
            async with connection:
                channel = await connection.channel()
                # Process up to 10 messages concurrently
                await channel.set_qos(prefetch_count=10)

                payments_queue, retry_ex, dead_ex = await declare_topology(channel)
                logger.info("Consumer ready — waiting for messages")

                async with payments_queue.iterator() as queue_iter:
                    async for message in queue_iter:
                        asyncio.create_task(
                            handle_message(message, retry_ex, dead_ex)
                        )

        except Exception as exc:
            logger.error("Consumer connection error: %s — reconnecting in 5 s", exc)
            await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(main())
