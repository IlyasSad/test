import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import aio_pika
from fastapi import FastAPI

from app.api.v1.payments import router as payments_router
from app.config import settings
from app.database import async_session_maker
from app.models import OutboxMessage
from sqlalchemy import select

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


async def _outbox_publisher() -> None:
    """
    Outbox pattern publisher.

    Polls the outbox table every second for unpublished messages and
    publishes them to the RabbitMQ 'payments' exchange.  Using
    SELECT … FOR UPDATE SKIP LOCKED makes it safe to run multiple
    replicas of the API without double-publishing.
    """
    while True:
        try:
            connection = await aio_pika.connect_robust(settings.rabbitmq_url)
            async with connection:
                channel = await connection.channel()
                exchange = await channel.declare_exchange(
                    "payments",
                    aio_pika.ExchangeType.DIRECT,
                    durable=True,
                )
                logger.info("Outbox publisher connected to RabbitMQ")

                while True:
                    try:
                        async with async_session_maker() as db:
                            result = await db.execute(
                                select(OutboxMessage)
                                .where(OutboxMessage.published.is_(False))
                                .limit(100)
                                .with_for_update(skip_locked=True)
                            )
                            messages = result.scalars().all()

                            for msg in messages:
                                await exchange.publish(
                                    aio_pika.Message(
                                        body=json.dumps(msg.payload).encode(),
                                        content_type="application/json",
                                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                                    ),
                                    routing_key="new",
                                )
                                msg.published = True
                                msg.published_at = datetime.now(timezone.utc).replace(
                                    tzinfo=None
                                )

                            if messages:
                                await db.commit()
                                logger.info(
                                    "Outbox: published %d message(s)", len(messages)
                                )
                    except Exception as exc:
                        logger.error("Outbox poll error: %s", exc)

                    await asyncio.sleep(1)

        except Exception as exc:
            logger.error("Outbox publisher connection error: %s", exc)
            await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(_outbox_publisher())
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(
    title="Payment Service",
    description="Async payment processing microservice",
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(payments_router, prefix="/api/v1")
