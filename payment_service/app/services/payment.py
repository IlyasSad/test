import uuid
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import OutboxMessage, Payment
from app.schemas import PaymentCreate


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class PaymentService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def create_payment(
        self, data: PaymentCreate, idempotency_key: str
    ) -> Payment:
        # Idempotency: return existing payment for the same key
        result = await self.db.execute(
            select(Payment).where(Payment.idempotency_key == idempotency_key)
        )
        existing = result.scalar_one_or_none()
        if existing:
            return existing

        now = _utcnow()
        payment_id = str(uuid.uuid4())

        payment = Payment(
            id=payment_id,
            amount=data.amount,
            currency=data.currency,
            description=data.description,
            metadata_=data.metadata,
            status="pending",
            idempotency_key=idempotency_key,
            webhook_url=data.webhook_url,
            created_at=now,
        )

        # Write payment and outbox record in a single transaction — Outbox pattern
        outbox = OutboxMessage(
            id=str(uuid.uuid4()),
            event_type="payment.created",
            payload={"payment_id": payment_id},
            published=False,
            created_at=now,
        )

        self.db.add(payment)
        self.db.add(outbox)
        await self.db.commit()
        await self.db.refresh(payment)
        return payment

    async def get_payment(self, payment_id: str) -> Payment | None:
        result = await self.db.execute(
            select(Payment).where(Payment.id == payment_id)
        )
        return result.scalar_one_or_none()
