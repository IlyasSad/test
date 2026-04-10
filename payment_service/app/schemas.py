from datetime import datetime
from decimal import Decimal
from typing import Any, Optional

from pydantic import BaseModel, Field


class PaymentCreate(BaseModel):
    amount: Decimal = Field(gt=0, decimal_places=2, description="Payment amount")
    currency: str = Field(pattern="^(RUB|USD|EUR)$", description="RUB, USD or EUR")
    description: Optional[str] = Field(None, max_length=500)
    metadata: Optional[dict[str, Any]] = None
    webhook_url: str = Field(..., description="Callback URL for payment result")


class PaymentCreatedResponse(BaseModel):
    payment_id: str
    status: str
    created_at: datetime


class PaymentDetailResponse(BaseModel):
    id: str
    amount: Decimal
    currency: str
    description: Optional[str]
    metadata: Optional[dict[str, Any]]
    status: str
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: Optional[datetime]

    model_config = {"from_attributes": True}

    @classmethod
    def from_payment(cls, payment) -> "PaymentDetailResponse":
        return cls(
            id=payment.id,
            amount=payment.amount,
            currency=payment.currency,
            description=payment.description,
            metadata=payment.metadata_,
            status=payment.status,
            idempotency_key=payment.idempotency_key,
            webhook_url=payment.webhook_url,
            created_at=payment.created_at,
            processed_at=payment.processed_at,
        )
