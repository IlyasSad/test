from fastapi import APIRouter, Depends, Header, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import verify_api_key
from app.database import get_db
from app.schemas import PaymentCreate, PaymentCreatedResponse, PaymentDetailResponse
from app.services.payment import PaymentService

router = APIRouter(prefix="/payments", tags=["payments"])


@router.post("", status_code=202, response_model=PaymentCreatedResponse)
async def create_payment(
    body: PaymentCreate,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    db: AsyncSession = Depends(get_db),
    _: None = Depends(verify_api_key),
) -> PaymentCreatedResponse:
    """
    Create a new payment.

    Returns 202 Accepted immediately; the payment is processed asynchronously.
    Repeated calls with the same Idempotency-Key return the original payment.
    """
    service = PaymentService(db)
    payment = await service.create_payment(body, idempotency_key)
    return PaymentCreatedResponse(
        payment_id=payment.id,
        status=payment.status,
        created_at=payment.created_at,
    )


@router.get("/{payment_id}", response_model=PaymentDetailResponse)
async def get_payment(
    payment_id: str,
    db: AsyncSession = Depends(get_db),
    _: None = Depends(verify_api_key),
) -> PaymentDetailResponse:
    service = PaymentService(db)
    payment = await service.get_payment(payment_id)
    if not payment:
        raise HTTPException(status_code=404, detail="Payment not found")
    return PaymentDetailResponse.from_payment(payment)
