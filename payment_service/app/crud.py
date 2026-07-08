import logging
from typing import Optional
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from payment_service.app import models
from shared.logging_utils import setup_logger

logger = setup_logger("payment_crud")

async def create_payment_transaction(
    db: AsyncSession, 
    order_id: str, 
    amount: float, 
    status: str, 
    transaction_id: str, 
    reason: Optional[str] = None
) -> models.PaymentTransaction:
    """Record a simulated payment transaction in the DB."""
    db_tx = models.PaymentTransaction(
        order_id=order_id,
        amount=amount,
        status=status,
        transaction_id=transaction_id,
        reason=reason
    )
    db.add(db_tx)
    logger.info(f"Recorded payment transaction: {transaction_id} for order {order_id} (Status: {status})")
    return db_tx

# Idempotency Tracking
async def is_event_processed(db: AsyncSession, event_id: str) -> bool:
    result = await db.execute(select(models.ProcessedEvent).filter(models.ProcessedEvent.event_id == event_id))
    return result.scalars().first() is not None

async def mark_event_processed(db: AsyncSession, event_id: str):
    db_evt = models.ProcessedEvent(event_id=event_id)
    db.add(db_evt)
    logger.info(f"Marked event '{event_id}' as processed")
