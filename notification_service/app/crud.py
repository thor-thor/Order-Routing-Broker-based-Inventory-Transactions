import logging
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from notification_service.app import models
from shared.logging_utils import setup_logger

logger = setup_logger("notification_crud")

async def create_notification_log(
    db: AsyncSession, 
    order_id: str, 
    recipient: str, 
    subject: str, 
    message: str, 
    status: str = "SENT"
) -> models.NotificationLog:
    """Record a mock notification dispatch in the DB."""
    db_log = models.NotificationLog(
        order_id=order_id,
        recipient=recipient,
        subject=subject,
        message=message,
        status=status
    )
    db.add(db_log)
    logger.info(f"Recorded notification: Sent '{subject}' to '{recipient}' for order {order_id}")
    return db_log

# Idempotency Tracking
async def is_event_processed(db: AsyncSession, event_id: str) -> bool:
    result = await db.execute(select(models.ProcessedEvent).filter(models.ProcessedEvent.event_id == event_id))
    return result.scalars().first() is not None

async def mark_event_processed(db: AsyncSession, event_id: str):
    db_evt = models.ProcessedEvent(event_id=event_id)
    db.add(db_evt)
    logger.info(f"Marked event '{event_id}' as processed")
