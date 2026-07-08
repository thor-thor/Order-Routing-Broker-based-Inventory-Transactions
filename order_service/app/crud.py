import json
from typing import Optional, List
from uuid import uuid4
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from order_service.app import models, schemas
from shared.logging_utils import setup_logger

logger = setup_logger("order_crud")

async def get_order(db: AsyncSession, order_id: str) -> Optional[models.Order]:
    """Retrieve an order by ID."""
    result = await db.execute(select(models.Order).filter(models.Order.id == order_id))
    return result.scalars().first()

async def create_order(db: AsyncSession, order_in: schemas.OrderCreate) -> models.Order:
    """Create a new order in PENDING status."""
    order_id = str(uuid4())
    total_amount = sum(item.quantity * item.unit_price for item in order_in.items)
    
    db_order = models.Order(
        id=order_id,
        customer_id=order_in.customer_id,
        total_amount=total_amount,
        status="PENDING"
    )
    db.add(db_order)
    
    for item in order_in.items:
        db_item = models.OrderItem(
            order_id=order_id,
            product_id=item.product_id,
            quantity=item.quantity,
            unit_price=item.unit_price
        )
        db.add(db_item)
        
    return db_order

async def update_order_status(db: AsyncSession, order_id: str, status: str) -> Optional[models.Order]:
    """Update order status (PENDING, COMPLETED, CANCELLED)."""
    order = await get_order(db, order_id)
    if order:
        order.status = status
        db.add(order)
        logger.info(f"Updated order '{order_id}' status to '{status}'")
    return order

# REST API Idempotency Helpers
async def get_idempotent_request(db: AsyncSession, key: str) -> Optional[models.IdempotentRequest]:
    """Fetch cached API response for an idempotency key."""
    result = await db.execute(select(models.IdempotentRequest).filter(models.IdempotentRequest.key == key))
    return result.scalars().first()

async def save_idempotent_request(db: AsyncSession, key: str, status_code: int, body: dict):
    """Save API response against an idempotency key."""
    db_req = models.IdempotentRequest(
        key=key,
        response_code=status_code,
        response_body=body
    )
    db.add(db_req)
    logger.info(f"Saved idempotency key '{key}' with response code {status_code}")

# Message Broker (Event) Idempotency Helpers
async def is_event_processed(db: AsyncSession, event_id: str) -> bool:
    """Check if a RabbitMQ event has already been processed by this service."""
    result = await db.execute(select(models.ProcessedEvent).filter(models.ProcessedEvent.event_id == event_id))
    return result.scalars().first() is not None

async def mark_event_processed(db: AsyncSession, event_id: str):
    """Mark a RabbitMQ event as processed to prevent duplicate processing."""
    db_evt = models.ProcessedEvent(event_id=event_id)
    db.add(db_evt)
    logger.info(f"Marked event '{event_id}' as processed")
