import logging
from typing import Optional, List
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from inventory_service.app import models
from inventory_service.app.redis_client import redis_cache
from shared.logging_utils import setup_logger

logger = setup_logger("inventory_crud")

async def get_stock_db(db: AsyncSession, product_id: str, lock: bool = False) -> Optional[models.Stock]:
    """Retrieve stock record from DB, optionally applying a row-level write lock."""
    query = select(models.Stock).filter(models.Stock.product_id == product_id)
    if lock:
        # Pessimistic locking to prevent race conditions during concurrent reservations
        query = query.with_for_update()
    result = await db.execute(query)
    return result.scalars().first()

async def get_stock_level(db: AsyncSession, product_id: str) -> int:
    """Get stock level. Checks Redis cache first (Cache-Aside Pattern)."""
    # 1. Read from Redis
    cached_qty = await redis_cache.get_stock_level(product_id)
    if cached_qty is not None:
        return cached_qty
        
    # 2. Cache miss -> Read from Database
    stock = await get_stock_db(db, product_id, lock=False)
    qty = stock.quantity if stock else 0
    
    # 3. Populate Redis for subsequent queries
    await redis_cache.set_stock_level(product_id, qty)
    return qty

async def reserve_stock(db: AsyncSession, order_id: str, items: List[dict]) -> bool:
    """
    Reserves stock for an order. If any item is out of stock, returns False.
    Uses pessimistic locking (FOR UPDATE) to prevent race conditions.
    """
    # Verify and reserve each item
    for item in items:
        prod_id = item["product_id"]
        req_qty = item["quantity"]
        
        # Lock the row to prevent other concurrent checkouts from modifying it
        db_stock = await get_stock_db(db, prod_id, lock=True)
        
        if not db_stock or db_stock.quantity < req_qty:
            logger.warning(
                f"Insufficient stock for product '{prod_id}'. Requested: {req_qty}, Available: {db_stock.quantity if db_stock else 0}"
            )
            # Returning False will prompt caller to rollback the entire transaction
            return False
            
        # Deduct inventory count
        db_stock.quantity -= req_qty
        db.add(db_stock)
        
        # Record the reservation details
        db_res = models.Reservation(
            order_id=order_id,
            product_id=prod_id,
            quantity=req_qty,
            status="RESERVED"
        )
        db.add(db_res)
        
        # Invalidate Cache
        await redis_cache.invalidate_stock_level(prod_id)
        
    logger.info(f"Reserved stock successfully for order '{order_id}'")
    return True

async def release_stock(db: AsyncSession, order_id: str) -> bool:
    """
    Compensating Action: Releases reserved stock back to inventory and marks status RELEASED.
    """
    # Retrieve all active reservations for this order
    query = select(models.Reservation).filter(
        models.Reservation.order_id == order_id,
        models.Reservation.status == "RESERVED"
    )
    result = await db.execute(query)
    reservations = result.scalars().all()
    
    if not reservations:
        logger.warning(f"No active reservations found to release for order '{order_id}'")
        return False
        
    for res in reservations:
        # Lock the stock row to safely restore inventory
        db_stock = await get_stock_db(db, res.product_id, lock=True)
        if db_stock:
            db_stock.quantity += res.quantity
            db.add(db_stock)
            
        res.status = "RELEASED"
        db.add(res)
        
        # Invalidate Cache
        await redis_cache.invalidate_stock_level(res.product_id)
        
    logger.info(f"Released reserved stock successfully for order '{order_id}'")
    return True

async def fulfill_stock(db: AsyncSession, order_id: str) -> bool:
    """
    Fulfills reservations upon successful payment confirmation.
    """
    query = select(models.Reservation).filter(
        models.Reservation.order_id == order_id,
        models.Reservation.status == "RESERVED"
    )
    result = await db.execute(query)
    reservations = result.scalars().all()
    
    if not reservations:
        logger.warning(f"No active reservations to fulfill for order '{order_id}'")
        return False
        
    for res in reservations:
        res.status = "FULFILLED"
        db.add(res)
        
    logger.info(f"Fulfilled reservations successfully for order '{order_id}'")
    return True

# Idempotency Tracking
async def is_event_processed(db: AsyncSession, event_id: str) -> bool:
    result = await db.execute(select(models.ProcessedEvent).filter(models.ProcessedEvent.event_id == event_id))
    return result.scalars().first() is not None

async def mark_event_processed(db: AsyncSession, event_id: str):
    db_evt = models.ProcessedEvent(event_id=event_id)
    db.add(db_evt)
    logger.info(f"Marked event '{event_id}' as processed")
