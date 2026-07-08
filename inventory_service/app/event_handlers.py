import logging
from inventory_service.app import crud
from inventory_service.app.database import async_session_factory
from shared.rabbit_utils import RabbitMQClient
from shared.events import (
    InventoryReservedEvent, 
    InventoryInsufficientEvent, 
    EventMetadata
)
from shared.logging_utils import setup_logger

logger = setup_logger("inventory_event_handlers")

class InsufficientStockException(Exception):
    """Raised when stock check fails to force transaction rollback."""
    pass

async def route_inventory_event(payload: dict, rabbit_client: RabbitMQClient):
    """
    Consumer routing for Inventory Service.
    Listens to:
    - OrderCreated -> Reserve Stock -> Publish InventoryReserved or InventoryInsufficient
    - OrderCancelled -> Release Stock (Compensating action)
    - PaymentCompleted -> Fulfill Reservation (Terminal Success)
    """
    metadata = payload.get("metadata", {})
    event_type = metadata.get("event_type")
    event_id = metadata.get("event_id")
    correlation_id = metadata.get("correlation_id", "")
    order_id = payload.get("order_id")

    logger.info(
        f"Processing inventory event '{event_type}' for order '{order_id}'", 
        extra={"event_type": event_type, "order_id": order_id}
    )

    if event_type == "OrderCreated":
        items = payload.get("items", [])
        reservation_successful = False
        
        try:
            # Begin database transaction for reserving stock
            async with async_session_factory() as db:
                async with db.begin():
                    # Check if event was already processed
                    if await crud.is_event_processed(db, event_id):
                        logger.warning(f"OrderCreated event '{event_id}' already processed. Skipping.")
                        return
                    
                    # Attempt to reserve stock (pessimistic locks applied inside)
                    reservation_successful = await crud.reserve_stock(db, order_id, items)
                    
                    if not reservation_successful:
                        # Throwing an exception rolls back the transaction context automatically
                        raise InsufficientStockException()
                        
                    await crud.mark_event_processed(db, event_id)
            
            # If we reached here, reservation succeeded and transaction committed.
            # Now we publish the InventoryReserved event.
            reserved_event = InventoryReservedEvent(
                metadata=EventMetadata(
                    correlation_id=correlation_id,
                    event_type="InventoryReserved"
                ),
                order_id=order_id,
                reserved_items=items
            )
            await rabbit_client.publish(
                routing_key="inventory.reserved",
                event_data=reserved_event.model_dump(),
                correlation_id=correlation_id
            )
            
        except InsufficientStockException:
            # Reservation failed: database transaction was rolled back.
            # Record that we processed this event in a separate transaction so we don't retry it.
            logger.warning(f"Stock reservation failed due to insufficient stock. Rolling back.")
            async with async_session_factory() as db:
                async with db.begin():
                    await crud.mark_event_processed(db, event_id)
                    
            # Publish InventoryInsufficient event to trigger Saga failure
            insufficient_event = InventoryInsufficientEvent(
                metadata=EventMetadata(
                    correlation_id=correlation_id,
                    event_type="InventoryInsufficient"
                ),
                order_id=order_id,
                reason="Insufficient inventory for one or more items."
            )
            await rabbit_client.publish(
                routing_key="inventory.insufficient",
                event_data=insufficient_event.model_dump(),
                correlation_id=correlation_id
            )

    elif event_type == "OrderCancelled":
        async with async_session_factory() as db:
            async with db.begin():
                if await crud.is_event_processed(db, event_id):
                    logger.warning(f"OrderCancelled event '{event_id}' already processed. Skipping.")
                    return
                
                # Compensating Action: Release the stock reserved for this order
                await crud.release_stock(db, order_id)
                await crud.mark_event_processed(db, event_id)

    elif event_type == "PaymentCompleted":
        async with async_session_factory() as db:
            async with db.begin():
                if await crud.is_event_processed(db, event_id):
                    logger.warning(f"PaymentCompleted event '{event_id}' already processed. Skipping.")
                    return
                
                # Fulfill the reservation status permanently
                await crud.fulfill_stock(db, order_id)
                await crud.mark_event_processed(db, event_id)
                
    else:
        logger.warning(f"Unsupported event type received: {event_type}")
