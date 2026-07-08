import logging
from order_service.app import crud
from order_service.app.database import async_session_factory
from shared.rabbit_utils import RabbitMQClient
from shared.events import OrderCancelledEvent, EventMetadata
from shared.logging_utils import setup_logger

logger = setup_logger("order_event_handlers")

async def route_order_event(payload: dict, rabbit_client: RabbitMQClient):
    """
    Routes events consumed by the Order Service: PaymentCompleted, PaymentFailed, 
    and InventoryInsufficient. Handles database updates and compensating action triggers.
    """
    metadata = payload.get("metadata", {})
    event_type = metadata.get("event_type")
    event_id = metadata.get("event_id")
    correlation_id = metadata.get("correlation_id", "")
    order_id = payload.get("order_id")

    logger.info(
        f"Handling event '{event_type}' for order '{order_id}'", 
        extra={"event_type": event_type, "order_id": order_id}
    )

    should_publish_rollback = False
    rollback_reason = ""

    # Open database transaction block
    async with async_session_factory() as db:
        async with db.begin():
            # Check message-level idempotency
            already_processed = await crud.is_event_processed(db, event_id)
            
            if already_processed:
                logger.warning(
                    f"Duplicate event detected. Event '{event_id}' already processed.",
                    extra={"event_id": event_id}
                )
                # INTERVIEW NOTE: If we previously succeeded in DB but failed to publish the rollback event,
                # we must fall through and publish the rollback event again to guarantee eventual consistency.
                # If we just return, we risk leaving the system in an inconsistent state.
                if event_type in ["PaymentFailed", "InventoryInsufficient"]:
                    should_publish_rollback = True
                    rollback_reason = payload.get("reason", "Fallback rollback (previous attempt failed)")
            else:
                if event_type == "PaymentCompleted":
                    await crud.update_order_status(db, order_id, "COMPLETED")
                    await crud.mark_event_processed(db, event_id)
                    
                elif event_type == "PaymentFailed":
                    await crud.update_order_status(db, order_id, "CANCELLED")
                    await crud.mark_event_processed(db, event_id)
                    should_publish_rollback = True
                    rollback_reason = payload.get("reason", "Payment failed")
                    
                elif event_type == "InventoryInsufficient":
                    await crud.update_order_status(db, order_id, "CANCELLED")
                    await crud.mark_event_processed(db, event_id)
                    should_publish_rollback = True
                    rollback_reason = payload.get("reason", "Inventory insufficient")
                    
                else:
                    logger.warning(f"Unsupported event type received: {event_type}")
                    return

    # INTERVIEW NOTE: Publish events *after* database transaction commits to avoid dual-write failures
    # (e.g., publishing event about a DB update that ends up rolling back).
    # If the publish fails here, the RabbitMQ consumer will catch the exception and retry the message.
    # On retry, `already_processed` will be True, but `should_publish_rollback` will be set to True,
    # ensuring we try publishing again.
    if should_publish_rollback:
        cancel_event = OrderCancelledEvent(
            metadata=EventMetadata(
                correlation_id=correlation_id,
                event_type="OrderCancelled"
            ),
            order_id=order_id,
            reason=rollback_reason
        )
        await rabbit_client.publish(
            routing_key="order.cancelled",
            event_data=cancel_event.model_dump(),
            correlation_id=correlation_id
        )
        logger.info(f"Published compensating OrderCancelled event for order '{order_id}'")
