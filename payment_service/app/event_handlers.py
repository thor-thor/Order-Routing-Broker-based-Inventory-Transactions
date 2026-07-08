import random
import logging
from uuid import uuid4
from payment_service.app import crud
from payment_service.app.config import settings
from payment_service.app.database import async_session_factory
from shared.rabbit_utils import RabbitMQClient
from shared.events import (
    PaymentCompletedEvent, 
    PaymentFailedEvent, 
    EventMetadata
)
from shared.logging_utils import setup_logger

logger = setup_logger("payment_event_handlers")

async def route_payment_event(payload: dict, rabbit_client: RabbitMQClient):
    """
    Consumer routing for Payment Service.
    Listens to:
    - InventoryReserved -> Charge customer (simulated success/fail) -> Publish PaymentCompleted or PaymentFailed
    """
    metadata = payload.get("metadata", {})
    event_type = metadata.get("event_type")
    event_id = metadata.get("event_id")
    correlation_id = metadata.get("correlation_id", "")
    order_id = payload.get("order_id")

    logger.info(
        f"Processing payment event '{event_type}' for order '{order_id}'", 
        extra={"event_type": event_type, "order_id": order_id}
    )

    if event_type == "InventoryReserved":
        # Calculate total order amount from reserved items details
        items = payload.get("reserved_items", [])
        total_amount = sum(item["quantity"] * item["unit_price"] for item in items)
        
        # Simulate payment gateway charging
        is_success = random.random() >= settings.payment_failure_rate
        transaction_id = str(uuid4())
        status = "SUCCESS" if is_success else "FAILED"
        reason = None if is_success else "Card declined by bank (Simulated payment gateway failure)"
        
        # Begin DB transaction
        async with async_session_factory() as db:
            async with db.begin():
                if await crud.is_event_processed(db, event_id):
                    logger.warning(f"InventoryReserved event '{event_id}' already processed. Skipping.")
                    return
                
                # Record transaction details in Postgres database
                await crud.create_payment_transaction(
                    db=db,
                    order_id=order_id,
                    amount=total_amount,
                    status=status,
                    transaction_id=transaction_id,
                    reason=reason
                )
                
                # Deduplicate event
                await crud.mark_event_processed(db, event_id)
                
        # Publish downstream results after successful commit
        if is_success:
            success_event = PaymentCompletedEvent(
                metadata=EventMetadata(
                    correlation_id=correlation_id,
                    event_type="PaymentCompleted"
                ),
                order_id=order_id,
                transaction_id=transaction_id,
                amount=total_amount
            )
            await rabbit_client.publish(
                routing_key="payment.completed",
                event_data=success_event.model_dump(),
                correlation_id=correlation_id
            )
        else:
            failure_event = PaymentFailedEvent(
                metadata=EventMetadata(
                    correlation_id=correlation_id,
                    event_type="PaymentFailed"
                ),
                order_id=order_id,
                reason=reason
            )
            await rabbit_client.publish(
                routing_key="payment.failed",
                event_data=failure_event.model_dump(),
                correlation_id=correlation_id
            )
            
    else:
        logger.warning(f"Unsupported event type received: {event_type}")
