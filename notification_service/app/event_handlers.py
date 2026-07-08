import logging
from notification_service.app import crud
from notification_service.app.database import async_session_factory
from shared.logging_utils import setup_logger

logger = setup_logger("notification_event_handlers")

async def route_notification_event(payload: dict):
    """
    Consumer routing for Notification Service.
    Listens to terminal events:
    - PaymentCompleted -> Send success notification
    - PaymentFailed -> Send failure notification
    - InventoryInsufficient -> Send out-of-stock notification
    """
    metadata = payload.get("metadata", {})
    event_type = metadata.get("event_type")
    event_id = metadata.get("event_id")
    order_id = payload.get("order_id")

    logger.info(
        f"Processing notification event '{event_type}' for order '{order_id}'", 
        extra={"event_type": event_type, "order_id": order_id}
    )

    recipient = f"customer_for_order_{order_id}@example.com"
    subject = ""
    message = ""

    if event_type == "PaymentCompleted":
        subject = f"Order Confirmation - {order_id}"
        message = f"Thank you for your order! Payment of {payload.get('amount')} was successful. Transaction ID: {payload.get('transaction_id')}."
        
    elif event_type == "PaymentFailed":
        subject = f"Payment Failed - Order {order_id}"
        message = f"We were unable to process your payment for order {order_id}. Reason: {payload.get('reason')}. The order has been cancelled."
        
    elif event_type == "InventoryInsufficient":
        subject = f"Order Cancelled (Out of Stock) - {order_id}"
        message = f"We regret to inform you that order {order_id} has been cancelled because we ran out of stock. Reason: {payload.get('reason')}."
        
    else:
        logger.warning(f"Unsupported event type received: {event_type}")
        return

    # Process and log within a DB transaction
    async with async_session_factory() as db:
        async with db.begin():
            if await crud.is_event_processed(db, event_id):
                logger.warning(f"Notification event '{event_id}' already processed. Skipping.")
                return
            
            # Record notification in database
            await crud.create_notification_log(
                db=db,
                order_id=order_id,
                recipient=recipient,
                subject=subject,
                message=message,
                status="SENT"
            )
            
            # Deduplicate event
            await crud.mark_event_processed(db, event_id)

    # Simulate dispatching via print/logs
    logger.info(
        f"[EMAIL SENT] To: {recipient} | Subject: {subject} | Body: {message}",
        extra={
            "recipient": recipient,
            "subject": subject,
            "message_body": message
        }
    )
