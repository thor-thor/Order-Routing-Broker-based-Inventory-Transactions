import json
import asyncio
from uuid import uuid4
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends, Header, HTTPException, Request, Response
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import IntegrityError
from order_service.app import crud, models, schemas
from order_service.app.config import settings
from order_service.app.database import engine, Base, get_db
from order_service.app.event_handlers import route_order_event
from shared.rabbit_utils import RabbitMQClient
from shared.events import OrderCreatedEvent, EventMetadata
from shared.logging_utils import set_correlation_id, get_correlation_id, setup_logger

logger = setup_logger("order_main")

# Initialize RabbitMQ Client
rabbit_client = RabbitMQClient(settings.rabbitmq_url)

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager to handle app startup and shutdown logic."""
    logger.info("Initializing database and starting RabbitMQ consumers...")
    # Create DB tables if they don't exist
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        
    await rabbit_client.connect()
    
    # Start consuming order-related downstream events in the background
    asyncio.create_task(
        rabbit_client.start_listening(
            queue_name="order_service_queue",
            routing_keys=["payment.completed", "payment.failed", "inventory.insufficient"],
            handler=lambda payload: route_order_event(payload, rabbit_client)
        )
    )
    yield
    # Shutdown logic
    await rabbit_client.close()
    logger.info("Shutdown complete.")

app = FastAPI(
    title="Order Service",
    description="Accepts orders, orchestrates saga choreography, and exposes DLQ utilities.",
    version="1.0.0",
    lifespan=lifespan
)

@app.middleware("http")
async def correlation_id_middleware(request: Request, call_next):
    """
    Middleware that reads/injects the correlation ID from 'X-Correlation-ID' header,
    setting it in the task-local contextvars for logging.
    """
    correlation_id = request.headers.get("X-Correlation-ID") or str(uuid4())
    set_correlation_id(correlation_id)
    
    response: Response = await call_next(request)
    response.headers["X-Correlation-ID"] = correlation_id
    return response

@app.get("/health")
async def health_check():
    """Basic health check endpoint."""
    return {"status": "healthy", "service": "order-service"}

@app.post("/orders", response_model=schemas.OrderResponse, status_code=201)
async def create_order(
    order_in: schemas.OrderCreate, 
    idempotency_key: str = Header(None, alias="Idempotency-Key"),
    db: AsyncSession = Depends(get_db)
):
    """
    Create a new order. 
    Accepts client-provided 'Idempotency-Key' to enforce REST level idempotency.
    """
    correlation_id = get_correlation_id()
    
    if idempotency_key:
        # Check if request has already been processed
        cached_req = await crud.get_idempotent_request(db, idempotency_key)
        if cached_req:
            logger.info(f"Duplicate REST request detected for idempotency key '{idempotency_key}'")
            if cached_req.response_code >= 400:
                raise HTTPException(status_code=cached_req.response_code, detail=cached_req.response_body)
            return cached_req.response_body

    try:
        # Process order logic in database transaction
        async with db.begin():
            db_order = await crud.create_order(db, order_in)
            
            # Map DB order items to event schema
            event_items = [
                {
                    "product_id": item.product_id,
                    "quantity": item.quantity,
                    "unit_price": item.unit_price
                } for item in db_order.items
            ]
            
            # Construct OrderCreated event
            event = OrderCreatedEvent(
                metadata=EventMetadata(
                    correlation_id=correlation_id,
                    event_type="OrderCreated"
                ),
                order_id=db_order.id,
                customer_id=db_order.customer_id,
                items=event_items,
                total_amount=db_order.total_amount
            )
            
            # Prepare API response payload
            response_payload = schemas.OrderResponse.model_validate(db_order).model_dump()
            
            # If idempotency key was supplied, save it along with response payload in same transaction
            if idempotency_key:
                await crud.save_idempotent_request(db, idempotency_key, 201, response_payload)
                
            # Publish event to RabbitMQ
            await rabbit_client.publish(
                routing_key="order.created",
                event_data=event.model_dump(),
                correlation_id=correlation_id
            )
            
            return db_order

    except IntegrityError:
        # Handle concurrent race condition: if two requests with the same key submit simultaneously,
        # one fails on duplicate primary key index inside db.
        logger.warning(f"IntegrityError encountered, fetching cached request for key '{idempotency_key}'")
        cached_req = await crud.get_idempotent_request(db, idempotency_key)
        if cached_req:
            return cached_req.response_body
        raise HTTPException(status_code=500, detail="Database race condition occurred during order creation.")

@app.get("/orders/{order_id}", response_model=schemas.OrderResponse)
async def get_order(order_id: str, db: AsyncSession = Depends(get_db)):
    """Retrieve details and current status of an order."""
    db_order = await crud.get_order(db, order_id)
    if not db_order:
        raise HTTPException(status_code=404, detail="Order not found")
    return db_order

@app.get("/dlq")
async def inspect_dlq():
    """
    Utility endpoint to inspect messages current residing in the Dead-Letter Queue.
    Fetches up to 10 messages, then returns them to the queue.
    """
    if not rabbit_client.channel or rabbit_client.channel.is_closed:
        return {"error": "RabbitMQ client not connected"}
        
    queue = await rabbit_client.channel.declare_queue("dead_letter_queue", durable=True)
    messages = []
    fetched = []
    
    try:
        for _ in range(10):
            msg = await queue.get(no_ack=False)
            if not msg:
                break
            fetched.append(msg)
            try:
                body = json.loads(msg.body.decode("utf-8"))
            except Exception:
                body = msg.body.decode("utf-8")
                
            messages.append({
                "message_id": msg.message_id,
                "routing_key": msg.routing_key,
                "headers": dict(msg.headers) if msg.headers else {},
                "body": body
            })
    finally:
        # Requeue all inspected messages so they remain in the DLQ for review
        for msg in fetched:
            await msg.nack(requeue=True)
            
    return {
        "dlq_size": queue.declaration_result.message_count,
        "messages": messages
    }

@app.post("/dlq/replay")
async def replay_dlq():
    """
    Utility endpoint to replay all messages currently residing in the Dead-Letter Queue.
    Publishes each message back to the main exchange with its original routing key,
    and then deletes it from the DLQ.
    """
    if not rabbit_client.channel or rabbit_client.channel.is_closed:
        return {"error": "RabbitMQ client not connected"}
        
    queue = await rabbit_client.channel.declare_queue("dead_letter_queue", durable=True)
    replayed_count = 0
    
    while True:
        msg = await queue.get(no_ack=False)
        if not msg:
            break
            
        try:
            payload = json.loads(msg.body.decode("utf-8"))
            
            # Inspect RabbitMQ DLX headers for the original routing key
            x_death = msg.headers.get("x-death", [])
            original_routing_key = None
            if x_death and isinstance(x_death, list):
                original_routing_key = x_death[0].get("routing-keys", [None])[0]
                
            # If header is missing, map dynamically based on event_type
            if not original_routing_key:
                event_type = payload.get("metadata", {}).get("event_type")
                mapping = {
                    "OrderCreated": "order.created",
                    "InventoryReserved": "inventory.reserved",
                    "InventoryInsufficient": "inventory.insufficient",
                    "PaymentCompleted": "payment.completed",
                    "PaymentFailed": "payment.failed",
                    "OrderCancelled": "order.cancelled"
                }
                original_routing_key = mapping.get(event_type)
                
            if not original_routing_key:
                logger.error(f"Cannot identify routing key for DLQ message {msg.message_id}, requeuing.")
                await msg.nack(requeue=True)
                continue
                
            correlation_id = msg.headers.get("correlation_id", msg.correlation_id or "")
            
            # Re-publish back to main exchange
            await rabbit_client.publish(
                routing_key=original_routing_key,
                event_data=payload,
                correlation_id=correlation_id
            )
            # Acknowledge and delete message from DLQ
            await msg.ack()
            replayed_count += 1
            logger.info(f"Replayed message '{msg.message_id}' to routing key '{original_routing_key}'")
        except Exception as e:
            logger.error(f"Failed to replay DLQ message: {e}")
            await msg.nack(requeue=True)
            
    return {"status": "success", "replayed_count": replayed_count}
