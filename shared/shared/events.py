from datetime import datetime, timezone
from typing import List
from uuid import uuid4
from pydantic import BaseModel, Field

class EventMetadata(BaseModel):
    """
    Metadata included in every event to support distributed tracing (correlation_id)
    and event deduplication/idempotency (event_id).
    """
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    correlation_id: str
    event_type: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

class OrderItem(BaseModel):
    product_id: str
    quantity: int
    unit_price: float

class BaseEvent(BaseModel):
    metadata: EventMetadata

class OrderCreatedEvent(BaseEvent):
    order_id: str
    customer_id: str
    items: List[OrderItem]
    total_amount: float

class InventoryReservedEvent(BaseEvent):
    order_id: str
    reserved_items: List[OrderItem]

class InventoryInsufficientEvent(BaseEvent):
    order_id: str
    reason: str

class PaymentCompletedEvent(BaseEvent):
    order_id: str
    transaction_id: str
    amount: float

class PaymentFailedEvent(BaseEvent):
    order_id: str
    reason: str

class OrderCancelledEvent(BaseEvent):
    order_id: str
    reason: str
