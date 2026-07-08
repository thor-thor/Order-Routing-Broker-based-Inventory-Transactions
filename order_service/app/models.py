from datetime import datetime, timezone
from sqlalchemy import Column, String, Float, Integer, ForeignKey, DateTime, JSON
from sqlalchemy.orm import relationship
from order_service.app.database import Base

class Order(Base):
    """
    SQLAlchemy model representing an Order in the system.
    Transitions through statuses: PENDING -> COMPLETED / CANCELLED.
    """
    __tablename__ = "orders"
    
    id = Column(String, primary_key=True)
    customer_id = Column(String, nullable=False)
    total_amount = Column(Float, nullable=False)
    status = Column(String, nullable=False, default="PENDING")  # PENDING, COMPLETED, CANCELLED
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    updated_at = Column(
        DateTime(timezone=True), 
        default=lambda: datetime.now(timezone.utc), 
        onupdate=lambda: datetime.now(timezone.utc)
    )
    
    # Eagerly load items via selectin for clean async operation
    items = relationship("OrderItem", back_populates="order", cascade="all, delete-orphan", lazy="selectin")

class OrderItem(Base):
    """
    Individual items belonging to a specific order.
    """
    __tablename__ = "order_items"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    order_id = Column(String, ForeignKey("orders.id"), nullable=False)
    product_id = Column(String, nullable=False)
    quantity = Column(Integer, nullable=False)
    unit_price = Column(Float, nullable=False)
    
    order = relationship("Order", back_populates="items")

class ProcessedEvent(Base):
    """
    Deduplication store for events consumed from RabbitMQ (Message Broker Idempotency).
    If an event_id exists here, the message has already been processed.
    """
    __tablename__ = "processed_events"
    
    event_id = Column(String, primary_key=True)
    processed_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

class IdempotentRequest(Base):
    """
    Deduplication store for incoming REST API requests (API Idempotency).
    Stores the user-supplied idempotency key and cached response.
    """
    __tablename__ = "idempotent_requests"
    
    key = Column(String, primary_key=True)
    response_code = Column(Integer, nullable=False)
    response_body = Column(JSON, nullable=False)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
