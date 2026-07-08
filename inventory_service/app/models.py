from datetime import datetime, timezone
from sqlalchemy import Column, String, Integer, DateTime
from inventory_service.app.database import Base

class Stock(Base):
    """
    Represents physical stock counts. 
    A Redis cache mirrors this table for quick reads.
    """
    __tablename__ = "stock"
    
    product_id = Column(String, primary_key=True)
    quantity = Column(Integer, nullable=False, default=0)

class Reservation(Base):
    """
    Tracks items reserved during the OrderCreated stage.
    Compensating actions release these reservations if downstream stages fail.
    """
    __tablename__ = "reservations"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    order_id = Column(String, nullable=False, index=True)
    product_id = Column(String, nullable=False)
    quantity = Column(Integer, nullable=False)
    status = Column(String, nullable=False, default="RESERVED") # RESERVED, RELEASED, FULFILLED
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

class ProcessedEvent(Base):
    """Deduplication store for incoming event IDs."""
    __tablename__ = "processed_events"
    
    event_id = Column(String, primary_key=True)
    processed_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
