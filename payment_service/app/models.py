from datetime import datetime, timezone
from sqlalchemy import Column, String, Integer, Float, DateTime
from payment_service.app.database import Base

class PaymentTransaction(Base):
    """
    SQLAlchemy model representing a mock payment transaction.
    """
    __tablename__ = "payments"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    order_id = Column(String, nullable=False, index=True)
    amount = Column(Float, nullable=False)
    status = Column(String, nullable=False)  # SUCCESS, FAILED
    transaction_id = Column(String, nullable=False, unique=True)
    reason = Column(String, nullable=True)   # Error details if FAILED
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

class ProcessedEvent(Base):
    """Deduplication store for incoming event IDs."""
    __tablename__ = "processed_events"
    
    event_id = Column(String, primary_key=True)
    processed_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
