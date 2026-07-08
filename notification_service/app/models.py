from datetime import datetime, timezone
from sqlalchemy import Column, String, Integer, DateTime
from notification_service.app.database import Base

class NotificationLog(Base):
    """
    SQLAlchemy model representing an email/SMS notification log.
    """
    __tablename__ = "notification_logs"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    order_id = Column(String, nullable=False, index=True)
    recipient = Column(String, nullable=False)
    subject = Column(String, nullable=False)
    message = Column(String, nullable=False)
    status = Column(String, nullable=False, default="SENT")
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

class ProcessedEvent(Base):
    """Deduplication store for incoming event IDs."""
    __tablename__ = "processed_events"
    
    event_id = Column(String, primary_key=True)
    processed_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
