import logging
import contextvars
from datetime import datetime, timezone
from pythonjsonlogger import jsonlogger

# Context variable to hold correlation_id for the current task/request
correlation_id_ctx = contextvars.ContextVar("correlation_id", default="")

def get_correlation_id() -> str:
    """Retrieve the current task-local correlation ID."""
    return correlation_id_ctx.get()

def set_correlation_id(cid: str) -> None:
    """Set the current task-local correlation ID."""
    correlation_id_ctx.set(cid)

class CorrelationIdJSONFormatter(jsonlogger.JsonFormatter):
    """
    Custom JSON log formatter that automatically injects the current task-local 
    correlation ID and formats timestamps in ISO-8601.
    """
    def add_fields(self, log_record, record, message_dict):
        super().add_fields(log_record, record, message_dict)
        
        # Inject correlation_id from contextvar
        log_record["correlation_id"] = get_correlation_id()
        
        # Format timestamp to ISO 8601
        log_record["timestamp"] = datetime.fromtimestamp(record.created, timezone.utc).isoformat()
        
        # Standard logging fields
        log_record["level"] = record.levelname
        log_record["logger"] = record.name

def setup_logger(name: str, level: str = "INFO") -> logging.Logger:
    """
    Configure and return a logger with JSON formatting and correlation ID tracking.
    """
    logger = logging.getLogger(name)
    logger.setLevel(level)
    logger.propagate = False
    
    # Avoid adding multiple handlers if setup is run multiple times
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = CorrelationIdJSONFormatter(
            "%(timestamp)s %(level)s %(logger)s %(message)s"
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        
    return logger
