import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, Response
from notification_service.app.config import settings
from notification_service.app.database import engine, Base
from notification_service.app.event_handlers import route_notification_event
from shared.rabbit_utils import RabbitMQClient
from shared.logging_utils import set_correlation_id, setup_logger

logger = setup_logger("notification_main")

# Initialize RabbitMQ Client
rabbit_client = RabbitMQClient(settings.rabbitmq_url)

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup and shutdown."""
    logger.info("Initializing notification database and starting RabbitMQ consumers...")
    
    # Initialize database tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        
    await rabbit_client.connect()
    
    # Start consumer in the background (listens for terminal saga states)
    asyncio.create_task(
        rabbit_client.start_listening(
            queue_name="notification_service_queue",
            routing_keys=["payment.completed", "payment.failed", "inventory.insufficient"],
            handler=lambda payload: route_notification_event(payload)
        )
    )
    yield
    # Shutdown actions
    await rabbit_client.close()
    logger.info("Shutdown complete.")

app = FastAPI(
    title="Notification Service",
    description="Logs and simulates email/SMS sends on pipeline completions and rollbacks.",
    version="1.0.0",
    lifespan=lifespan
)

@app.middleware("http")
async def correlation_id_middleware(request: Request, call_next):
    """Correlation ID propagation middleware."""
    correlation_id = request.headers.get("X-Correlation-ID") or ""
    set_correlation_id(correlation_id)
    
    response: Response = await call_next(request)
    if correlation_id:
        response.headers["X-Correlation-ID"] = correlation_id
    return response

@app.get("/health")
async def health_check():
    """Basic health check endpoint."""
    return {"status": "healthy", "service": "notification-service"}
