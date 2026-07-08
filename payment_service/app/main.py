import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, Response
from pydantic import BaseModel, Field
from payment_service.app.config import settings
from payment_service.app.database import engine, Base
from payment_service.app.event_handlers import route_payment_event
from shared.rabbit_utils import RabbitMQClient
from shared.logging_utils import set_correlation_id, setup_logger

logger = setup_logger("payment_main")

# Initialize RabbitMQ Client
rabbit_client = RabbitMQClient(settings.rabbitmq_url)

class FailureRateConfig(BaseModel):
    rate: float = Field(ge=0.0, le=1.0, description="Rate must be between 0.0 and 1.0")

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup and shutdown."""
    logger.info("Initializing payment database and starting RabbitMQ consumers...")
    
    # Initialize database tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        
    await rabbit_client.connect()
    
    # Start consumer in the background
    asyncio.create_task(
        rabbit_client.start_listening(
            queue_name="payment_service_queue",
            routing_keys=["inventory.reserved"],
            handler=lambda payload: route_payment_event(payload, rabbit_client)
        )
    )
    yield
    # Shutdown actions
    await rabbit_client.close()
    logger.info("Shutdown complete.")

app = FastAPI(
    title="Payment Service",
    description="Simulates card transactions and triggers payment status events.",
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
    return {
        "status": "healthy", 
        "service": "payment-service",
        "failure_rate": settings.payment_failure_rate
    }

@app.post("/payment/failure-rate", status_code=200)
async def update_failure_rate(config: FailureRateConfig):
    """Dynamically updates the failure rate of the payment simulation for testing."""
    old_rate = settings.payment_failure_rate
    settings.payment_failure_rate = config.rate
    logger.info(f"Updated payment failure rate from {old_rate} to {config.rate}")
    return {"status": "success", "old_rate": old_rate, "new_rate": config.rate}
