import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession
from inventory_service.app import crud, models
from inventory_service.app.config import settings
from inventory_service.app.database import engine, Base, get_db
from inventory_service.app.redis_client import redis_cache
from inventory_service.app.event_handlers import route_inventory_event
from shared.rabbit_utils import RabbitMQClient
from shared.logging_utils import set_correlation_id, setup_logger

logger = setup_logger("inventory_main")

# Initialize RabbitMQ client
rabbit_client = RabbitMQClient(settings.rabbitmq_url)

class StockSeed(BaseModel):
    product_id: str
    quantity: int = Field(ge=0, description="Stock quantity must be non-negative")

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan context manager for startup and shutdown."""
    logger.info("Initializing inventory database, Redis, and RabbitMQ connection...")
    
    # Initialize database tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        
    # Connect to Redis
    redis_cache.connect()
    
    # Connect to RabbitMQ
    await rabbit_client.connect()
    
    # Start consumer in the background
    asyncio.create_task(
        rabbit_client.start_listening(
            queue_name="inventory_service_queue",
            routing_keys=["order.created", "order.cancelled", "payment.completed"],
            handler=lambda payload: route_inventory_event(payload, rabbit_client)
        )
    )
    yield
    # Shutdown actions
    await rabbit_client.close()
    await redis_cache.close()
    logger.info("Shutdown complete.")

app = FastAPI(
    title="Inventory Service",
    description="Manages product stock, reservations, and cache-aside implementation.",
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
    return {"status": "healthy", "service": "inventory-service"}

@app.get("/inventory/{product_id}")
async def get_stock(product_id: str, db: AsyncSession = Depends(get_db)):
    """Retrieve stock level for a product. Demonstrates Cache-Aside behavior."""
    stock_qty = await crud.get_stock_level(db, product_id)
    return {"product_id": product_id, "available_stock": stock_qty}

@app.post("/inventory/stock", status_code=200)
async def seed_stock(stock_seed: StockSeed, db: AsyncSession = Depends(get_db)):
    """
    Seed/update stock levels.
    Demonstrates Cache Invalidation when a write occurs.
    """
    async with db.begin():
        db_stock = await crud.get_stock_db(db, stock_seed.product_id, lock=True)
        if db_stock:
            db_stock.quantity += stock_seed.quantity
        else:
            db_stock = models.Stock(product_id=stock_seed.product_id, quantity=stock_seed.quantity)
            db.add(db_stock)
            
        # Invalidate cache to maintain consistency
        await redis_cache.invalidate_stock_level(stock_seed.product_id)
        
    return {"status": "success", "product_id": stock_seed.product_id, "new_stock_level": db_stock.quantity}
