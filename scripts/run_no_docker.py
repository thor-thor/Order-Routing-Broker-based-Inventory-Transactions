import os
import asyncio
import sys

# Ensure the workspace and shared directory are in the Python search path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../shared")))

# Force mock mode before importing any application code
os.environ["USE_MOCK"] = "true"

import uvicorn
from order_service.app.main import app as order_app
from inventory_service.app.main import app as inventory_app
from payment_service.app.main import app as payment_app
from notification_service.app.main import app as notification_app

async def start_server(app, port, name):
    """Start an individual microservice on a specific port."""
    print(f"Starting {name} on port {port}...")
    config = uvicorn.Config(
        app, 
        host="127.0.0.1", 
        port=port, 
        log_level="warning", # Quiet Uvicorn default logging to keep trace logs clean
        access_log=False
    )
    server = uvicorn.Server(config)
    await server.serve()

async def main():
    print("=" * 60)
    print(" LAUNCHING ORDER PROCESSING PIPELINE - NO DOCKER MODE")
    print("=" * 60)
    print("  - Database: SQLite (async aiosqlite)")
    print("  - Messaging: In-Memory Mock Queue Broker")
    print("  - Cache: In-Memory Mock Redis Cache")
    print("=" * 60)
    print("Spinning up services concurrent event loops...\n")
    
    try:
        await asyncio.gather(
            start_server(order_app, 8000, "Order Service"),
            start_server(inventory_app, 8001, "Inventory Service"),
            start_server(payment_app, 8002, "Payment Service"),
            start_server(notification_app, 8003, "Notification Service")
        )
    except KeyboardInterrupt:
        print("\nStopping all services...")

if __name__ == "__main__":
    asyncio.run(main())
