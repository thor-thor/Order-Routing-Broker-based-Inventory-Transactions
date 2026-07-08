from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    """
    Application settings for Inventory Service, loaded from environment variables.
    """
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/inventory_db"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    redis_url: str = "redis://localhost:6379/0"
    port: int = 8001
    log_level: str = "INFO"

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

import os
settings = Settings()

if os.environ.get("USE_MOCK", "false").lower() == "true":
    settings.database_url = "sqlite+aiosqlite:///inventory_db.sqlite"

