from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    """
    Application settings for Order Service, loaded from environment variables.
    """
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/order_db"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    port: int = 8000
    log_level: str = "INFO"

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

import os
settings = Settings()

if os.environ.get("USE_MOCK", "false").lower() == "true":
    settings.database_url = "sqlite+aiosqlite:///order_db.sqlite"

