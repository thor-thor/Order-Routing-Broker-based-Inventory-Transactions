from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    """
    Application settings for Payment Service.
    Includes failure rate to simulate transaction failures during Saga processing.
    """
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/payment_db"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    port: int = 8002
    log_level: str = "INFO"
    payment_failure_rate: float = 0.2 # Default 20% failure rate for simulation

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

import os
settings = Settings()

if os.environ.get("USE_MOCK", "false").lower() == "true":
    settings.database_url = "sqlite+aiosqlite:///payment_db.sqlite"

