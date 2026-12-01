from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application configuration loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Async Reconciliation Engine"
    database_url: str = "sqlite+aiosqlite:///./recon.db"
    worker_concurrency: int = 4
    chunk_size: int = 500
    default_tolerance_cents: int = 0


settings = Settings()
