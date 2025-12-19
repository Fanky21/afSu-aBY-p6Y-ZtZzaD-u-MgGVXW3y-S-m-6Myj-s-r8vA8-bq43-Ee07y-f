"""
Configuration settings using pydantic-settings.
"""
from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # Database
    database_url: str = "postgresql://user:pass@storage:5432/logdb"
    db_pool_min_size: int = 5
    db_pool_max_size: int = 20
    
    # Redis
    redis_url: str = "redis://broker:6379"
    
    # Worker
    worker_count: int = 4
    
    # Logging
    log_level: str = "INFO"
    
    # App
    app_name: str = "Pub-Sub Log Aggregator"
    app_version: str = "1.0.0"
    
    class Config:
        env_file = ".env"
        case_sensitive = False


@lru_cache()
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()
