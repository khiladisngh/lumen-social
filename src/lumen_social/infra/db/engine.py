from __future__ import annotations

from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import Session, sessionmaker

from lumen_social.infra.config import Settings
from lumen_social.infra.db.health import (
    create_engine_and_sessionmaker,
    normalize_async_database_url,
    ping_database,
)

__all__ = [
    "create_engine_and_sessionmaker",
    "create_sync_engine_and_sessionmaker",
    "normalize_async_database_url",
    "ping_database",
]


def create_sync_engine_and_sessionmaker(
    settings: Settings,
) -> tuple[Engine, sessionmaker[Session]]:
    """Build a synchronous psycopg3 SQLAlchemy engine and session factory for CLI/migration use."""
    engine = create_engine(
        normalize_async_database_url(settings.database_url.get_secret_value()),
        pool_pre_ping=True,
    )
    factory = sessionmaker(engine, expire_on_commit=False)
    return engine, factory
