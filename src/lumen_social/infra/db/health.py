from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from lumen_social.infra.config import Settings


def normalize_async_database_url(raw_url: str) -> str:
    """Ensure Postgres DSNs use SQLAlchemy's psycopg3 async dialect."""
    trimmed = raw_url.strip()
    if trimmed.startswith("postgres://"):
        return "postgresql+psycopg://" + trimmed.removeprefix("postgres://")
    if trimmed.startswith("postgresql://"):
        return "postgresql+psycopg://" + trimmed.removeprefix("postgresql://")
    if trimmed.startswith("postgresql+psycopg2://"):
        return "postgresql+psycopg://" + trimmed.removeprefix("postgresql+psycopg2://")
    return trimmed


def create_engine_and_sessionmaker(
    settings: Settings,
) -> tuple[AsyncEngine, async_sessionmaker[AsyncSession]]:
    """Build the SQLAlchemy async engine and session factory for PostgreSQL 19."""
    engine = create_async_engine(
        normalize_async_database_url(settings.database_url.get_secret_value()),
        pool_size=10,
        max_overflow=10,
        pool_pre_ping=True,
    )
    sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
    return engine, sessionmaker


async def ping_database(engine: AsyncEngine) -> dict[str, int | str]:
    """Verify live PG19 connectivity with SELECT 1 and report parsed version."""
    async with engine.connect() as conn:
        result = await conn.execute(
            text(
                "SELECT 1,"
                " current_setting('server_version_num')::int,"
                " current_setting('server_version')"
            )
        )
        one, version_num, version_str = result.one()
    if int(one) != 1:
        raise RuntimeError("Unexpected PostgreSQL health ping response.")
    return {
        "postgres_major": int(version_num) // 10000,
        "postgres_version": str(version_str),
    }
