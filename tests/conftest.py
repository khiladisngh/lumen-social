from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import Callable, Generator

import pytest
from cryptography.fernet import Fernet
from pydantic import SecretStr

from lumen_social.infra.config import Settings
from lumen_social.infra.db.health import normalize_async_database_url


def pytest_asyncio_loop_factories() -> dict[str, Callable[[], asyncio.AbstractEventLoop]]:
    """Use SelectorEventLoop on Windows for psycopg3 async without deprecated policies."""
    if sys.platform == "win32":
        return {"selector": asyncio.SelectorEventLoop}
    return {"default": asyncio.new_event_loop}


@pytest.fixture(scope="session")
def _pg_test_url() -> Generator[str]:
    env_url = os.environ.get("LUMEN_SOCIAL_TEST_DATABASE_URL") or os.environ.get(
        "LUMEN_SOCIAL_DATABASE_URL"
    )
    if env_url:
        yield normalize_async_database_url(env_url)
        return

    from testcontainers.community.postgres import PostgresContainer

    try:
        container = PostgresContainer("postgres:19-alpine", driver="psycopg")
        container.start()
    except Exception as exc:
        raise RuntimeError(
            "Unable to start testcontainers postgres:19-alpine; "
            "start Docker or set LUMEN_SOCIAL_TEST_DATABASE_URL / LUMEN_SOCIAL_DATABASE_URL."
        ) from exc
    try:
        yield normalize_async_database_url(container.get_connection_url(driver="psycopg"))
    finally:
        container.stop()


@pytest.fixture
def pg_settings(_pg_test_url: str) -> Settings:
    return Settings(
        database_url=SecretStr(_pg_test_url),
        jwt_secret=SecretStr("integration-test-jwt-secret-min-32-chars!!"),
        fernet_key=SecretStr(Fernet.generate_key().decode("ascii")),
        webhook_secret=SecretStr("integration-test-webhook-secret-32-chars!!"),
        environment="test",
    )
