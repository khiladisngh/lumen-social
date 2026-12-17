from __future__ import annotations

from typing import cast

import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr

from lumen_social.infra.config import Settings
from lumen_social.infra.db.health import create_engine_and_sessionmaker, ping_database
from lumen_social.surfaces.api.main import create_app


@pytest.mark.asyncio
async def test_healthz_and_readyz_against_pg19(pg_settings: Settings) -> None:
    app: FastAPI = create_app(pg_settings)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
        ) as client,
    ):
        health = await client.get("/healthz")
        assert health.status_code == 200
        assert health.json() == {"status": "ok"}

        ready = await client.get("/readyz")
        assert ready.status_code == 200
        payload = ready.json()
        assert payload["status"] == "ready"
        assert payload["postgres_major"] >= 19
        assert isinstance(payload["postgres_version"], str) and payload["postgres_version"]


@pytest.mark.asyncio
async def test_ping_database_direct_against_pg19(pg_settings: Settings) -> None:
    engine, _sessionmaker = create_engine_and_sessionmaker(pg_settings)
    try:
        info = await ping_database(engine)
        assert int(info["postgres_major"]) >= 19
        assert isinstance(info["postgres_version"], str) and info["postgres_version"]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_readyz_returns_503_when_db_unreachable() -> None:
    bad_settings = Settings(
        database_url=SecretStr(
            "postgresql+psycopg://lumen_dev:badpass@127.0.0.1:1/unreachable?connect_timeout=1"
        ),
        jwt_secret=SecretStr("integration-test-jwt-secret-min-32-chars!!"),
        fernet_key=SecretStr(Fernet.generate_key().decode("ascii")),
        webhook_secret=SecretStr("integration-test-webhook-secret-32-chars!!"),
        environment="test",
    )
    app = create_app(bad_settings)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
        ) as client,
    ):
        ready = await client.get("/readyz")
        assert ready.status_code == 503
        body = cast(dict[str, object], ready.json())
        assert body["status"] == "not_ready"
        assert isinstance(body["detail"], str) and len(body["detail"]) > 0
        assert "badpass" not in body["detail"]
