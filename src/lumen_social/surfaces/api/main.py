from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumen_social.app.bus import SocialCommandBus
from lumen_social.infra.auth.tokens import TokenService
from lumen_social.infra.config import Settings, load_settings
from lumen_social.infra.crypto import TokenCipher
from lumen_social.infra.db.health import create_engine_and_sessionmaker, ping_database
from lumen_social.infra.logging import configure_logging, get_logger
from lumen_social.surfaces.api.routes_accounts import router as accounts_router
from lumen_social.surfaces.api.routes_analytics import router as analytics_router
from lumen_social.surfaces.api.routes_channels import router as channels_router
from lumen_social.surfaces.api.routes_commissions import router as commissions_router
from lumen_social.surfaces.api.routes_dailies import router as dailies_router
from lumen_social.surfaces.api.routes_deliveries import router as deliveries_router
from lumen_social.surfaces.api.routes_events import router as events_router
from lumen_social.surfaces.api.routes_slots import router as slots_router
from lumen_social.surfaces.mcp.server import create_mcp_server


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build the FastAPI + FastMCP application with fail-closed PG19 readiness probes."""
    resolved = settings if settings is not None else load_settings()
    configure_logging(resolved.log_level)
    log = get_logger("lumen_social.api")

    cipher = TokenCipher(resolved.fernet_key)
    tokens = TokenService(resolved.jwt_secret)
    bus_holder: dict[str, SocialCommandBus] = {}
    sm_holder: dict[str, async_sessionmaker[AsyncSession]] = {}

    mcp = create_mcp_server(
        lambda: bus_holder["bus"],
        tokens,
        sessionmaker_getter=lambda: sm_holder["sessionmaker"],
    )
    mcp_app = mcp.http_app(path="/", stateless_http=True, json_response=True)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        engine, sessionmaker = create_engine_and_sessionmaker(resolved)
        bus = SocialCommandBus(sessionmaker, cipher=cipher)
        bus_holder["bus"] = bus
        sm_holder["sessionmaker"] = sessionmaker
        app.state.settings = resolved
        app.state.engine = engine
        app.state.sessionmaker = sessionmaker
        app.state.bus = bus
        app.state.cipher = cipher
        app.state.tokens = tokens
        app.state.mcp = mcp
        log.info("social_api_started", environment=resolved.environment)
        try:
            async with mcp_app.lifespan(app):
                yield
        finally:
            await engine.dispose()
            log.info("social_api_stopped")

    app = FastAPI(title="Lumen Social", version="0.1.0", lifespan=lifespan)
    app.state.settings = resolved
    app.state.cipher = cipher
    app.state.tokens = tokens
    app.state.mcp = mcp

    app.include_router(channels_router)
    app.include_router(slots_router)
    app.include_router(commissions_router)
    app.include_router(dailies_router)
    app.include_router(deliveries_router)
    app.include_router(accounts_router)
    app.include_router(analytics_router)
    app.include_router(events_router)
    app.mount("/mcp", mcp_app)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz", response_model=None)
    async def readyz() -> dict[str, int | str] | JSONResponse:
        try:
            info = await ping_database(app.state.engine)
        except (SQLAlchemyError, OSError, TimeoutError) as exc:
            detail = f"database unreachable ({exc.__class__.__name__})"
            log.error("readiness_check_failed", detail=detail)
            return JSONResponse(
                status_code=503,
                content={"status": "not_ready", "detail": detail},
            )
        return {"status": "ready", **info}

    return app
