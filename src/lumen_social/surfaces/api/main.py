from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from lumen_social.infra.config import Settings, load_settings
from lumen_social.infra.crypto import TokenCipher
from lumen_social.infra.db.health import create_engine_and_sessionmaker, ping_database
from lumen_social.infra.logging import configure_logging, get_logger


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build the FastAPI application with fail-closed PG19 readiness probes."""
    resolved = settings if settings is not None else load_settings()
    configure_logging(resolved.log_level)
    log = get_logger("lumen_social.api")
    cipher = TokenCipher(resolved.fernet_key)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        engine, sessionmaker = create_engine_and_sessionmaker(resolved)
        app.state.settings = resolved
        app.state.engine = engine
        app.state.sessionmaker = sessionmaker
        app.state.cipher = cipher
        log.info("social_api_started", environment=resolved.environment)
        try:
            yield
        finally:
            await engine.dispose()
            log.info("social_api_stopped")

    app = FastAPI(title="Lumen Social", version="0.1.0", lifespan=lifespan)
    app.state.settings = resolved
    app.state.cipher = cipher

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
