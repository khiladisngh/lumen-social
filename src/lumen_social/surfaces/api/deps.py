from __future__ import annotations

from typing import Annotated, NoReturn

from fastapi import Depends, Header, HTTPException, Request
from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumen_social.app.bus import SocialCommandBus
from lumen_social.domain.commands import VerifiedActor
from lumen_social.domain.types import (
    ChannelLifecycleError,
    DeleteFailedError,
    DomainError,
    GateRejectedError,
    PersonalAccountBlockedError,
    QuotaExceededError,
    SlotTransitionError,
    TextLimitError,
)
from lumen_social.infra.auth.tokens import TokenService
from lumen_social.infra.config import Settings


def get_settings(request: Request) -> Settings:
    return request.app.state.settings  # type: ignore[no-any-return]


def get_bus(request: Request) -> SocialCommandBus:
    return request.app.state.bus  # type: ignore[no-any-return]


def get_tokens(request: Request) -> TokenService:
    return request.app.state.tokens  # type: ignore[no-any-return]


def get_sessionmaker(request: Request) -> async_sessionmaker[AsyncSession]:
    return request.app.state.sessionmaker  # type: ignore[no-any-return]


def get_current_actor(
    tokens: Annotated[TokenService, Depends(get_tokens)],
    authorization: Annotated[str | None, Header()] = None,
) -> VerifiedActor:
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    raw_token = authorization.split(" ", 1)[1].strip()
    if not raw_token:
        raise HTTPException(status_code=401, detail="Empty bearer token")
    try:
        return tokens.verify_token(raw_token)
    except GateRejectedError as exc:
        msg = str(exc)
        status = 403 if "human gate scopes" in msg else 401
        raise HTTPException(status_code=status, detail=msg) from exc


def raise_http_for_error(exc: Exception) -> NoReturn:
    """Translate domain and persistence errors into deterministic HTTP status codes."""
    if isinstance(exc, PersonalAccountBlockedError):
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    if isinstance(exc, GateRejectedError):
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    if isinstance(exc, TextLimitError):
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if isinstance(exc, QuotaExceededError):
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    if isinstance(exc, DeleteFailedError):
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    if isinstance(exc, LookupError):
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    if isinstance(exc, (ChannelLifecycleError, SlotTransitionError, IntegrityError)):
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    if isinstance(exc, (ValidationError, ValueError, TypeError)):
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if isinstance(exc, DomainError):
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    raise exc


ActorDep = Annotated[VerifiedActor, Depends(get_current_actor)]
BusDep = Annotated[SocialCommandBus, Depends(get_bus)]
SettingsDep = Annotated[Settings, Depends(get_settings)]
SessionmakerDep = Annotated[async_sessionmaker[AsyncSession], Depends(get_sessionmaker)]
