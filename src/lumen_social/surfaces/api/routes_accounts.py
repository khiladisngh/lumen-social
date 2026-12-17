from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Query
from pydantic import BaseModel, ConfigDict, Field, field_validator

from lumen_social.domain.types import Platform, Provider, validate_strict_bool_field
from lumen_social.infra.db.models import SocialAccountRow
from lumen_social.infra.db.repositories import UnitOfWork
from lumen_social.surfaces.api.deps import (
    ActorDep,
    BusDep,
    SessionmakerDep,
    raise_http_for_error,
)

router = APIRouter(prefix="/api/v1/accounts", tags=["accounts"])


class LinkAccountBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    channel_id: UUID
    platform: Platform
    provider: Provider
    external_account_id: str = Field(min_length=1)
    display_name: str = Field(min_length=1)
    credentials: dict[str, Any] | str
    handle: str = ""
    oauth_app_key: str = ""
    ai_disclosure_default: bool = False
    expected_youtube_channel_id: str | None = None
    blocked_youtube_channel_ids: list[str] = Field(default_factory=list)
    token_expires_at: datetime | None = None

    @field_validator("ai_disclosure_default", mode="before")
    @classmethod
    def _strict_ai_disclosure(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="ai_disclosure_default")


def _serialize_account(row: SocialAccountRow) -> dict[str, object]:
    """Serialize social account metadata — NEVER exposes encrypted or plaintext credentials."""
    return {
        "id": str(row.id),
        "channel_id": str(row.channel_id),
        "platform": row.platform,
        "provider": row.provider,
        "external_account_id": row.external_account_id,
        "display_name": row.display_name,
        "handle": row.handle,
        "oauth_app_key": row.oauth_app_key,
        "status": row.status,
        "ai_disclosure_default": row.ai_disclosure_default,
        "token_expires_at": row.token_expires_at.isoformat() if row.token_expires_at else None,
        "last_checked_at": row.last_checked_at.isoformat() if row.last_checked_at else None,
        "last_error": row.last_error,
        "created_at": row.created_at.isoformat(),
    }


@router.get("")
async def list_accounts(
    _actor: ActorDep,
    sessionmaker: SessionmakerDep,
    channel_id: Annotated[UUID, Query()],
    platform: Annotated[Platform | None, Query()] = None,
) -> list[dict[str, object]]:
    async with UnitOfWork(sessionmaker) as uow:
        rows = await uow.accounts.list_for_channel(channel_id, platform=platform)
    return [_serialize_account(row) for row in rows]


@router.post("/link", status_code=201)
async def link_social_account(
    body: LinkAccountBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.link_social_account(
            actor,
            channel_id=body.channel_id,
            platform=body.platform,
            provider=body.provider,
            external_account_id=body.external_account_id,
            display_name=body.display_name,
            credentials=body.credentials,
            handle=body.handle,
            oauth_app_key=body.oauth_app_key,
            ai_disclosure_default=body.ai_disclosure_default,
            expected_youtube_channel_id=body.expected_youtube_channel_id,
            blocked_youtube_channel_ids=body.blocked_youtube_channel_ids,
            token_expires_at=body.token_expires_at,
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return _serialize_account(row)
