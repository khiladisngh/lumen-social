from __future__ import annotations

from typing import Any
from uuid import UUID

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict, Field, field_validator

from lumen_social.domain.channels import ChannelFormatRecipeSpec
from lumen_social.domain.commands import (
    ApproveChannelLaunchCmd,
    CreateBibleVersionCmd,
    CreateChannelCmd,
)
from lumen_social.domain.types import validate_strict_bool_field
from lumen_social.infra.db.models import ChannelRow
from lumen_social.surfaces.api.deps import ActorDep, BusDep, raise_http_for_error

router = APIRouter(prefix="/api/v1/channels", tags=["channels"])


class ApproveLaunchBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    approved: bool
    note: str = ""

    @field_validator("approved", mode="before")
    @classmethod
    def _strict_approved(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="approved")


class RegisterRecipeBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    recipe: ChannelFormatRecipeSpec
    config_json: dict[str, Any] = Field(default_factory=dict)


class PinBibleBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    entity_kind: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    slug: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    display_name: str = Field(min_length=1)
    content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    payload: dict[str, object] = Field(default_factory=dict)


def _serialize_channel(row: ChannelRow) -> dict[str, object]:
    return {
        "id": str(row.id),
        "slug": row.slug,
        "display_name": row.display_name,
        "niche": row.niche,
        "timezone": row.timezone,
        "lifecycle_state": row.lifecycle_state,
        "publisher_backend": row.publisher_backend,
        "published_count": row.published_count,
        "ai_disclosure_default": row.ai_disclosure_default,
        "draft_mode": row.draft_mode,
        "launch_approved_by": row.launch_approved_by,
        "launch_approved_at": (
            row.launch_approved_at.isoformat() if row.launch_approved_at else None
        ),
        "created_at": row.created_at.isoformat(),
    }


@router.get("")
async def list_channels(_actor: ActorDep, bus: BusDep) -> list[dict[str, object]]:
    rows = await bus.list_channels()
    return [_serialize_channel(row) for row in rows]


@router.get("/{channel_id}")
async def get_channel(
    channel_id: UUID,
    _actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    row = await bus.get_channel(channel_id)
    if row is None:
        raise_http_for_error(LookupError(f"Unknown channel {channel_id}"))
    return _serialize_channel(row)


@router.post("", status_code=201)
async def create_channel(
    cmd: CreateChannelCmd,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.create_channel(actor, cmd)
    except Exception as exc:
        raise_http_for_error(exc)
    return _serialize_channel(row)


@router.post("/{channel_id}/submit-launch")
async def submit_channel_launch(
    channel_id: UUID,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.submit_channel_for_launch(actor, channel_id)
    except Exception as exc:
        raise_http_for_error(exc)
    return _serialize_channel(row)


@router.post("/{channel_id}/approve-launch")
async def approve_channel_launch(
    channel_id: UUID,
    body: ApproveLaunchBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.approve_launch(
            actor,
            ApproveChannelLaunchCmd(
                channel_id=channel_id,
                approved=body.approved,
                note=body.note,
            ),
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return _serialize_channel(row)


@router.post("/{channel_id}/recipes", status_code=201)
async def register_format_recipe(
    channel_id: UUID,
    body: RegisterRecipeBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        recipe_row, steps = await bus.register_format_recipe(
            actor,
            channel_id=channel_id,
            recipe=body.recipe,
            config_json=body.config_json,
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return {
        "id": str(recipe_row.id),
        "channel_id": str(recipe_row.channel_id),
        "slug": recipe_row.slug,
        "display_name": recipe_row.display_name,
        "format_kind": recipe_row.format_kind,
        "version_num": recipe_row.version_num,
        "steps": [
            {
                "id": str(s.id),
                "step_key": s.step_key,
                "step_order": s.step_order,
                "studio_slug": s.studio_slug,
                "studio_rev_num": s.studio_rev_num,
                "depends_on": list(s.depends_on),
            }
            for s in steps
        ],
    }


@router.post("/{channel_id}/bible", status_code=201)
async def pin_bible_entity(
    channel_id: UUID,
    body: PinBibleBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        entity, version = await bus.pin_bible_entity(
            actor,
            CreateBibleVersionCmd(
                channel_id=channel_id,
                entity_kind=body.entity_kind,
                slug=body.slug,
                display_name=body.display_name,
                content_sha256=body.content_sha256,
                payload=body.payload,
            ),
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return {
        "entity_id": str(entity.id),
        "channel_id": str(entity.channel_id),
        "entity_kind": entity.entity_kind,
        "slug": entity.slug,
        "version_id": str(version.id),
        "version_num": version.version_num,
        "uri": version.uri,
        "content_sha256": version.content_sha256,
    }
