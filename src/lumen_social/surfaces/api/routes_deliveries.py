from __future__ import annotations

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel, ConfigDict, Field, field_validator

from lumen_social.domain.commands import RecallDeliveryCmd, ScheduleDeliveryCmd
from lumen_social.domain.types import (
    Platform,
    PostType,
    PublisherBackend,
    validate_strict_bool_field,
)
from lumen_social.infra.db.models import DeliveryRow
from lumen_social.infra.db.repositories import UnitOfWork
from lumen_social.surfaces.api.deps import (
    ActorDep,
    BusDep,
    SessionmakerDep,
    raise_http_for_error,
)

router = APIRouter(prefix="/api/v1/deliveries", tags=["deliveries"])


class ScheduleDeliveryBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    slot_id: UUID
    social_account_id: UUID
    dailies_review_id: UUID
    platform: Platform
    post_type: PostType
    idempotency_key: str = Field(min_length=1)
    publisher_backend: PublisherBackend | None = None
    title: str = ""
    text: str = ""
    tags: list[str] = Field(default_factory=list)
    media_uris: list[str] = Field(default_factory=list)
    scheduled_for: datetime | None = None
    ai_disclosure: bool = False
    made_for_kids: bool = False

    @field_validator("ai_disclosure", mode="before")
    @classmethod
    def _strict_ai_disclosure(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="ai_disclosure")

    @field_validator("made_for_kids", mode="before")
    @classmethod
    def _strict_made_for_kids(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="made_for_kids")


class AtomicRecallBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str = Field(min_length=1)
    delete_remote: bool = True

    @field_validator("delete_remote", mode="before")
    @classmethod
    def _strict_delete_remote(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="delete_remote")


def _serialize_delivery(row: DeliveryRow) -> dict[str, object]:
    return {
        "id": str(row.id),
        "slot_id": str(row.slot_id),
        "channel_id": str(row.channel_id),
        "social_account_id": str(row.social_account_id),
        "dailies_review_id": str(row.dailies_review_id) if row.dailies_review_id else None,
        "publisher_backend": row.publisher_backend,
        "platform": row.platform,
        "post_type": row.post_type,
        "idempotency_key": row.idempotency_key,
        "state": row.state,
        "scheduled_for": row.scheduled_for.isoformat() if row.scheduled_for else None,
        "remote_post_id": row.remote_post_id,
        "remote_url": row.remote_url,
        "title": row.title,
        "ai_disclosure_sent": row.ai_disclosure_sent,
        "last_error": row.last_error,
    }


@router.get("")
async def list_deliveries(
    _actor: ActorDep,
    sessionmaker: SessionmakerDep,
    slot_id: Annotated[UUID, Query()],
) -> list[dict[str, object]]:
    async with UnitOfWork(sessionmaker) as uow:
        rows = await uow.deliveries.list_for_slot(slot_id)
    return [_serialize_delivery(row) for row in rows]


@router.post("/schedule", status_code=201)
async def schedule_delivery(
    body: ScheduleDeliveryBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        cmd = ScheduleDeliveryCmd(
            slot_id=body.slot_id,
            social_account_id=body.social_account_id,
            platform=body.platform,
            post_type=body.post_type,
            idempotency_key=body.idempotency_key,
            title=body.title,
            text=body.text,
            tags=body.tags,
            media_uris=body.media_uris,
            scheduled_for=body.scheduled_for,
            ai_disclosure=body.ai_disclosure,
            made_for_kids=body.made_for_kids,
        )
        row = await bus.schedule_delivery(
            actor,
            cmd,
            dailies_review_id=body.dailies_review_id,
            publisher_backend=body.publisher_backend,
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return _serialize_delivery(row)


@router.post("/{delivery_id}/atomic-recall")
async def atomic_recall_delivery(
    delivery_id: UUID,
    body: AtomicRecallBody,
    request: Request,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    remote_delete_fn = getattr(request.app.state, "remote_delete_fn", None)
    try:
        delivery, slot = await bus.atomic_recall(
            actor,
            RecallDeliveryCmd(
                delivery_id=delivery_id,
                reason=body.reason,
                delete_remote=body.delete_remote,
            ),
            remote_delete_fn=remote_delete_fn,
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return {
        "delivery": _serialize_delivery(delivery),
        "slot_hold_state": slot.hold_state,
        "slot_scheduled_for": slot.scheduled_for.isoformat(),
    }
