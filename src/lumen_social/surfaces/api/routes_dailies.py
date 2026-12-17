from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict, Field, field_validator

from lumen_social.domain.commands import SubmitDailiesDecisionCmd
from lumen_social.domain.types import DailiesDecision, validate_strict_bool_field
from lumen_social.infra.db.models import DailiesReviewRow
from lumen_social.infra.db.repositories import UnitOfWork
from lumen_social.surfaces.api.deps import (
    ActorDep,
    BusDep,
    SessionmakerDep,
    raise_http_for_error,
)

router = APIRouter(prefix="/api/v1/dailies", tags=["dailies"])


class ApproveDailiesBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: DailiesDecision = DailiesDecision.APPROVED
    note: str = ""
    approve_first_five: bool = False

    @field_validator("approve_first_five", mode="before")
    @classmethod
    def _strict_first_five(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="approve_first_five")


class RequestChangesBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    note: str = Field(min_length=1)


class FirstFiveBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    channel_id: UUID
    approved: bool
    note: str = ""

    @field_validator("approved", mode="before")
    @classmethod
    def _strict_approved(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="approved")


def _serialize_dailies(row: DailiesReviewRow) -> dict[str, object]:
    return {
        "id": str(row.id),
        "slot_id": str(row.slot_id),
        "commission_order_id": str(row.commission_order_id),
        "deliverable_version": row.deliverable_version,
        "deliverable_digest_sha256": row.deliverable_digest_sha256,
        "card": row.card_payload_json,
        "decision": row.decision,
        "reviewer_actor_id": row.reviewer_actor_id,
        "reviewer_note": row.reviewer_note,
        "first_five_approved": row.first_five_approved,
        "decided_at": row.decided_at.isoformat() if row.decided_at else None,
        "created_at": row.created_at.isoformat(),
    }


@router.get("")
async def list_pending_dailies(
    _actor: ActorDep,
    sessionmaker: SessionmakerDep,
) -> list[dict[str, object]]:
    async with UnitOfWork(sessionmaker) as uow:
        rows = await uow.dailies.list_pending()
    return [_serialize_dailies(row) for row in rows]


@router.get("/{dailies_review_id}")
async def get_dailies_review(
    dailies_review_id: UUID,
    _actor: ActorDep,
    sessionmaker: SessionmakerDep,
) -> dict[str, object]:
    async with UnitOfWork(sessionmaker) as uow:
        row = await uow.dailies.get(dailies_review_id)
    if row is None:
        raise_http_for_error(LookupError(f"Unknown dailies review {dailies_review_id}"))
    return _serialize_dailies(row)


@router.post("/{dailies_review_id}/approve")
async def approve_dailies_review(
    dailies_review_id: UUID,
    body: ApproveDailiesBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.approve_dailies(
            actor,
            SubmitDailiesDecisionCmd(
                dailies_review_id=dailies_review_id,
                decision=body.decision,
                note=body.note,
                approve_first_five=body.approve_first_five,
            ),
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return _serialize_dailies(row)


@router.post("/{dailies_review_id}/request-changes")
async def request_dailies_changes(
    dailies_review_id: UUID,
    body: RequestChangesBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        review, slot = await bus.request_dailies_changes(
            actor,
            dailies_review_id=dailies_review_id,
            note=body.note,
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return {
        "review": _serialize_dailies(review),
        "slot_hold_state": slot.hold_state,
        "slot_scheduled_for": slot.scheduled_for.isoformat(),
    }


@router.post("/{dailies_review_id}/first-five")
async def approve_first_five_gate(
    dailies_review_id: UUID,
    body: FirstFiveBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        channel, review = await bus.approve_first_five(
            actor,
            channel_id=body.channel_id,
            dailies_review_id=dailies_review_id,
            approved=body.approved,
            note=body.note,
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return {
        "channel_id": str(channel.id),
        "lifecycle_state": channel.lifecycle_state,
        "published_count": channel.published_count,
        "review": _serialize_dailies(review),
    }
