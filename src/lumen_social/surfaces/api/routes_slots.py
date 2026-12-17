from __future__ import annotations

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query
from pydantic import BaseModel, ConfigDict, Field, field_validator

from lumen_social.domain.commands import CommissionSlotCmd, CreateCycleCmd, CreateSlotCmd
from lumen_social.domain.types import SlotHoldState, validate_strict_bool_field
from lumen_social.infra.db.models import SlotRow
from lumen_social.infra.db.repositories import UnitOfWork
from lumen_social.surfaces.api.deps import (
    ActorDep,
    BusDep,
    SessionmakerDep,
    raise_http_for_error,
)

router = APIRouter(prefix="/api/v1", tags=["slots"])


class T6hSweepBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    now: datetime | None = None


class CommissionSlotBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    recipe_id: UUID | None = None
    idempotency_key: str = Field(min_length=1)
    brief: dict[str, object] = Field(default_factory=dict)
    requires_paid_spend: bool = False

    @field_validator("requires_paid_spend", mode="before")
    @classmethod
    def _strict_paid_spend(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="requires_paid_spend")


def _serialize_slot(row: SlotRow) -> dict[str, object]:
    return {
        "id": str(row.id),
        "channel_id": str(row.channel_id),
        "cycle_id": str(row.cycle_id) if row.cycle_id else None,
        "recipe_id": str(row.recipe_id) if row.recipe_id else None,
        "slot_key": row.slot_key,
        "scheduled_for": row.scheduled_for.isoformat(),
        "hold_state": row.hold_state,
        "target_platforms": list(row.target_platforms),
        "active_commission_id": (
            str(row.active_commission_id) if row.active_commission_id else None
        ),
    }


@router.post("/cycles", status_code=201)
async def create_cycle(
    cmd: CreateCycleCmd,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.create_cycle(actor, cmd)
    except Exception as exc:
        raise_http_for_error(exc)
    return {
        "id": str(row.id),
        "channel_id": str(row.channel_id),
        "cycle_kind": row.cycle_kind,
        "title": row.title,
        "status": row.status,
        "starts_at": row.starts_at.isoformat(),
        "ends_at": row.ends_at.isoformat() if row.ends_at else None,
    }


@router.post("/slots", status_code=201)
async def open_slot(
    cmd: CreateSlotCmd,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.open_slot(actor, cmd)
    except Exception as exc:
        raise_http_for_error(exc)
    return _serialize_slot(row)


@router.get("/slots")
async def list_slots(
    _actor: ActorDep,
    sessionmaker: SessionmakerDep,
    channel_id: Annotated[UUID, Query()],
    hold_state: Annotated[SlotHoldState | None, Query()] = None,
) -> list[dict[str, object]]:
    async with UnitOfWork(sessionmaker) as uow:
        rows = await uow.slots.list_slots(channel_id, hold_state=hold_state)
    return [_serialize_slot(row) for row in rows]


@router.post("/slots/t6h-sweep")
async def run_t6h_sweep(
    actor: ActorDep,
    bus: BusDep,
    body: T6hSweepBody | None = None,
) -> dict[str, object]:
    try:
        released = await bus.run_t6h_sweeper(actor, now=body.now if body else None)
    except Exception as exc:
        raise_http_for_error(exc)
    return {
        "released_count": len(released),
        "released_slots": [_serialize_slot(row) for row in released],
    }


@router.post("/slots/{slot_id}/commission", status_code=201)
async def commission_slot(
    slot_id: UUID,
    body: CommissionSlotBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        order = await bus.commission_slot(
            actor,
            CommissionSlotCmd(
                slot_id=slot_id,
                recipe_id=body.recipe_id,
                idempotency_key=body.idempotency_key,
                brief=body.brief,
                requires_paid_spend=body.requires_paid_spend,
            ),
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return {
        "id": str(order.id),
        "slot_id": str(order.slot_id),
        "channel_id": str(order.channel_id),
        "idempotency_key": order.idempotency_key,
        "status": order.status,
        "brief": order.brief_json,
    }
