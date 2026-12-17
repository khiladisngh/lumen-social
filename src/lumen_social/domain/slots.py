from __future__ import annotations

from datetime import datetime, timedelta
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from lumen_social.domain.types import (
    CycleKind,
    Platform,
    SlotHoldState,
    SlotTransitionError,
)

T6H_RELEASE_CUTOFF_HOURS = 6
T6H_RELEASE_CUTOFF = timedelta(hours=T6H_RELEASE_CUTOFF_HOURS)

HOLD_STATES_SHIELDED_FROM_T6H: frozenset[SlotHoldState] = frozenset(
    {
        SlotHoldState.COMMISSIONED,
        SlotHoldState.REWORKING,
        SlotHoldState.LOCKED,
        SlotHoldState.BOOKED,
    }
)

ALLOWED_SLOT_TRANSITIONS: dict[SlotHoldState, frozenset[SlotHoldState]] = {
    SlotHoldState.OPEN: frozenset({SlotHoldState.COMMISSIONED, SlotHoldState.RELEASED}),
    SlotHoldState.COMMISSIONED: frozenset(
        {SlotHoldState.REWORKING, SlotHoldState.LOCKED, SlotHoldState.OPEN}
    ),
    SlotHoldState.REWORKING: frozenset(
        {SlotHoldState.LOCKED, SlotHoldState.COMMISSIONED, SlotHoldState.OPEN}
    ),
    SlotHoldState.LOCKED: frozenset(
        {SlotHoldState.BOOKED, SlotHoldState.REWORKING, SlotHoldState.OPEN}
    ),
    SlotHoldState.BOOKED: frozenset(
        {SlotHoldState.LOCKED, SlotHoldState.REWORKING, SlotHoldState.OPEN}
    ),
    SlotHoldState.RELEASED: frozenset({SlotHoldState.OPEN}),
}


def _require_tz_aware(dt: datetime, *, field: str) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"Field {field!r} must be timezone-aware")
    return dt


class CycleSpec(BaseModel):
    """Editorial programming cycle (weekly slate, season, story arc, or standalone)."""

    model_config = ConfigDict(frozen=True)

    channel_id: UUID
    cycle_kind: CycleKind
    title: str = Field(min_length=1)
    starts_at: datetime
    ends_at: datetime | None = None

    @model_validator(mode="after")
    def _validate_bounds(self) -> CycleSpec:
        _require_tz_aware(self.starts_at, field="starts_at")
        if self.ends_at is not None:
            _require_tz_aware(self.ends_at, field="ends_at")
            if self.ends_at <= self.starts_at:
                raise ValueError("ends_at must be strictly after starts_at")
        return self


class SlotSpec(BaseModel):
    """Scheduled recurring publishing slot subject to T-6h release shielding."""

    model_config = ConfigDict(frozen=True)

    channel_id: UUID
    cycle_id: UUID | None = None
    slot_key: str = Field(min_length=1)
    scheduled_for: datetime
    hold_state: SlotHoldState = SlotHoldState.OPEN
    target_platforms: tuple[Platform, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_slot(self) -> SlotSpec:
        _require_tz_aware(self.scheduled_for, field="scheduled_for")
        if len(set(self.target_platforms)) != len(self.target_platforms):
            raise ValueError("target_platforms must not contain duplicates")
        return self


def assert_slot_transition(current: SlotHoldState, target: SlotHoldState) -> SlotHoldState:
    """Enforce legal slot hold-state transitions."""
    if target not in ALLOWED_SLOT_TRANSITIONS[current]:
        raise SlotTransitionError(f"Illegal slot transition: {current.value!r} -> {target.value!r}")
    return target


def is_within_t6h_window(
    scheduled_for: datetime,
    *,
    now: datetime,
    cutoff: timedelta = T6H_RELEASE_CUTOFF,
) -> bool:
    """Return True if scheduled_for is at or within the T-6h cutoff from now."""
    sched = _require_tz_aware(scheduled_for, field="scheduled_for")
    current = _require_tz_aware(now, field="now")
    return (sched - current) <= cutoff


def can_auto_release_slot(
    hold_state: SlotHoldState,
    scheduled_for: datetime,
    *,
    now: datetime,
    cutoff: timedelta = T6H_RELEASE_CUTOFF,
) -> bool:
    """Return True only for unshielded OPEN slots inside the T-6h release window."""
    _require_tz_aware(scheduled_for, field="scheduled_for")
    _require_tz_aware(now, field="now")
    if hold_state in HOLD_STATES_SHIELDED_FROM_T6H:
        return False
    if hold_state != SlotHoldState.OPEN:
        return False
    return is_within_t6h_window(scheduled_for, now=now, cutoff=cutoff)


def assert_slot_can_auto_release(
    hold_state: SlotHoldState,
    scheduled_for: datetime,
    *,
    now: datetime,
    cutoff: timedelta = T6H_RELEASE_CUTOFF,
) -> None:
    """Fail closed if a T-6h sweep attempts to release a shielded or out-of-window slot."""
    _require_tz_aware(scheduled_for, field="scheduled_for")
    _require_tz_aware(now, field="now")
    if hold_state in HOLD_STATES_SHIELDED_FROM_T6H:
        raise SlotTransitionError(
            f"Slot in hold state {hold_state.value!r} is shielded from T-6h auto-release"
        )
    if hold_state != SlotHoldState.OPEN:
        raise SlotTransitionError(f"Only OPEN slots can be auto-released, got {hold_state.value!r}")
    if not is_within_t6h_window(scheduled_for, now=now, cutoff=cutoff):
        raise SlotTransitionError("Slot is outside the T-6h auto-release window")
