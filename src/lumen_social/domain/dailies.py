from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from lumen_social.domain.publishing import (
    assert_post_type_matches_platform,
    validate_delivery_copy,
)
from lumen_social.domain.types import (
    DailiesDecision,
    DomainError,
    LumenURI,
    Platform,
    PostType,
    assert_clean_public_text,
    validate_strict_bool_field,
)

ALLOWED_DAILIES_TRANSITIONS: dict[DailiesDecision, frozenset[DailiesDecision]] = {
    DailiesDecision.PENDING: frozenset(
        {
            DailiesDecision.APPROVED,
            DailiesDecision.CHANGES_REQUESTED,
            DailiesDecision.RECALLED,
        }
    ),
    DailiesDecision.CHANGES_REQUESTED: frozenset(
        {
            DailiesDecision.PENDING,
            DailiesDecision.RECALLED,
        }
    ),
    DailiesDecision.APPROVED: frozenset({DailiesDecision.RECALLED}),
    DailiesDecision.RECALLED: frozenset({DailiesDecision.PENDING}),
}


class DailiesMediaAsset(BaseModel):
    """Immutable content-addressed deliverable media item shown on a Dailies Card."""

    model_config = ConfigDict(frozen=True)

    slot_role: str = Field(min_length=1)
    uri: LumenURI
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    mime_type: str = Field(min_length=1)


class PlatformPostPreview(BaseModel):
    """Per-platform copy and disclosure preview inside an Episode-Grouped Dailies Card."""

    model_config = ConfigDict(frozen=True)

    platform: Platform
    post_type: PostType
    title: str = ""
    text: str = ""
    tags: tuple[str, ...] = ()
    ai_disclosure: bool = False

    @field_validator("ai_disclosure", mode="before")
    @classmethod
    def _strict_ai_disclosure(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="ai_disclosure")

    @model_validator(mode="after")
    def _validate_target(self) -> PlatformPostPreview:
        assert_post_type_matches_platform(self.platform, self.post_type)
        return self


class DailiesCard(BaseModel):
    """Episode-Grouped Dailies review unit enforcing the 1 Card = 1 Post invariant."""

    model_config = ConfigDict(frozen=True)

    slot_id: UUID
    channel_slug: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    commission_order_id: UUID
    deliverable_version: int = Field(ge=1)
    deliverable_digest_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    episode_title: str = Field(min_length=1)
    episode_caption: str = ""
    scheduled_for: datetime
    assets: tuple[DailiesMediaAsset, ...] = Field(min_length=1)
    platform_targets: tuple[PlatformPostPreview, ...] = Field(min_length=1)
    decision: DailiesDecision = DailiesDecision.PENDING
    reviewer_note: str = ""

    @model_validator(mode="after")
    def _validate_card_structure(self) -> DailiesCard:
        if self.scheduled_for.tzinfo is None or self.scheduled_for.utcoffset() is None:
            raise ValueError("scheduled_for must be timezone-aware")
        seen_platforms: set[Platform] = set()
        for target in self.platform_targets:
            if target.platform in seen_platforms:
                raise ValueError(
                    f"Duplicate platform {target.platform.value!r} in DailiesCard "
                    "(violates 1 Card = 1 Post per platform)"
                )
            seen_platforms.add(target.platform)
        return self


def validate_dailies_card(card: DailiesCard) -> DailiesCard:
    """Validate public text hygiene and platform character limits for an entire Dailies Card."""
    assert_clean_public_text(card.episode_title, field="episode_title")
    if card.episode_caption:
        assert_clean_public_text(card.episode_caption, field="episode_caption")
    for target in card.platform_targets:
        validate_delivery_copy(
            target.platform,
            title=target.title,
            text=target.text,
            tags=target.tags,
        )
    return card


def assert_dailies_decision_transition(
    current: DailiesDecision,
    target: DailiesDecision,
) -> DailiesDecision:
    """Validate legal state transitions on a Dailies review decision."""
    if target not in ALLOWED_DAILIES_TRANSITIONS[current]:
        raise DomainError(
            f"Illegal Dailies decision transition: {current.value!r} -> {target.value!r}"
        )
    return target
