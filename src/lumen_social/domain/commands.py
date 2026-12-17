from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from lumen_social.domain.publishing import (
    assert_post_type_matches_platform,
    validate_delivery_copy,
)
from lumen_social.domain.types import (
    ActorKind,
    CycleKind,
    DailiesDecision,
    GateRejectedError,
    HumanGateScope,
    LumenURI,
    Platform,
    PostType,
    PublisherBackend,
    assert_clean_public_text,
    validate_strict_bool_field,
)


class VerifiedActor(BaseModel):
    """Authenticated caller identity decoded from server-signed JWT."""

    model_config = ConfigDict(frozen=True)

    actor_id: str = Field(min_length=1)
    actor_kind: ActorKind
    scopes: frozenset[str] = Field(default_factory=frozenset)

    def has_human_scope(self, scope: HumanGateScope) -> bool:
        return self.actor_kind == ActorKind.HUMAN and scope.value in self.scopes


def assert_human_gate(actor: VerifiedActor, scope: HumanGateScope) -> None:
    """Fail closed unless the caller is an authenticated HUMAN holding the required gate scope."""
    if not actor.has_human_scope(scope):
        raise GateRejectedError(
            f"Actor {actor.actor_id!r} ({actor.actor_kind.value}) lacks required "
            f"human gate scope {scope.value!r}"
        )


class DomainEventEnvelope(BaseModel):
    """Immutable audit + transactional outbox event written atomically with domain mutations."""

    model_config = ConfigDict(frozen=True)

    correlation_id: str = Field(min_length=1)
    actor_kind: ActorKind
    actor_id: str = Field(min_length=1)
    event_type: str = Field(min_length=1)
    entity_type: str = Field(min_length=1)
    entity_id: UUID
    payload: dict[str, object] = Field(default_factory=dict)


class CreateChannelCmd(BaseModel):
    model_config = ConfigDict(frozen=True)

    slug: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    display_name: str = Field(min_length=1)
    niche: str = ""
    timezone: str = Field(default="Asia/Kolkata", min_length=1)
    publisher_backend: PublisherBackend = PublisherBackend.POSTSYNCER
    ai_disclosure_default: bool = False
    draft_mode: bool = True

    @field_validator("ai_disclosure_default", mode="before")
    @classmethod
    def _strict_ai_disclosure(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="ai_disclosure_default")

    @field_validator("draft_mode", mode="before")
    @classmethod
    def _strict_draft_mode(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="draft_mode")


class ApproveChannelLaunchCmd(BaseModel):
    model_config = ConfigDict(frozen=True)

    channel_id: UUID
    approved: bool
    note: str = ""

    @field_validator("approved", mode="before")
    @classmethod
    def _strict_approved(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="approved")


class CreateBibleVersionCmd(BaseModel):
    model_config = ConfigDict(frozen=True)

    channel_id: UUID
    entity_kind: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    slug: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    display_name: str = Field(min_length=1)
    content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    payload: dict[str, object] = Field(default_factory=dict)


class CreateCycleCmd(BaseModel):
    model_config = ConfigDict(frozen=True)

    channel_id: UUID
    cycle_kind: CycleKind
    title: str = Field(min_length=1)
    starts_at: datetime
    ends_at: datetime | None = None

    @model_validator(mode="after")
    def _validate_dates(self) -> CreateCycleCmd:
        if self.starts_at.tzinfo is None or self.starts_at.utcoffset() is None:
            raise ValueError("starts_at must be timezone-aware")
        if self.ends_at is not None:
            if self.ends_at.tzinfo is None or self.ends_at.utcoffset() is None:
                raise ValueError("ends_at must be timezone-aware")
            if self.ends_at <= self.starts_at:
                raise ValueError("ends_at must be strictly after starts_at")
        return self


class CreateSlotCmd(BaseModel):
    model_config = ConfigDict(frozen=True)

    channel_id: UUID
    cycle_id: UUID | None = None
    recipe_id: UUID | None = None
    slot_key: str = Field(min_length=1)
    scheduled_for: datetime
    target_platforms: list[Platform] = Field(min_length=1)

    @model_validator(mode="after")
    def _validate_slot(self) -> CreateSlotCmd:
        if self.scheduled_for.tzinfo is None or self.scheduled_for.utcoffset() is None:
            raise ValueError("scheduled_for must be timezone-aware")
        if len(set(self.target_platforms)) != len(self.target_platforms):
            raise ValueError("target_platforms must not contain duplicates")
        return self


class CommissionSlotCmd(BaseModel):
    model_config = ConfigDict(frozen=True)

    slot_id: UUID
    recipe_id: UUID | None = None
    idempotency_key: str = Field(min_length=1)
    brief: dict[str, object] = Field(default_factory=dict)
    requires_paid_spend: bool = False

    @field_validator("requires_paid_spend", mode="before")
    @classmethod
    def _strict_paid_spend(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="requires_paid_spend")


class SubmitDailiesDecisionCmd(BaseModel):
    model_config = ConfigDict(frozen=True)

    dailies_review_id: UUID
    decision: DailiesDecision
    note: str = ""
    approve_first_five: bool = False

    @field_validator("approve_first_five", mode="before")
    @classmethod
    def _strict_first_five(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="approve_first_five")


class ScheduleDeliveryCmd(BaseModel):
    model_config = ConfigDict(frozen=True)

    slot_id: UUID
    social_account_id: UUID
    platform: Platform
    post_type: PostType
    idempotency_key: str = Field(min_length=1)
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

    @model_validator(mode="after")
    def _validate_delivery(self) -> ScheduleDeliveryCmd:
        assert_post_type_matches_platform(self.platform, self.post_type)
        validate_delivery_copy(
            self.platform,
            title=self.title,
            text=self.text,
            tags=self.tags,
        )
        for uri in self.media_uris:
            LumenURI.parse(uri)
        if self.scheduled_for is not None and (
            self.scheduled_for.tzinfo is None or self.scheduled_for.utcoffset() is None
        ):
            raise ValueError("scheduled_for must be timezone-aware")
        return self


class RecallDeliveryCmd(BaseModel):
    model_config = ConfigDict(frozen=True)

    delivery_id: UUID
    reason: str = Field(min_length=1)
    delete_remote: bool = True

    @field_validator("delete_remote", mode="before")
    @classmethod
    def _strict_delete_remote(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="delete_remote")


class ApprovePublicReplyCmd(BaseModel):
    model_config = ConfigDict(frozen=True)

    comment_thread_id: UUID
    reply_text: str = Field(min_length=1)
    approved: bool

    @field_validator("approved", mode="before")
    @classmethod
    def _strict_approved(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="approved")

    @model_validator(mode="after")
    def _validate_reply_copy(self) -> ApprovePublicReplyCmd:
        assert_clean_public_text(self.reply_text, field="reply_text")
        return self
