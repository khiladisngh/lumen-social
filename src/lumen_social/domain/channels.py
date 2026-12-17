from __future__ import annotations

from collections.abc import Sequence
from graphlib import CycleError, TopologicalSorter

from pydantic import BaseModel, ConfigDict, Field, field_validator

from lumen_social.domain.types import (
    ChannelLifecycleError,
    ChannelLifecycleState,
    GateRejectedError,
    LumenURI,
    PublisherBackend,
    require_strict_bool,
    validate_strict_bool_field,
)

FIRST_FIVE_PUBLISH_THRESHOLD = 5

ALLOWED_CHANNEL_TRANSITIONS: dict[ChannelLifecycleState, frozenset[ChannelLifecycleState]] = {
    ChannelLifecycleState.INCUBATING: frozenset(
        {
            ChannelLifecycleState.LAUNCH_PENDING_APPROVAL,
            ChannelLifecycleState.ARCHIVED,
        }
    ),
    ChannelLifecycleState.LAUNCH_PENDING_APPROVAL: frozenset(
        {
            ChannelLifecycleState.FIRST_FIVE_GATED,
            ChannelLifecycleState.INCUBATING,
            ChannelLifecycleState.ARCHIVED,
        }
    ),
    ChannelLifecycleState.FIRST_FIVE_GATED: frozenset(
        {
            ChannelLifecycleState.ACTIVE,
            ChannelLifecycleState.PAUSED,
            ChannelLifecycleState.SUNSET_RECOMMENDED,
            ChannelLifecycleState.ARCHIVED,
        }
    ),
    ChannelLifecycleState.ACTIVE: frozenset(
        {
            ChannelLifecycleState.PAUSED,
            ChannelLifecycleState.SUNSET_RECOMMENDED,
            ChannelLifecycleState.ARCHIVED,
        }
    ),
    ChannelLifecycleState.PAUSED: frozenset(
        {
            ChannelLifecycleState.FIRST_FIVE_GATED,
            ChannelLifecycleState.ACTIVE,
            ChannelLifecycleState.SUNSET_RECOMMENDED,
            ChannelLifecycleState.ARCHIVED,
        }
    ),
    ChannelLifecycleState.SUNSET_RECOMMENDED: frozenset(
        {
            ChannelLifecycleState.ACTIVE,
            ChannelLifecycleState.PAUSED,
            ChannelLifecycleState.ARCHIVED,
        }
    ),
    ChannelLifecycleState.ARCHIVED: frozenset(),
}

_PUBLISHABLE_CHANNEL_STATES: frozenset[ChannelLifecycleState] = frozenset(
    {
        ChannelLifecycleState.FIRST_FIVE_GATED,
        ChannelLifecycleState.ACTIVE,
        ChannelLifecycleState.SUNSET_RECOMMENDED,
    }
)


class ChannelSpec(BaseModel):
    """Canonical channel identity and operating policy specification."""

    model_config = ConfigDict(frozen=True)

    slug: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    display_name: str = Field(min_length=1)
    niche: str = ""
    timezone: str = Field(default="Asia/Kolkata", min_length=1)
    publisher_backend: PublisherBackend = PublisherBackend.POSTSYNCER
    lifecycle_state: ChannelLifecycleState = ChannelLifecycleState.INCUBATING
    published_count: int = Field(default=0, ge=0)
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


class ChannelRecipeStepSpec(BaseModel):
    """One production step inside a channel's format recipe targeting a Studio workflow."""

    model_config = ConfigDict(frozen=True)

    step_key: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    studio_slug: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    studio_rev_num: int | None = Field(default=None, ge=1)
    depends_on: list[str] = Field(default_factory=list)
    overrides: dict[str, object] = Field(default_factory=dict)


class ChannelFormatRecipeSpec(BaseModel):
    """Versioned format recipe binding a channel format to one or more Studio steps."""

    model_config = ConfigDict(frozen=True)

    slug: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    display_name: str = Field(min_length=1)
    format_kind: str = Field(min_length=1)
    version_num: int = Field(default=1, ge=1)
    steps: list[ChannelRecipeStepSpec] = Field(min_length=1)


class BibleEntitySpec(BaseModel):
    """Private Creative Bible entity owned by a single channel."""

    model_config = ConfigDict(frozen=True)

    entity_kind: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    slug: str = Field(min_length=1, pattern=r"^[a-z0-9][a-z0-9_-]*$")
    display_name: str = Field(min_length=1)


class BibleVersionSpec(BaseModel):
    """Immutable Creative Bible version addressed by a lumen://bible/... URI."""

    model_config = ConfigDict(frozen=True)

    version_num: int = Field(ge=1)
    uri: LumenURI
    content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    payload: dict[str, object] = Field(default_factory=dict)

    @field_validator("uri")
    @classmethod
    def _require_bible_namespace(cls, value: LumenURI) -> LumenURI:
        if value.namespace != "bible":
            raise ValueError(f"BibleVersionSpec requires lumen://bible/... URI, got {value.raw!r}")
        return value


def validate_format_recipe_steps(
    steps: Sequence[ChannelRecipeStepSpec],
) -> list[ChannelRecipeStepSpec]:
    """Validate step uniqueness and DAG acyclicity for a channel format recipe."""
    if not steps:
        raise ValueError("Channel format recipe must contain at least one step")

    by_key: dict[str, ChannelRecipeStepSpec] = {}
    for step in steps:
        if step.step_key in by_key:
            raise ValueError(f"Duplicate recipe step_key: {step.step_key!r}")
        by_key[step.step_key] = step

    sorter: TopologicalSorter[str] = TopologicalSorter()
    for step in steps:
        for dep in step.depends_on:
            if dep == step.step_key:
                raise ValueError(f"Cycle detected: step {step.step_key!r} depends on itself")
            if dep not in by_key:
                raise ValueError(f"Step {step.step_key!r} references unknown dependency {dep!r}")
        sorter.add(step.step_key, *step.depends_on)

    try:
        ordered_keys = list(sorter.static_order())
    except CycleError as exc:
        raise ValueError(f"Cycle detected in channel format recipe: {exc}") from exc

    return [by_key[key] for key in ordered_keys]


def assert_channel_transition(
    current: ChannelLifecycleState,
    target: ChannelLifecycleState,
) -> ChannelLifecycleState:
    """Validate that a channel lifecycle state transition is legal."""
    if target not in ALLOWED_CHANNEL_TRANSITIONS[current]:
        raise ChannelLifecycleError(
            f"Illegal channel lifecycle transition: {current.value!r} -> {target.value!r}"
        )
    return target


def requires_first_five_human_gate(
    lifecycle_state: ChannelLifecycleState,
    published_count: int,
) -> bool:
    """Return True when a channel publish still requires explicit first-five human approval."""
    if isinstance(published_count, bool) or published_count < 0:
        raise ValueError("published_count must be a non-negative int")
    return (
        lifecycle_state == ChannelLifecycleState.FIRST_FIVE_GATED
        or published_count < FIRST_FIVE_PUBLISH_THRESHOLD
    )


def assert_channel_can_publish(
    lifecycle_state: ChannelLifecycleState,
    *,
    published_count: int,
    has_first_five_approval: bool,
) -> None:
    """Fail closed if a channel is not publishable or lacks first-five human approval."""
    approved = require_strict_bool(has_first_five_approval, field="has_first_five_approval")
    if lifecycle_state not in _PUBLISHABLE_CHANNEL_STATES:
        raise GateRejectedError(
            f"Channel in lifecycle state {lifecycle_state.value!r} cannot publish"
        )
    if requires_first_five_human_gate(lifecycle_state, published_count) and not approved:
        raise GateRejectedError(
            "Channel requires explicit first-five human approval "
            f"(published_count={published_count})"
        )


def next_lifecycle_after_publish(
    current: ChannelLifecycleState,
    new_published_count: int,
) -> ChannelLifecycleState:
    """Graduate a FIRST_FIVE_GATED channel to ACTIVE once five publishes have succeeded."""
    if isinstance(new_published_count, bool) or new_published_count < 0:
        raise ValueError("new_published_count must be a non-negative int")
    if (
        current == ChannelLifecycleState.FIRST_FIVE_GATED
        and new_published_count >= FIRST_FIVE_PUBLISH_THRESHOLD
    ):
        return ChannelLifecycleState.ACTIVE
    return current
