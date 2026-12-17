from __future__ import annotations

import re
from enum import StrEnum

from pydantic import BaseModel, ConfigDict


class DomainError(Exception):
    """Base class for pure functional-core domain violations."""


class GateRejectedError(DomainError):
    """Raised when a human gate, policy check, attribution gate, or guardrail fails closed."""


class PersonalAccountBlockedError(GateRejectedError):
    """Raised when a personal YouTube account is targeted for link or publish."""


class TextLimitError(DomainError):
    """Raised when title or body exceeds platform character limits (never truncated)."""


class DeleteFailedError(DomainError):
    """Raised when a remote delete fails (never silently marked recalled or cancelled)."""


class QuotaExceededError(DomainError):
    """Raised when a Pacific Time daily API quota cap would be exceeded."""


class SlotTransitionError(DomainError):
    """Raised on illegal slot hold-state transition or T-6h shield violation."""


class ChannelLifecycleError(DomainError):
    """Raised on illegal channel lifecycle transition."""


class ChannelLifecycleState(StrEnum):
    INCUBATING = "incubating"
    LAUNCH_PENDING_APPROVAL = "launch_pending_approval"
    FIRST_FIVE_GATED = "first_five_gated"
    ACTIVE = "active"
    PAUSED = "paused"
    SUNSET_RECOMMENDED = "sunset_recommended"
    ARCHIVED = "archived"


class CycleKind(StrEnum):
    SLATE = "slate"
    SEASON = "season"
    ARC = "arc"
    STANDALONE = "standalone"


class SlotHoldState(StrEnum):
    OPEN = "open"
    COMMISSIONED = "commissioned"
    REWORKING = "reworking"
    LOCKED = "locked"
    BOOKED = "booked"
    RELEASED = "released"


class DailiesDecision(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    CHANGES_REQUESTED = "changes_requested"
    RECALLED = "recalled"


class PublisherBackend(StrEnum):
    POSTSYNCER = "postsyncer"
    DIRECT = "direct"


class Provider(StrEnum):
    GOOGLE = "google"
    META = "meta"
    THREADS = "threads"
    POSTSYNCER = "postsyncer"


class Platform(StrEnum):
    YOUTUBE = "youtube"
    FACEBOOK = "facebook"
    INSTAGRAM = "instagram"
    THREADS = "threads"


class PostType(StrEnum):
    YOUTUBE_SHORT = "youtube_short"
    YOUTUBE_VIDEO = "youtube_video"
    FACEBOOK_REEL = "facebook_reel"
    FACEBOOK_FEED = "facebook_feed"
    FACEBOOK_STORY = "facebook_story"
    INSTAGRAM_REEL = "instagram_reel"
    INSTAGRAM_IMAGE = "instagram_image"
    INSTAGRAM_CAROUSEL = "instagram_carousel"
    INSTAGRAM_STORY = "instagram_story"
    THREADS_TEXT = "threads_text"
    THREADS_IMAGE = "threads_image"
    THREADS_CAROUSEL = "threads_carousel"
    THREADS_VIDEO = "threads_video"


class DeliveryState(StrEnum):
    QUEUED = "queued"
    UPLOADING = "uploading"
    STAGED = "staged"
    SCHEDULED = "scheduled"
    PUBLISHING = "publishing"
    PUBLISHED = "published"
    MISSED_NEEDS_USER = "missed_needs_user"
    FAILED = "failed"
    RECALLED = "recalled"
    CANCELLED = "cancelled"
    DELETING = "deleting"
    DELETE_FAILED = "delete_failed"


class AccountStatus(StrEnum):
    CONNECTED = "connected"
    NEEDS_REAUTH = "needs_reauth"
    DISABLED = "disabled"


class HumanGateScope(StrEnum):
    APPROVE_LAUNCH = "human:approve_launch"
    APPROVE_FIRST_FIVE = "human:approve_first_five"
    APPROVE_DAILIES = "human:approve_dailies"
    PUBLIC_REPLY = "human:public_reply"


class ActorKind(StrEnum):
    HUMAN = "human"
    AGENT = "agent"
    WORKER = "worker"
    SYSTEM = "system"
    INTEGRATION = "integration"


class CommissionOrderStatus(StrEnum):
    SUBMITTED = "submitted"
    IN_PRODUCTION = "in_production"
    DELIVERED = "delivered"
    REWORK_REQUESTED = "rework_requested"
    FAILED = "failed"
    CANCELLED = "cancelled"


class CommentReplyStatus(StrEnum):
    OPEN = "open"
    DRAFTED = "drafted"
    PENDING_HUMAN_APPROVAL = "pending_human_approval"
    REPLIED = "replied"
    IGNORED = "ignored"


def require_strict_bool(value: object, *, field: str) -> bool:
    """Enforce exact Python bool type; rejects strings like 'false' and ints like 1."""
    if not isinstance(value, bool):
        raise TypeError(
            f"Field {field!r} requires strict bool, got {type(value).__name__}: {value!r}"
        )
    return value


def validate_strict_bool_field(value: object, *, field: str) -> bool:
    """Strict bool validator for Pydantic models (surfaces clean ValidationError / HTTP 422)."""
    try:
        return require_strict_bool(value, field=field)
    except TypeError as exc:
        raise ValueError(str(exc)) from exc


AI_ATTRIBUTION_RE = re.compile(
    r"\b("
    r"ai[\s\-_]*generated|generated\s+by\s+ai|made\s+with\s+ai|"
    r"gemini|claude|chatgpt|openai|anthropic|elevenlabs|midjourney|"
    r"google\s+flow|veo(?:\s+\d+)?|sora|runway\s+gen"
    r")\b",
    re.IGNORECASE,
)


def assert_clean_public_text(text: str, *, field: str = "public_text") -> str:
    """Fail closed if public copy, title, caption, or reply contains AI/tool attribution."""
    match = AI_ATTRIBUTION_RE.search(text)
    if match is not None:
        raise GateRejectedError(
            f"Disallowed AI/tool attribution detected in {field!r}: {match.group(0)!r}"
        )
    return text


_STRUCTURED_LUMEN_URI_RE = re.compile(
    r"^lumen://(?P<namespace>bible|studio)"
    r"/(?P<owner>[a-z0-9][a-z0-9_-]*)"
    r"/(?P<kind>[a-z0-9][a-z0-9_-]*)"
    r"/(?P<slug>[a-z0-9][a-z0-9_-]*)"
    r"@(?P<selector>[a-z0-9][a-z0-9_.-]*)$"
)

_CAS_LUMEN_URI_RE = re.compile(r"^lumen://cas/(?:(?P<algorithm>sha256)/)?(?P<digest>[0-9a-f]{64})$")


class LumenURI(BaseModel):
    """Canonical vendor-neutral and path-neutral URI for Creative Bibles, Studio refs, and CAS."""

    model_config = ConfigDict(frozen=True)

    raw: str
    namespace: str
    owner: str
    kind: str
    slug: str
    selector: str
    digest: str | None = None

    @classmethod
    def parse(cls, raw: str) -> LumenURI:
        cleaned = raw.strip()
        if ".." in cleaned:
            raise ValueError(f"Path traversal forbidden in LumenURI: {raw!r}")

        cas_match = _CAS_LUMEN_URI_RE.fullmatch(cleaned)
        if cas_match is not None:
            digest = cas_match.group("digest")
            algorithm = cas_match.group("algorithm") or "sha256"
            return cls(
                raw=cleaned,
                namespace="cas",
                owner=algorithm,
                kind="blob",
                slug=digest,
                selector=algorithm,
                digest=digest,
            )

        structured = _STRUCTURED_LUMEN_URI_RE.fullmatch(cleaned)
        if structured is not None:
            selector = structured.group("selector")
            if ".." in selector:
                raise ValueError(f"Path traversal forbidden in LumenURI selector: {raw!r}")
            return cls(
                raw=cleaned,
                namespace=structured.group("namespace"),
                owner=structured.group("owner"),
                kind=structured.group("kind"),
                slug=structured.group("slug"),
                selector=selector,
                digest=None,
            )

        raise ValueError(
            f"Invalid LumenURI {raw!r}; expected lumen://(bible|studio)/owner/kind/slug@selector "
            "or lumen://cas/sha256/<64-hex>"
        )
