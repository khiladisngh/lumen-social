from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import date, datetime
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict

from lumen_social.domain.types import (
    DeleteFailedError,
    DeliveryState,
    PersonalAccountBlockedError,
    Platform,
    PostType,
    QuotaExceededError,
    TextLimitError,
    assert_clean_public_text,
    require_strict_bool,
)

PT_TZ = ZoneInfo("America/Los_Angeles")

YOUTUBE_UPLOAD_DAILY_CAP = 100
YOUTUBE_UNIT_DAILY_CAP = 10000
INSTAGRAM_PUBLISH_DAILY_CAP = 50
THREADS_PUBLISH_DAILY_CAP = 250

PACIFIC_DAILY_QUOTA_CAPS: dict[str, int] = {
    "yt_uploads": YOUTUBE_UPLOAD_DAILY_CAP,
    "yt_units": YOUTUBE_UNIT_DAILY_CAP,
    "ig_publish": INSTAGRAM_PUBLISH_DAILY_CAP,
    "threads_publish": THREADS_PUBLISH_DAILY_CAP,
}

BLOCKED_YT_TITLES: frozenset[str] = frozenset({"Gishant Singh"})

PLATFORM_TITLE_LIMITS: dict[Platform, int] = {
    Platform.YOUTUBE: 100,
    Platform.FACEBOOK: 255,
}

PLATFORM_TEXT_LIMITS: dict[Platform, int] = {
    Platform.YOUTUBE: 5000,
    Platform.FACEBOOK: 63206,
    Platform.INSTAGRAM: 2200,
    Platform.THREADS: 500,
}

PLATFORM_POST_TYPES: dict[Platform, frozenset[PostType]] = {
    Platform.YOUTUBE: frozenset({PostType.YOUTUBE_SHORT, PostType.YOUTUBE_VIDEO}),
    Platform.FACEBOOK: frozenset(
        {PostType.FACEBOOK_REEL, PostType.FACEBOOK_FEED, PostType.FACEBOOK_STORY}
    ),
    Platform.INSTAGRAM: frozenset(
        {
            PostType.INSTAGRAM_REEL,
            PostType.INSTAGRAM_IMAGE,
            PostType.INSTAGRAM_CAROUSEL,
            PostType.INSTAGRAM_STORY,
        }
    ),
    Platform.THREADS: frozenset(
        {
            PostType.THREADS_TEXT,
            PostType.THREADS_IMAGE,
            PostType.THREADS_CAROUSEL,
            PostType.THREADS_VIDEO,
        }
    ),
}

INACTIVE_DELIVERY_STATES: frozenset[DeliveryState] = frozenset(
    {DeliveryState.RECALLED, DeliveryState.CANCELLED}
)


def _normalize_yt_title(raw: str) -> str:
    return " ".join(raw.strip().casefold().split())


def _compact_yt_handle(raw: str) -> str:
    return "".join(ch for ch in raw.strip().lstrip("@").casefold() if ch.isalnum())


def assert_safe_youtube_target(
    channel_title: str,
    channel_id: str = "",
    *,
    handle: str = "",
    expected_channel_id: str | None = None,
    extra_blocked_titles: Iterable[str] = (),
    blocked_channel_ids: Iterable[str] = (),
) -> None:
    """Hard-block personal YouTube targets and unexpected channel IDs on link or publish."""
    blocked_titles_norm = {
        _normalize_yt_title(item)
        for item in (*BLOCKED_YT_TITLES, *extra_blocked_titles)
        if item.strip()
    }
    blocked_handles_compact = {
        _compact_yt_handle(item)
        for item in (*BLOCKED_YT_TITLES, *extra_blocked_titles)
        if item.strip()
    }

    norm_title = _normalize_yt_title(channel_title)
    if norm_title in blocked_titles_norm:
        raise PersonalAccountBlockedError(
            f"Refused blocked personal YouTube target {channel_title.strip()!r}"
        )

    compact_handle = _compact_yt_handle(handle)
    if compact_handle and compact_handle in blocked_handles_compact:
        raise PersonalAccountBlockedError(
            f"Refused blocked personal YouTube handle {handle.strip()!r}"
        )

    cleaned_id = channel_id.strip()
    blocked_ids = {item.strip() for item in blocked_channel_ids if item.strip()}
    if cleaned_id and cleaned_id in blocked_ids:
        raise PersonalAccountBlockedError(f"Refused blocked YouTube channel ID {cleaned_id!r}")

    if expected_channel_id is not None:
        expected = expected_channel_id.strip()
        if expected and cleaned_id != expected:
            raise PersonalAccountBlockedError(
                f"Expected YouTube channel {expected!r}, got {cleaned_id!r}"
            )


def validate_text_limits(
    platform: Platform,
    *,
    title: str = "",
    text: str = "",
) -> None:
    """Refuse oversized title or text explicitly; never truncate silently."""
    title_limit = PLATFORM_TITLE_LIMITS.get(platform)
    if title_limit is not None and len(title) > title_limit:
        raise TextLimitError(
            f"{platform.value} title exceeds {title_limit} characters ({len(title)})."
        )
    text_limit = PLATFORM_TEXT_LIMITS.get(platform)
    if text_limit is not None and len(text) > text_limit:
        raise TextLimitError(
            f"{platform.value} text/description exceeds {text_limit} characters ({len(text)})."
        )


def assert_post_type_matches_platform(platform: Platform, post_type: PostType) -> None:
    """Ensure a PostType belongs to the target Platform."""
    if post_type not in PLATFORM_POST_TYPES[platform]:
        raise ValueError(
            f"PostType {post_type.value!r} is not valid for platform {platform.value!r}"
        )


def validate_delivery_copy(
    platform: Platform,
    *,
    title: str = "",
    text: str = "",
    tags: Sequence[str] = (),
) -> None:
    """Enforce zero AI attribution and exact platform character limits."""
    if title:
        assert_clean_public_text(title, field="title")
    if text:
        assert_clean_public_text(text, field="text")
    for idx, tag in enumerate(tags):
        assert_clean_public_text(tag, field=f"tags[{idx}]")
    validate_text_limits(platform, title=title, text=text)


def is_active_delivery_state(state: DeliveryState) -> bool:
    """Return True if a delivery occupies the active (slot_id, platform) uniqueness lock."""
    return state not in INACTIVE_DELIVERY_STATES


def assert_remote_delete_succeeded(
    deleted: bool,
    *,
    platform: Platform,
    remote_post_id: str,
    detail: str = "",
) -> None:
    """Raise DeleteFailedError when remote deletion fails so deliveries never silently cancel."""
    ok = require_strict_bool(deleted, field="deleted")
    if not ok:
        suffix = f": {detail}" if detail else ""
        raise DeleteFailedError(
            f"Remote delete failed for {platform.value} post {remote_post_id!r}{suffix}"
        )


def current_pt_date(now: datetime) -> date:
    """Convert a timezone-aware UTC/local timestamp into its America/Los_Angeles calendar date."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware for Pacific Time quota computation")
    return now.astimezone(PT_TZ).date()


def current_pt_date_str(now: datetime) -> str:
    """Return ISO YYYY-MM-DD Pacific Time bucket date string."""
    return current_pt_date(now).isoformat()


class QuotaCheckResult(BaseModel):
    """Pure result of evaluating a Pacific Time daily API quota bucket."""

    model_config = ConfigDict(frozen=True)

    bucket_name: str
    bucket_date_pt: str
    used: int
    requested: int
    limit: int
    remaining: int
    allowed: bool


def check_pacific_quota(
    *,
    bucket_name: str,
    used: int,
    cost: int,
    now: datetime,
    limit_override: int | None = None,
) -> QuotaCheckResult:
    """Evaluate whether spending `cost` stays within the Pacific Time daily cap."""
    if isinstance(used, bool) or used < 0:
        raise ValueError("used must be a non-negative int")
    if isinstance(cost, bool) or cost < 0:
        raise ValueError("cost must be a non-negative int")
    if limit_override is not None:
        if isinstance(limit_override, bool) or limit_override < 0:
            raise ValueError("limit_override must be a non-negative int")
        limit = limit_override
    else:
        if bucket_name not in PACIFIC_DAILY_QUOTA_CAPS:
            raise ValueError(f"Unknown Pacific Time quota bucket {bucket_name!r}")
        limit = PACIFIC_DAILY_QUOTA_CAPS[bucket_name]

    date_str = current_pt_date_str(now)
    allowed = (used + cost) <= limit
    remaining = max(0, limit - used)
    return QuotaCheckResult(
        bucket_name=bucket_name,
        bucket_date_pt=date_str,
        used=used,
        requested=cost,
        limit=limit,
        remaining=remaining,
        allowed=allowed,
    )


def assert_pacific_quota(
    *,
    bucket_name: str,
    used: int,
    cost: int,
    now: datetime,
    limit_override: int | None = None,
) -> QuotaCheckResult:
    """Raise QuotaExceededError if spending `cost` would exceed the Pacific Time daily cap."""
    result = check_pacific_quota(
        bucket_name=bucket_name,
        used=used,
        cost=cost,
        now=now,
        limit_override=limit_override,
    )
    if not result.allowed:
        raise QuotaExceededError(
            f"Pacific Time quota exceeded for {bucket_name!r} on {result.bucket_date_pt}: "
            f"used={result.used}, requested={result.requested}, limit={result.limit}"
        )
    return result
