from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Any, Protocol, runtime_checkable
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from lumen_social.domain.analytics import AnalyticsSnapshotSpec
from lumen_social.domain.publishing import (
    assert_post_type_matches_platform,
    validate_delivery_copy,
)
from lumen_social.domain.types import (
    DeliveryState,
    Platform,
    PostType,
    PublisherBackend,
    validate_strict_bool_field,
)
from lumen_social.sdk.manifest import PluginKind, PluginManifest


class PublishRequest(BaseModel):
    """Typed publish/schedule request passed to a PublisherPlugin (zero secrets/signed URLs)."""

    model_config = ConfigDict(frozen=True)

    delivery_id: UUID
    slot_id: UUID
    platform: Platform
    post_type: PostType
    external_account_id: str = Field(min_length=1)
    idempotency_key: str = Field(min_length=1)
    title: str = ""
    text: str = ""
    tags: tuple[str, ...] = ()
    media_uris: tuple[str, ...] = ()
    r2_keys: tuple[str, ...] = ()
    scheduled_for: datetime | None = None
    ai_disclosure: bool = False
    made_for_kids: bool = False
    draft_mode: bool = False
    extra: dict[str, object] = Field(default_factory=dict)

    @field_validator("ai_disclosure", mode="before")
    @classmethod
    def _strict_ai_disclosure(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="ai_disclosure")

    @field_validator("made_for_kids", mode="before")
    @classmethod
    def _strict_made_for_kids(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="made_for_kids")

    @field_validator("draft_mode", mode="before")
    @classmethod
    def _strict_draft_mode(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="draft_mode")

    @model_validator(mode="after")
    def _validate_request(self) -> PublishRequest:
        assert_post_type_matches_platform(self.platform, self.post_type)
        validate_delivery_copy(
            self.platform,
            title=self.title,
            text=self.text,
            tags=self.tags,
        )
        if self.scheduled_for is not None and (
            self.scheduled_for.tzinfo is None or self.scheduled_for.utcoffset() is None
        ):
            raise ValueError("scheduled_for must be timezone-aware")
        return self


class PublishReceipt(BaseModel):
    """Normalized outcome returned by a PublisherPlugin after publish or schedule."""

    model_config = ConfigDict(frozen=True)

    state: DeliveryState
    remote_post_id: str | None = None
    remote_container_id: str | None = None
    remote_url: str | None = None
    scheduled_for: datetime | None = None
    published_at: datetime | None = None
    ai_disclosure_sent: bool = False
    raw: dict[str, object] = Field(default_factory=dict)

    @field_validator("ai_disclosure_sent", mode="before")
    @classmethod
    def _strict_ai_disclosure_sent(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="ai_disclosure_sent")


class RemoteDeleteReceipt(BaseModel):
    """Explicit remote delete outcome returned by a PublisherPlugin."""

    model_config = ConfigDict(frozen=True)

    deleted: bool
    platform: Platform
    remote_post_id: str = Field(min_length=1)
    detail: str = ""

    @field_validator("deleted", mode="before")
    @classmethod
    def _strict_deleted(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="deleted")


@runtime_checkable
class StudioProviderPlugin(Protocol):
    """Client binding to an external production house (e.g., Lumen Studio)."""

    @property
    def manifest(self) -> PluginManifest: ...

    async def submit_commission(
        self,
        external_ref: str,
        brief: Mapping[str, object],
        *,
        idempotency_key: str,
    ) -> dict[str, object]: ...

    async def request_rework(
        self,
        studio_order_id: str,
        reason: str,
        *,
        notes: Mapping[str, object] | None = None,
        idempotency_key: str,
    ) -> dict[str, object]: ...

    async def get_order_status(self, studio_order_id: str) -> Mapping[str, object]: ...

    def verify_signature(self, payload_bytes: bytes, signature: str, secret: str) -> bool: ...


@runtime_checkable
class PublisherPlugin(Protocol):
    """Distribution backend executing platform publish, schedule, status, and remote delete."""

    @property
    def manifest(self) -> PluginManifest: ...

    def backend(self) -> PublisherBackend: ...

    def supported_platforms(self) -> frozenset[Platform]: ...

    async def publish_or_schedule(
        self,
        request: PublishRequest,
        *,
        credentials: Mapping[str, object],
        transit_urls: Mapping[str, str] | None = None,
    ) -> PublishReceipt: ...

    async def delete_remote(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> RemoteDeleteReceipt: ...

    async def get_delivery_status(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> Mapping[str, object]: ...


@runtime_checkable
class AnalyticsProviderPlugin(Protocol):
    """Pulls post-level metrics and channel performance summaries from social platforms."""

    @property
    def manifest(self) -> PluginManifest: ...

    def supported_platforms(self) -> frozenset[Platform]: ...

    async def fetch_post_metrics(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> AnalyticsSnapshotSpec: ...

    async def fetch_channel_summary(
        self,
        *,
        platform: Platform,
        external_account_id: str,
        credentials: Mapping[str, object],
    ) -> Mapping[str, object]: ...


PROTOCOL_BY_KIND: dict[PluginKind, type[Any]] = {
    PluginKind.STUDIO_PROVIDER: StudioProviderPlugin,
    PluginKind.PUBLISHER: PublisherPlugin,
    PluginKind.ANALYTICS_PROVIDER: AnalyticsProviderPlugin,
}
