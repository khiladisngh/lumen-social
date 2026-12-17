"""Reactive PG19 LISTEN/NOTIFY + transactional outbox dispatch worker."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import psycopg
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumen_social.domain.channels import assert_channel_can_publish
from lumen_social.domain.dailies import DailiesCard, validate_dailies_card
from lumen_social.domain.publishing import (
    assert_remote_delete_succeeded,
    assert_safe_youtube_target,
    check_pacific_quota,
    current_pt_date,
)
from lumen_social.domain.slots import assert_slot_transition
from lumen_social.domain.types import (
    AccountStatus,
    ActorKind,
    ChannelLifecycleState,
    DailiesDecision,
    DeleteFailedError,
    DeliveryState,
    GateRejectedError,
    PersonalAccountBlockedError,
    Platform,
    PostType,
    PublisherBackend,
    SlotHoldState,
    require_strict_bool,
)
from lumen_social.infra.crypto import TokenCipher
from lumen_social.infra.db.models import (
    ChannelRow,
    DailiesReviewRow,
    DeliveryRow,
    EventRow,
    QuotaBucketRow,
    R2TransitObjectRow,
    SlotRow,
    utcnow,
)
from lumen_social.infra.db.repositories import UnitOfWork
from lumen_social.infra.logging import get_logger
from lumen_social.infra.transit.r2 import (
    R2TransitStore,
    StagedTransitObject,
    TransitCleanupReport,
    persist_staged_record,
    sanitize_transit_error,
)
from lumen_social.sdk.manifest import PluginKind
from lumen_social.sdk.protocols import PublisherPlugin, PublishRequest
from lumen_social.sdk.registry import PluginRegistry

LISTEN_CHANNEL = "lumen_social_events"
WORKER_ACTOR_ID = "reactive-dispatch-worker"

PLATFORM_QUOTA_COSTS: dict[Platform, tuple[tuple[str, int], ...]] = {
    Platform.YOUTUBE: (("yt_uploads", 1), ("yt_units", 1600)),
    Platform.INSTAGRAM: (("ig_publish", 1),),
    Platform.THREADS: (("threads_publish", 1),),
    Platform.FACEBOOK: (),
}

_ABSENT_REMOTE_STATES: frozenset[str] = frozenset({"deleted", "not_found", "absent", "removed"})
_DISPATCHABLE_DELIVERY_STATES: frozenset[str] = frozenset(
    {DeliveryState.QUEUED.value, DeliveryState.SCHEDULED.value}
)
_ALREADY_DISPATCHED_STATES: frozenset[str] = frozenset(
    {DeliveryState.PUBLISHED.value, DeliveryState.SCHEDULED.value, DeliveryState.STAGED.value}
)


class DispatchStatus(StrEnum):
    """Structured outcome status emitted for every reactive dispatch attempt."""

    DISPATCHED = "dispatched"
    ALREADY_DISPATCHED = "already_dispatched"
    BLOCKED_UNAPPROVED = "blocked_unapproved"
    BLOCKED_FIRST_FIVE = "blocked_first_five"
    BLOCKED_DELETE_FAILED = "blocked_delete_failed"
    BLOCKED_DUPLICATE_ACTIVE = "blocked_duplicate_active"
    BLOCKED_ACCOUNT_STATUS = "blocked_account_status"
    BLOCKED_PERSONAL_ACCOUNT = "blocked_personal_account"
    BLOCKED_NO_ACCOUNT = "blocked_no_account"
    DEFERRED_QUOTA = "deferred_quota"
    NO_PUBLISHER_PLUGIN = "no_publisher_plugin"
    RECALL_CLEANED = "recall_cleaned"
    FAILED = "failed"


class DispatchOutcome(BaseModel):
    """Typed result of handling a single delivery or outbox event."""

    model_config = ConfigDict(frozen=True)

    status: DispatchStatus
    delivery_id: UUID | None = None
    slot_id: UUID | None = None
    platform: Platform | None = None
    remote_post_id: str | None = None
    cleaned_r2_keys: tuple[str, ...] = ()
    detail: str = ""


class RecallVerificationResult(BaseModel):
    """Outcome of verifying zero live duplicates across DB and remote platform after recall."""

    model_config = ConfigDict(frozen=True)

    delivery_id: UUID
    slot_id: UUID
    platform: Platform
    remote_post_id: str | None = None
    remote_absent: bool
    active_db_deliveries: int = Field(ge=0)
    has_delete_failed: bool
    live_duplicate_count: int = Field(ge=0)
    verified_zero_duplicates: bool
    cleaned_r2_keys: tuple[str, ...] = ()
    detail: str = ""


def _to_psycopg_dsn(database_url: str) -> str:
    """Strip SQLAlchemy driver suffix so psycopg3 AsyncConnection can LISTEN directly."""
    if database_url.startswith("postgresql+psycopg://"):
        return database_url.replace("postgresql+psycopg://", "postgresql://", 1)
    if database_url.startswith("postgresql+psycopg2://"):
        return database_url.replace("postgresql+psycopg2://", "postgresql://", 1)
    if database_url.startswith("postgres://"):
        return database_url.replace("postgres://", "postgresql://", 1)
    return database_url


def _is_remote_status_absent(status: Mapping[str, object]) -> bool:
    if "exists" in status:
        exists_val = status["exists"]
        if isinstance(exists_val, bool):
            return not exists_val
    raw_state = str(status.get("state", "")).strip().lower()
    return raw_state in _ABSENT_REMOTE_STATES


def _decrypt_credentials(cipher: TokenCipher | None, encrypted: bytes) -> dict[str, object]:
    if cipher is None:
        raise RuntimeError("TokenCipher is required to decrypt social account credentials")
    plaintext = cipher.decrypt(encrypted)
    try:
        parsed = json.loads(plaintext)
    except ValueError:
        return {"raw_token": plaintext}
    if isinstance(parsed, dict):
        return dict(parsed)
    return {"raw_token": plaintext}


class ReactiveDispatchWorker:
    """Listens on PG19 `LISTEN lumen_social_events` and drains `EventRow` outbox to publishers."""

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        *,
        registry: PluginRegistry,
        cipher: TokenCipher | None = None,
        database_url: str | None = None,
        transit_store: R2TransitStore | None = None,
        blocked_youtube_channel_ids: Iterable[str] = (),
        extra_blocked_youtube_titles: Iterable[str] = (),
        start_after_seq: int = 0,
        on_outcome: Callable[[DispatchOutcome], None] | None = None,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._registry = registry
        self._cipher = cipher
        self._database_url = database_url
        self._transit_store = transit_store
        self._blocked_yt_ids = frozenset(
            item.strip() for item in blocked_youtube_channel_ids if item.strip()
        )
        self._extra_blocked_yt_titles = tuple(
            item.strip() for item in extra_blocked_youtube_titles if item.strip()
        )
        self._last_seq = start_after_seq
        self._on_outcome = on_outcome
        self._log = get_logger(__name__)

    @property
    def last_seq(self) -> int:
        return self._last_seq

    # ------------------------------------------------------------------
    # PG19 LISTEN / Outbox Polling Loop
    # ------------------------------------------------------------------

    async def drain_outbox(
        self,
        *,
        now: datetime | None = None,
        limit: int = 100,
    ) -> list[DispatchOutcome]:
        """Read unseen transactional `EventRow` records in seq order and reactively dispatch."""
        async with UnitOfWork(self._sessionmaker) as uow:
            events = await uow.events.list_after(self._last_seq, limit=limit)

        outcomes: list[DispatchOutcome] = []
        for event in events:
            event_outcomes = await self.handle_event(event, now=now)
            for outcome in event_outcomes:
                if self._on_outcome is not None:
                    self._on_outcome(outcome)
            outcomes.extend(event_outcomes)
            self._last_seq = max(self._last_seq, event.seq)
        return outcomes

    async def listen_once(
        self,
        *,
        wait_seconds: float = 5.0,
        max_notifications: int = 1,
        now: datetime | None = None,
    ) -> list[DispatchOutcome]:
        """Listen on PG19 `LISTEN lumen_social_events` until notified or timed out, then drain."""
        raw_dsn = self._require_psycopg_dsn()
        outcomes = await self.drain_outbox(now=now)
        async with await psycopg.AsyncConnection.connect(raw_dsn, autocommit=True) as conn:
            await conn.execute(f"LISTEN {LISTEN_CHANNEL}")
            async for _notify in conn.notifies(timeout=wait_seconds, stop_after=max_notifications):
                outcomes.extend(await self.drain_outbox(now=now))
        return outcomes

    async def run_listener(
        self,
        *,
        stop_event: asyncio.Event,
        poll_timeout: float = 0.5,
        on_ready: asyncio.Event | None = None,
        now_fn: Callable[[], datetime] | None = None,
    ) -> list[DispatchOutcome]:
        """Continuously listen on PG19 `LISTEN lumen_social_events` until `stop_event` is set."""
        raw_dsn = self._require_psycopg_dsn()
        all_outcomes: list[DispatchOutcome] = []
        clock = now_fn or (lambda: datetime.now(UTC))

        async with await psycopg.AsyncConnection.connect(raw_dsn, autocommit=True) as conn:
            await conn.execute(f"LISTEN {LISTEN_CHANNEL}")
            if on_ready is not None:
                on_ready.set()

            all_outcomes.extend(await self.drain_outbox(now=clock()))
            while not stop_event.is_set():
                async for _notify in conn.notifies(timeout=poll_timeout, stop_after=1):
                    all_outcomes.extend(await self.drain_outbox(now=clock()))
                if not stop_event.is_set():
                    all_outcomes.extend(await self.drain_outbox(now=clock()))
        return all_outcomes

    async def handle_event(
        self,
        event: EventRow,
        *,
        now: datetime | None = None,
    ) -> list[DispatchOutcome]:
        """Route a single outbox `EventRow` into reactive publish dispatch or recall cleanup."""
        if event.event_type == "dailies.approved":
            return await self._handle_approved_dailies_review(
                event.entity_id,
                correlation_id=event.correlation_id,
                now=now,
            )
        if event.event_type == "channel.first_five_approved":
            raw_review_id = event.payload_json.get("dailies_review_id")
            if isinstance(raw_review_id, str) and raw_review_id.strip():
                return await self._handle_approved_dailies_review(
                    UUID(raw_review_id),
                    correlation_id=event.correlation_id,
                    now=now,
                )
            return []
        if event.event_type == "delivery.scheduled":
            outcome = await self.dispatch_delivery(
                event.entity_id,
                correlation_id=event.correlation_id,
                now=now,
            )
            return [outcome]
        if event.event_type == "delivery.recalled":
            cleaned = await self.cleanup_delivery_transit_objects(event.entity_id, now=now)
            return [
                DispatchOutcome(
                    status=DispatchStatus.RECALL_CLEANED,
                    delivery_id=event.entity_id,
                    cleaned_r2_keys=cleaned,
                    detail=f"Cleaned {len(cleaned)} transit object(s) after recall",
                )
            ]
        return []

    # ------------------------------------------------------------------
    # Core Reactive Dispatch (Gates, PT Quota, Partial-Unique, R2 Hook)
    # ------------------------------------------------------------------

    async def dispatch_delivery(
        self,
        delivery_id: UUID,
        *,
        now: datetime | None = None,
        correlation_id: str | None = None,
    ) -> DispatchOutcome:
        """Dispatch a single delivery via its registered `PublisherPlugin` enforcing all guards."""
        current_now = now or utcnow()
        if current_now.tzinfo is None or current_now.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        corr = correlation_id or str(uuid4())

        # Phase 1: ACID claim, gate checks, delete_failed block, partial-unique check, PT quota.
        claim_outcome, claim_context = await self._claim_delivery_for_dispatch(
            delivery_id,
            now=current_now,
            correlation_id=corr,
        )
        if claim_outcome is not None:
            return claim_outcome
        if claim_context is None:
            raise RuntimeError("Missing claim context for delivery dispatch")

        plugin = claim_context["plugin"]
        request: PublishRequest = claim_context["request"]
        credentials: dict[str, object] = claim_context["credentials"]
        local_media_paths: list[Path] = claim_context["local_media_paths"]
        existing_r2_keys: list[str] = claim_context["existing_r2_keys"]

        staged_objects: list[StagedTransitObject] = []
        transit_urls: dict[str, str] = {}
        try:
            if local_media_paths and self._transit_store is not None:
                for path in local_media_paths:
                    staged = self._transit_store.stage_file(
                        path,
                        delivery_id=delivery_id,
                        now=current_now,
                    )
                    staged_objects.append(staged)
                    transit_urls[staged.r2_key] = staged.reveal_presigned_url()
                    async with UnitOfWork(self._sessionmaker) as uow:
                        await persist_staged_record(uow.transit, staged)
                        await uow.commit()
                request = request.model_copy(
                    update={
                        "r2_keys": tuple(
                            [*request.r2_keys, *(item.r2_key for item in staged_objects)]
                        )
                    }
                )

            receipt = await plugin.publish_or_schedule(
                request,
                credentials=credentials,
                transit_urls=transit_urls or None,
            )
        except Exception as exc:
            safe_detail = sanitize_transit_error(
                exc,
                extra_redactions=transit_urls.values(),
            )
            cleaned_keys = await self._cleanup_transit_after_dispatch(
                delivery_id=delivery_id,
                staged_keys=[item.r2_key for item in staged_objects],
                existing_keys=existing_r2_keys,
                now=current_now,
            )
            await self._record_dispatch_failure(
                delivery_id=delivery_id,
                detail=safe_detail,
                correlation_id=corr,
            )
            self._log.error(
                "dispatch_publish_failed",
                delivery_id=str(delivery_id),
                slot_id=str(request.slot_id),
                platform=request.platform.value,
                error_type=type(exc).__name__,
                detail=safe_detail,
            )
            return DispatchOutcome(
                status=DispatchStatus.FAILED,
                delivery_id=delivery_id,
                slot_id=request.slot_id,
                platform=request.platform,
                cleaned_r2_keys=cleaned_keys,
                detail=safe_detail,
            )
        else:
            cleaned_keys = await self._cleanup_transit_after_dispatch(
                delivery_id=delivery_id,
                staged_keys=[item.r2_key for item in staged_objects],
                existing_keys=existing_r2_keys,
                now=current_now,
            )

        # Phase 3: Commit remote receipt, slot state, and outbox event.
        async with UnitOfWork(self._sessionmaker) as uow:
            delivery = await uow.session.get(DeliveryRow, delivery_id, with_for_update=True)
            if delivery is None:
                raise LookupError(f"Unknown delivery {delivery_id}")
            slot = await uow.session.get(SlotRow, delivery.slot_id, with_for_update=True)
            delivery.state = receipt.state.value
            delivery.remote_post_id = receipt.remote_post_id
            delivery.remote_container_id = receipt.remote_container_id
            delivery.remote_url = receipt.remote_url
            delivery.published_at = receipt.published_at
            if receipt.scheduled_for is not None:
                delivery.scheduled_for = receipt.scheduled_for
            delivery.ai_disclosure_sent = receipt.ai_disclosure_sent
            delivery.last_error = None
            delivery.updated_at = current_now

            if slot is not None:
                current_hold = SlotHoldState(slot.hold_state)
                if current_hold == SlotHoldState.REWORKING:
                    mid = assert_slot_transition(current_hold, SlotHoldState.LOCKED)
                    slot.hold_state = assert_slot_transition(mid, SlotHoldState.BOOKED).value
                    slot.updated_at = current_now
                elif current_hold == SlotHoldState.LOCKED:
                    slot.hold_state = assert_slot_transition(
                        current_hold, SlotHoldState.BOOKED
                    ).value
                    slot.updated_at = current_now

            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=corr,
                event_type="delivery.dispatched",
                entity_type="delivery",
                entity_id=delivery.id,
                payload={
                    "slot_id": str(delivery.slot_id),
                    "platform": delivery.platform,
                    "state": delivery.state,
                    "remote_post_id": delivery.remote_post_id,
                    "cleaned_r2_count": len(cleaned_keys),
                },
            )
            await uow.commit()

        self._log.info(
            "dispatch_completed",
            delivery_id=str(delivery_id),
            slot_id=str(request.slot_id),
            platform=request.platform.value,
            state=receipt.state.value,
            remote_post_id=receipt.remote_post_id,
            cleaned_r2_count=len(cleaned_keys),
        )
        return DispatchOutcome(
            status=DispatchStatus.DISPATCHED,
            delivery_id=delivery_id,
            slot_id=request.slot_id,
            platform=request.platform,
            remote_post_id=receipt.remote_post_id,
            cleaned_r2_keys=cleaned_keys,
            detail=f"Dispatched with state {receipt.state.value}",
        )

    # ------------------------------------------------------------------
    # Atomic Recall Verification (`verify_remote_absent` -> 0 duplicates)
    # ------------------------------------------------------------------

    async def verify_remote_absent(
        self,
        delivery_id: UUID,
        *,
        plugin: PublisherPlugin | None = None,
        cleanup_transit: bool = False,
        now: datetime | None = None,
    ) -> RecallVerificationResult:
        """Verify 0 active DB duplicates AND remote platform absence for a recalled delivery."""
        should_cleanup = require_strict_bool(cleanup_transit, field="cleanup_transit")
        current_now = now or utcnow()

        async with UnitOfWork(self._sessionmaker) as uow:
            delivery = await uow.deliveries.get(delivery_id)
            if delivery is None:
                raise LookupError(f"Unknown delivery {delivery_id}")
            account = await uow.accounts.get(delivery.social_account_id)
            if account is None:
                raise LookupError(f"Unknown social account {delivery.social_account_id}")
            slot_deliveries = await uow.deliveries.list_for_slot(delivery.slot_id)
            active_for_platform = [
                row
                for row in slot_deliveries
                if row.platform == delivery.platform
                and row.state not in (DeliveryState.RECALLED.value, DeliveryState.CANCELLED.value)
            ]

        platform = Platform(delivery.platform)
        backend = PublisherBackend(delivery.publisher_backend)
        has_delete_failed = any(
            row.state == DeliveryState.DELETE_FAILED.value for row in active_for_platform
        )
        active_count = len(active_for_platform)

        remote_absent = True
        remote_detail = "No remote_post_id recorded"
        if delivery.remote_post_id is not None:
            resolved_plugin = plugin or self._resolve_publisher_plugin(backend, platform)
            if resolved_plugin is None:
                remote_absent = False
                remote_detail = (
                    f"No PublisherPlugin registered for {backend.value}:{platform.value} "
                    "to verify remote absence"
                )
            else:
                creds = _decrypt_credentials(self._cipher, account.encrypted_credentials)
                status = await resolved_plugin.get_delivery_status(
                    platform=platform,
                    remote_post_id=delivery.remote_post_id,
                    credentials=creds,
                )
                remote_absent = _is_remote_status_absent(status)
                remote_detail = (
                    "Remote post confirmed absent"
                    if remote_absent
                    else f"Remote post {delivery.remote_post_id!r} still reported present"
                )

        cleaned_keys: tuple[str, ...] = ()
        if should_cleanup:
            cleaned_keys = await self.cleanup_delivery_transit_objects(delivery_id, now=current_now)

        live_duplicates = active_count if remote_absent else max(active_count, 1)
        verified_zero = remote_absent and active_count == 0 and not has_delete_failed
        return RecallVerificationResult(
            delivery_id=delivery.id,
            slot_id=delivery.slot_id,
            platform=platform,
            remote_post_id=delivery.remote_post_id,
            remote_absent=remote_absent,
            active_db_deliveries=active_count,
            has_delete_failed=has_delete_failed,
            live_duplicate_count=live_duplicates,
            verified_zero_duplicates=verified_zero,
            cleaned_r2_keys=cleaned_keys,
            detail=remote_detail,
        )

    async def execute_atomic_recall(
        self,
        delivery_id: UUID,
        *,
        reason: str,
        delete_remote: bool = True,
        plugin: PublisherPlugin | None = None,
        now: datetime | None = None,
        correlation_id: str | None = None,
    ) -> RecallVerificationResult:
        """Delete remotely via `PublisherPlugin`, verify 0 live duplicates, hold slot REWORKING."""
        should_delete_remote = require_strict_bool(delete_remote, field="delete_remote")
        cleaned_reason = reason.strip()
        if not cleaned_reason:
            raise ValueError("Recall reason must not be empty")
        current_now = now or utcnow()
        corr = correlation_id or str(uuid4())

        async with UnitOfWork(self._sessionmaker) as uow:
            delivery = await uow.session.get(DeliveryRow, delivery_id, with_for_update=True)
            if delivery is None:
                raise LookupError(f"Unknown delivery {delivery_id}")
            slot = await uow.session.get(SlotRow, delivery.slot_id, with_for_update=True)
            if slot is None:
                raise LookupError(f"Unknown slot {delivery.slot_id}")
            account = await uow.accounts.get(delivery.social_account_id)
            if account is None:
                raise LookupError(f"Unknown social account {delivery.social_account_id}")
            if delivery.state in (DeliveryState.RECALLED.value, DeliveryState.CANCELLED.value):
                raise ValueError(f"Delivery {delivery.id} is already {delivery.state!r}")

            platform = Platform(delivery.platform)
            backend = PublisherBackend(delivery.publisher_backend)
            remote_post_id = delivery.remote_post_id
            encrypted_creds = account.encrypted_credentials

            if should_delete_remote and remote_post_id is not None:
                delivery.state = DeliveryState.DELETING.value
                delivery.updated_at = current_now
                await uow.commit()

        # Perform remote delete and absence verification outside DB lock.
        if should_delete_remote and remote_post_id is not None:
            resolved_plugin = plugin or self._resolve_publisher_plugin(backend, platform)
            delete_error: str | None = None
            if resolved_plugin is None:
                delete_error = f"No PublisherPlugin registered for {backend.value}:{platform.value}"
            else:
                try:
                    creds = _decrypt_credentials(self._cipher, encrypted_creds)
                    del_receipt = await resolved_plugin.delete_remote(
                        platform=platform,
                        remote_post_id=remote_post_id,
                        credentials=creds,
                    )
                    assert_remote_delete_succeeded(
                        del_receipt.deleted,
                        platform=platform,
                        remote_post_id=remote_post_id,
                        detail=del_receipt.detail or "PublisherPlugin returned deleted=False",
                    )
                    status = await resolved_plugin.get_delivery_status(
                        platform=platform,
                        remote_post_id=remote_post_id,
                        credentials=creds,
                    )
                    if not _is_remote_status_absent(status):
                        raise DeleteFailedError(
                            f"Remote post {remote_post_id!r} still exists after delete_remote"
                        )
                except Exception as exc:
                    delete_error = sanitize_transit_error(exc)

            if delete_error is not None:
                await self._mark_delivery_delete_failed(
                    delivery_id=delivery_id,
                    detail=delete_error,
                    now=current_now,
                    correlation_id=corr,
                )
                raise DeleteFailedError(delete_error) from None

        # Mark delivery RECALLED, confirm 0 active DB rows, hold slot REWORKING.
        async with UnitOfWork(self._sessionmaker) as uow:
            delivery = await uow.session.get(DeliveryRow, delivery_id, with_for_update=True)
            if delivery is None:
                raise LookupError(f"Unknown delivery {delivery_id}")
            slot = await uow.session.get(SlotRow, delivery.slot_id, with_for_update=True)
            if slot is None:
                raise LookupError(f"Unknown slot {delivery.slot_id}")

            delivery.state = DeliveryState.RECALLED.value
            delivery.last_error = cleaned_reason
            delivery.updated_at = current_now
            await uow.session.flush()

            remaining_active = await uow.deliveries.get_active_for_slot_platform(
                slot.id, Platform(delivery.platform)
            )
            if remaining_active is not None:
                raise DeleteFailedError(
                    f"Active duplicate delivery {remaining_active.id} still exists for "
                    f"slot {slot.id} on {delivery.platform!r}"
                )

            current_hold = SlotHoldState(slot.hold_state)
            if current_hold != SlotHoldState.REWORKING:
                slot.hold_state = assert_slot_transition(
                    current_hold, SlotHoldState.REWORKING
                ).value
            slot.updated_at = current_now
            await uow.session.flush()

            await self._record_event(
                uow,
                correlation_id=corr,
                event_type="delivery.recalled",
                entity_type="delivery",
                entity_id=delivery.id,
                payload={
                    "slot_id": str(slot.id),
                    "platform": delivery.platform,
                    "hold_state": slot.hold_state,
                    "scheduled_for": slot.scheduled_for.isoformat(),
                    "reason": cleaned_reason,
                },
            )
            await uow.commit()

        return await self.verify_remote_absent(
            delivery_id,
            plugin=plugin,
            cleanup_transit=True,
            now=current_now,
        )

    # ------------------------------------------------------------------
    # R2 Transit Cleanup Hooks
    # ------------------------------------------------------------------

    async def cleanup_delivery_transit_objects(
        self,
        delivery_id: UUID,
        *,
        now: datetime | None = None,
    ) -> tuple[str, ...]:
        """Delete all undeleted R2 transit objects tied to a delivery and mark rows deleted."""
        if self._transit_store is None:
            return ()
        current_now = now or utcnow()
        cleaned: list[str] = []
        async with UnitOfWork(self._sessionmaker) as uow:
            stmt = select(R2TransitObjectRow).where(
                R2TransitObjectRow.delivery_id == delivery_id,
                R2TransitObjectRow.deleted_at.is_(None),
            )
            rows = list((await uow.session.execute(stmt)).scalars().all())
            for row in rows:
                await self._transit_store.cleanup_and_mark_deleted(
                    row.r2_key,
                    repo=uow.transit,
                    deleted_at=current_now,
                )
                cleaned.append(row.r2_key)
            await uow.commit()
        return tuple(cleaned)

    async def expire_stale_transit_objects(
        self,
        *,
        now: datetime | None = None,
    ) -> TransitCleanupReport:
        """Delete all expired undeleted R2 transit rows in PG19 and mark cleaned ones deleted."""
        if self._transit_store is None:
            return TransitCleanupReport()
        current_now = now or utcnow()
        async with UnitOfWork(self._sessionmaker) as uow:
            report = await self._transit_store.expire_stale_from_repo(uow.transit, now=current_now)
            await uow.commit()
        return report

    # ------------------------------------------------------------------
    # Internal Helpers
    # ------------------------------------------------------------------

    def _require_psycopg_dsn(self) -> str:
        if not self._database_url:
            raise RuntimeError("database_url is required for PG19 LISTEN lumen_social_events")
        return _to_psycopg_dsn(self._database_url)

    def _resolve_publisher_plugin(
        self,
        backend: PublisherBackend,
        platform: Platform,
    ) -> PublisherPlugin | None:
        for manifest in self._registry.list_by_kind(PluginKind.PUBLISHER):
            candidate = self._registry.get(PluginKind.PUBLISHER, manifest.plugin_id)
            if (
                isinstance(candidate, PublisherPlugin)
                and candidate.backend() == backend
                and platform in candidate.supported_platforms()
            ):
                return candidate
        return None

    async def _handle_approved_dailies_review(
        self,
        review_id: UUID,
        *,
        correlation_id: str,
        now: datetime | None = None,
    ) -> list[DispatchOutcome]:
        current_now = now or utcnow()
        delivery_ids_to_dispatch: list[UUID] = []
        early_outcomes: list[DispatchOutcome] = []

        async with UnitOfWork(self._sessionmaker) as uow:
            review = await uow.session.get(DailiesReviewRow, review_id, with_for_update=True)
            if review is None:
                return []
            slot = await uow.session.get(SlotRow, review.slot_id, with_for_update=True)
            if slot is None:
                return []
            channel = await uow.session.get(ChannelRow, slot.channel_id, with_for_update=True)
            if channel is None:
                return []

            if review.decision != DailiesDecision.APPROVED.value:
                return [
                    DispatchOutcome(
                        status=DispatchStatus.BLOCKED_UNAPPROVED,
                        slot_id=slot.id,
                        detail=f"Dailies review {review.id} decision is {review.decision!r}",
                    )
                ]

            try:
                assert_channel_can_publish(
                    ChannelLifecycleState(channel.lifecycle_state),
                    published_count=channel.published_count,
                    has_first_five_approval=bool(review.first_five_approved),
                )
            except GateRejectedError as exc:
                self._log.warning(
                    "dispatch_blocked_first_five",
                    channel_id=str(channel.id),
                    slot_id=str(slot.id),
                    dailies_review_id=str(review.id),
                    detail=str(exc),
                )
                return [
                    DispatchOutcome(
                        status=DispatchStatus.BLOCKED_FIRST_FIVE,
                        slot_id=slot.id,
                        detail=str(exc),
                    )
                ]

            # Materialize missing per-platform deliveries from Episode-Grouped DailiesCard.
            if review.card_payload_json:
                card = validate_dailies_card(DailiesCard.model_validate(review.card_payload_json))
                backend = PublisherBackend(channel.publisher_backend)
                for target in card.platform_targets:
                    active = await uow.deliveries.get_active_for_slot_platform(
                        slot.id, target.platform
                    )
                    if active is not None:
                        if active.state == DeliveryState.DELETE_FAILED.value:
                            early_outcomes.append(
                                DispatchOutcome(
                                    status=DispatchStatus.BLOCKED_DELETE_FAILED,
                                    delivery_id=active.id,
                                    slot_id=slot.id,
                                    platform=target.platform,
                                    detail=f"Blocked by delete_failed delivery {active.id}",
                                )
                            )
                        elif (
                            active.state in _DISPATCHABLE_DELIVERY_STATES
                            and active.remote_post_id is None
                        ):
                            delivery_ids_to_dispatch.append(active.id)
                        else:
                            early_outcomes.append(
                                DispatchOutcome(
                                    status=DispatchStatus.ALREADY_DISPATCHED,
                                    delivery_id=active.id,
                                    slot_id=slot.id,
                                    platform=target.platform,
                                    remote_post_id=active.remote_post_id,
                                    detail=f"Active delivery already in state {active.state!r}",
                                )
                            )
                        continue

                    accounts = await uow.accounts.list_for_channel(
                        channel.id, platform=target.platform
                    )
                    connected = [
                        acc for acc in accounts if acc.status == AccountStatus.CONNECTED.value
                    ]
                    if not connected:
                        early_outcomes.append(
                            DispatchOutcome(
                                status=DispatchStatus.BLOCKED_NO_ACCOUNT,
                                slot_id=slot.id,
                                platform=target.platform,
                                detail=(
                                    f"No connected {target.platform.value} account for channel "
                                    f"{channel.slug!r}"
                                ),
                            )
                        )
                        continue

                    account = connected[0]
                    idem_key = f"dispatch:{review.id}:{target.platform.value}"
                    existing_by_key = await uow.deliveries.get_by_idempotency_key(idem_key)
                    if existing_by_key is not None:
                        if (
                            existing_by_key.state in _DISPATCHABLE_DELIVERY_STATES
                            and existing_by_key.remote_post_id is None
                        ):
                            delivery_ids_to_dispatch.append(existing_by_key.id)
                        continue

                    local_paths = slot.metadata_json.get("local_media_paths", [])
                    delivery = await uow.deliveries.create(
                        slot_id=slot.id,
                        channel_id=channel.id,
                        social_account_id=account.id,
                        dailies_review_id=review.id,
                        publisher_backend=backend,
                        platform=target.platform,
                        post_type=target.post_type,
                        idempotency_key=idem_key,
                        state=DeliveryState.QUEUED,
                        scheduled_for=card.scheduled_for,
                        title=target.title,
                        text_body=target.text,
                        ai_disclosure_sent=target.ai_disclosure,
                        payload_json={
                            "tags": list(target.tags),
                            "media_uris": [asset.uri.raw for asset in card.assets],
                            "local_media_paths": list(local_paths)
                            if isinstance(local_paths, list)
                            else [],
                        },
                    )
                    delivery_ids_to_dispatch.append(delivery.id)
            else:
                stmt = select(DeliveryRow).where(DeliveryRow.dailies_review_id == review.id)
                for row in (await uow.session.execute(stmt)).scalars().all():
                    if row.state in _DISPATCHABLE_DELIVERY_STATES and row.remote_post_id is None:
                        delivery_ids_to_dispatch.append(row.id)

            await uow.commit()

        outcomes = list(early_outcomes)
        for delivery_id in delivery_ids_to_dispatch:
            outcomes.append(
                await self.dispatch_delivery(
                    delivery_id,
                    now=current_now,
                    correlation_id=correlation_id,
                )
            )
        return outcomes

    async def _claim_delivery_for_dispatch(
        self,
        delivery_id: UUID,
        *,
        now: datetime,
        correlation_id: str,
    ) -> tuple[DispatchOutcome | None, dict[str, Any] | None]:
        async with UnitOfWork(self._sessionmaker) as uow:
            delivery = await uow.session.get(DeliveryRow, delivery_id, with_for_update=True)
            if delivery is None:
                raise LookupError(f"Unknown delivery {delivery_id}")

            platform = Platform(delivery.platform)
            backend = PublisherBackend(delivery.publisher_backend)

            if delivery.state == DeliveryState.DELETE_FAILED.value:
                self._log.warning(
                    "dispatch_blocked_delete_failed",
                    delivery_id=str(delivery.id),
                    slot_id=str(delivery.slot_id),
                    platform=platform.value,
                )
                return (
                    DispatchOutcome(
                        status=DispatchStatus.BLOCKED_DELETE_FAILED,
                        delivery_id=delivery.id,
                        slot_id=delivery.slot_id,
                        platform=platform,
                        detail="Delivery is in delete_failed state; manual/recall clearance needed",
                    ),
                    None,
                )

            if (
                delivery.state in _ALREADY_DISPATCHED_STATES and delivery.remote_post_id is not None
            ) or delivery.state == DeliveryState.PUBLISHED.value:
                return (
                    DispatchOutcome(
                        status=DispatchStatus.ALREADY_DISPATCHED,
                        delivery_id=delivery.id,
                        slot_id=delivery.slot_id,
                        platform=platform,
                        remote_post_id=delivery.remote_post_id,
                        detail=f"Delivery already dispatched ({delivery.state})",
                    ),
                    None,
                )

            if delivery.state not in _DISPATCHABLE_DELIVERY_STATES:
                return (
                    DispatchOutcome(
                        status=DispatchStatus.ALREADY_DISPATCHED,
                        delivery_id=delivery.id,
                        slot_id=delivery.slot_id,
                        platform=platform,
                        remote_post_id=delivery.remote_post_id,
                        detail=f"Delivery in non-dispatchable state {delivery.state!r}",
                    ),
                    None,
                )

            # Enforce partial-unique active (slot_id, platform) + delete_failed sibling check.
            slot_deliveries = await uow.deliveries.list_for_slot(delivery.slot_id)
            for sibling in slot_deliveries:
                if sibling.platform != delivery.platform or sibling.id == delivery.id:
                    continue
                if sibling.state == DeliveryState.DELETE_FAILED.value:
                    self._log.warning(
                        "dispatch_blocked_delete_failed",
                        delivery_id=str(delivery.id),
                        blocking_delivery_id=str(sibling.id),
                        slot_id=str(delivery.slot_id),
                        platform=platform.value,
                    )
                    return (
                        DispatchOutcome(
                            status=DispatchStatus.BLOCKED_DELETE_FAILED,
                            delivery_id=delivery.id,
                            slot_id=delivery.slot_id,
                            platform=platform,
                            detail=f"Blocked by delete_failed sibling delivery {sibling.id}",
                        ),
                        None,
                    )
                if sibling.state not in (
                    DeliveryState.RECALLED.value,
                    DeliveryState.CANCELLED.value,
                ):
                    return (
                        DispatchOutcome(
                            status=DispatchStatus.BLOCKED_DUPLICATE_ACTIVE,
                            delivery_id=delivery.id,
                            slot_id=delivery.slot_id,
                            platform=platform,
                            detail=f"Active sibling delivery {sibling.id} occupies slot/platform",
                        ),
                        None,
                    )

            channel = await uow.session.get(ChannelRow, delivery.channel_id, with_for_update=True)
            if channel is None:
                raise LookupError(f"Unknown channel {delivery.channel_id}")

            review = (
                await uow.session.get(
                    DailiesReviewRow, delivery.dailies_review_id, with_for_update=True
                )
                if delivery.dailies_review_id is not None
                else None
            )
            if review is None or review.decision != DailiesDecision.APPROVED.value:
                return (
                    DispatchOutcome(
                        status=DispatchStatus.BLOCKED_UNAPPROVED,
                        delivery_id=delivery.id,
                        slot_id=delivery.slot_id,
                        platform=platform,
                        detail="Delivery requires an approved Dailies review",
                    ),
                    None,
                )

            try:
                assert_channel_can_publish(
                    ChannelLifecycleState(channel.lifecycle_state),
                    published_count=channel.published_count,
                    has_first_five_approval=bool(review.first_five_approved),
                )
            except GateRejectedError as exc:
                self._log.warning(
                    "dispatch_blocked_first_five",
                    delivery_id=str(delivery.id),
                    channel_id=str(channel.id),
                    detail=str(exc),
                )
                return (
                    DispatchOutcome(
                        status=DispatchStatus.BLOCKED_FIRST_FIVE,
                        delivery_id=delivery.id,
                        slot_id=delivery.slot_id,
                        platform=platform,
                        detail=str(exc),
                    ),
                    None,
                )

            account = await uow.accounts.get(delivery.social_account_id)
            if account is None:
                return (
                    DispatchOutcome(
                        status=DispatchStatus.BLOCKED_NO_ACCOUNT,
                        delivery_id=delivery.id,
                        slot_id=delivery.slot_id,
                        platform=platform,
                        detail=f"Missing social account {delivery.social_account_id}",
                    ),
                    None,
                )
            if account.status != AccountStatus.CONNECTED.value:
                return (
                    DispatchOutcome(
                        status=DispatchStatus.BLOCKED_ACCOUNT_STATUS,
                        delivery_id=delivery.id,
                        slot_id=delivery.slot_id,
                        platform=platform,
                        detail=f"Social account {account.id} status is {account.status!r}",
                    ),
                    None,
                )

            if platform == Platform.YOUTUBE:
                try:
                    assert_safe_youtube_target(
                        account.display_name,
                        account.external_account_id,
                        handle=account.handle,
                        extra_blocked_titles=self._extra_blocked_yt_titles,
                        blocked_channel_ids=self._blocked_yt_ids,
                    )
                except PersonalAccountBlockedError as exc:
                    return (
                        DispatchOutcome(
                            status=DispatchStatus.BLOCKED_PERSONAL_ACCOUNT,
                            delivery_id=delivery.id,
                            slot_id=delivery.slot_id,
                            platform=platform,
                            detail=str(exc),
                        ),
                        None,
                    )

            plugin = self._resolve_publisher_plugin(backend, platform)
            if plugin is None:
                return (
                    DispatchOutcome(
                        status=DispatchStatus.NO_PUBLISHER_PLUGIN,
                        delivery_id=delivery.id,
                        slot_id=delivery.slot_id,
                        platform=platform,
                        detail=(
                            f"No PublisherPlugin registered for {backend.value}:{platform.value}"
                        ),
                    ),
                    None,
                )

            # Check and debit Pacific Time daily quota buckets atomically; defer cleanly if full.
            quota_reqs = PLATFORM_QUOTA_COSTS.get(platform, ())
            oauth_app_key = account.oauth_app_key or f"{account.provider}:{account.platform}"
            pt_date = current_pt_date(now)
            checked_buckets: list[tuple[str, int, int]] = []
            for bucket_name, cost in quota_reqs:
                q_stmt = (
                    select(QuotaBucketRow)
                    .where(
                        QuotaBucketRow.oauth_app_key == oauth_app_key,
                        QuotaBucketRow.bucket_date_pt == pt_date,
                        QuotaBucketRow.bucket_name == bucket_name,
                    )
                    .with_for_update()
                )
                q_row = (await uow.session.execute(q_stmt)).scalar_one_or_none()
                used = q_row.used_count if q_row is not None else 0
                check = check_pacific_quota(
                    bucket_name=bucket_name,
                    used=used,
                    cost=cost,
                    now=now,
                )
                if not check.allowed:
                    defer_detail = (
                        f"Quota deferred: {bucket_name} exhausted on {check.bucket_date_pt} "
                        f"(used={check.used}, requested={cost}, limit={check.limit})"
                    )
                    delivery.state = DeliveryState.QUEUED.value
                    delivery.last_error = defer_detail
                    delivery.updated_at = now
                    await uow.session.flush()
                    await self._record_event(
                        uow,
                        correlation_id=correlation_id,
                        event_type="delivery.quota_deferred",
                        entity_type="delivery",
                        entity_id=delivery.id,
                        payload={
                            "slot_id": str(delivery.slot_id),
                            "platform": platform.value,
                            "oauth_app_key": oauth_app_key,
                            "bucket_name": bucket_name,
                            "bucket_date_pt": check.bucket_date_pt,
                            "used": check.used,
                            "limit": check.limit,
                        },
                    )
                    await uow.commit()
                    self._log.warning(
                        "dispatch_quota_deferred",
                        delivery_id=str(delivery.id),
                        platform=platform.value,
                        oauth_app_key=oauth_app_key,
                        bucket_name=bucket_name,
                        bucket_date_pt=check.bucket_date_pt,
                        used=check.used,
                        limit=check.limit,
                    )
                    return (
                        DispatchOutcome(
                            status=DispatchStatus.DEFERRED_QUOTA,
                            delivery_id=delivery.id,
                            slot_id=delivery.slot_id,
                            platform=platform,
                            detail=defer_detail,
                        ),
                        None,
                    )
                checked_buckets.append((bucket_name, cost, check.limit))

            for bucket_name, cost, limit_count in checked_buckets:
                await uow.quotas.increment_bucket(
                    oauth_app_key=oauth_app_key,
                    bucket_date_pt=pt_date,
                    bucket_name=bucket_name,
                    delta=cost,
                    limit_count=limit_count,
                )

            creds = _decrypt_credentials(self._cipher, account.encrypted_credentials)
            payload = dict(delivery.payload_json)
            raw_tags = payload.get("tags", [])
            raw_uris = payload.get("media_uris", [])
            raw_local_paths = payload.get("local_media_paths", [])
            made_for_kids = payload.get("made_for_kids", False)
            if not isinstance(made_for_kids, bool):
                made_for_kids = False

            t_stmt = select(R2TransitObjectRow).where(
                R2TransitObjectRow.delivery_id == delivery.id,
                R2TransitObjectRow.deleted_at.is_(None),
            )
            existing_transit_rows = list((await uow.session.execute(t_stmt)).scalars().all())
            existing_r2_keys = [row.r2_key for row in existing_transit_rows]

            request = PublishRequest(
                delivery_id=delivery.id,
                slot_id=delivery.slot_id,
                platform=platform,
                post_type=PostType(delivery.post_type),
                external_account_id=account.external_account_id,
                idempotency_key=delivery.idempotency_key,
                title=delivery.title,
                text=delivery.text_body,
                tags=tuple(str(t) for t in raw_tags) if isinstance(raw_tags, list) else (),
                media_uris=tuple(str(u) for u in raw_uris) if isinstance(raw_uris, list) else (),
                r2_keys=tuple(existing_r2_keys),
                scheduled_for=delivery.scheduled_for,
                ai_disclosure=bool(delivery.ai_disclosure_sent),
                made_for_kids=made_for_kids,
                draft_mode=bool(channel.draft_mode),
            )

            delivery.state = DeliveryState.PUBLISHING.value
            delivery.updated_at = now
            await uow.commit()

            local_media_paths = [
                Path(str(p)) for p in (raw_local_paths if isinstance(raw_local_paths, list) else [])
            ]
            return (
                None,
                {
                    "plugin": plugin,
                    "request": request,
                    "credentials": creds,
                    "local_media_paths": local_media_paths,
                    "existing_r2_keys": existing_r2_keys,
                },
            )

    async def _cleanup_transit_after_dispatch(
        self,
        *,
        delivery_id: UUID,
        staged_keys: list[str],
        existing_keys: list[str],
        now: datetime,
    ) -> tuple[str, ...]:
        if self._transit_store is None:
            return ()
        all_keys = list(dict.fromkeys([*staged_keys, *existing_keys]))
        if not all_keys:
            return ()
        cleaned: list[str] = []
        async with UnitOfWork(self._sessionmaker) as uow:
            for key in all_keys:
                try:
                    self._transit_store.cleanup_object(key)
                    existing_stmt = select(R2TransitObjectRow).where(
                        R2TransitObjectRow.r2_key == key
                    )
                    existing_row = (await uow.session.execute(existing_stmt)).scalar_one_or_none()
                    if existing_row is not None and existing_row.deleted_at is None:
                        await uow.transit.mark_deleted(key, deleted_at=now)
                    cleaned.append(key)
                except Exception as exc:
                    self._log.warning(
                        "dispatch_r2_cleanup_failed",
                        delivery_id=str(delivery_id),
                        r2_key=key,
                        detail=sanitize_transit_error(exc),
                    )
            await uow.commit()
        return tuple(cleaned)

    async def _record_dispatch_failure(
        self,
        *,
        delivery_id: UUID,
        detail: str,
        correlation_id: str,
    ) -> None:
        now = utcnow()
        async with UnitOfWork(self._sessionmaker) as uow:
            delivery = await uow.session.get(DeliveryRow, delivery_id, with_for_update=True)
            if delivery is None:
                return
            delivery.state = DeliveryState.FAILED.value
            delivery.last_error = detail
            delivery.updated_at = now
            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=correlation_id,
                event_type="delivery.dispatch_failed",
                entity_type="delivery",
                entity_id=delivery.id,
                payload={
                    "slot_id": str(delivery.slot_id),
                    "platform": delivery.platform,
                    "detail": detail,
                },
            )
            await uow.commit()

    async def _mark_delivery_delete_failed(
        self,
        *,
        delivery_id: UUID,
        detail: str,
        now: datetime,
        correlation_id: str,
    ) -> None:
        async with UnitOfWork(self._sessionmaker) as uow:
            delivery = await uow.session.get(DeliveryRow, delivery_id, with_for_update=True)
            if delivery is None:
                return
            delivery.state = DeliveryState.DELETE_FAILED.value
            delivery.last_error = detail
            delivery.updated_at = now
            await uow.session.flush()
            await self._record_event(
                uow,
                correlation_id=correlation_id,
                event_type="delivery.delete_failed",
                entity_type="delivery",
                entity_id=delivery.id,
                payload={
                    "slot_id": str(delivery.slot_id),
                    "platform": delivery.platform,
                    "detail": detail,
                },
            )
            await uow.commit()

    async def _record_event(
        self,
        uow: UnitOfWork,
        *,
        correlation_id: str,
        event_type: str,
        entity_type: str,
        entity_id: UUID,
        payload: dict[str, Any],
    ) -> EventRow:
        event = await uow.events.append(
            correlation_id=correlation_id,
            actor_kind=ActorKind.WORKER,
            actor_id=WORKER_ACTOR_ID,
            event_type=event_type,
            entity_type=entity_type,
            entity_id=entity_id,
            payload_json=payload,
        )
        notify_payload = json.dumps(
            {
                "seq": event.seq,
                "correlation_id": correlation_id,
                "event_type": event_type,
                "entity_type": entity_type,
                "entity_id": str(entity_id),
            },
            separators=(",", ":"),
        )
        await uow.session.execute(
            text("SELECT pg_notify(:channel, :payload)"),
            {"channel": LISTEN_CHANNEL, "payload": notify_payload},
        )
        return event
