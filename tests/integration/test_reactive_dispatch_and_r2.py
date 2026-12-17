from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from botocore.exceptions import ClientError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from lumen_social.app.bus import SocialCommandBus
from lumen_social.domain.commands import (
    ApproveChannelLaunchCmd,
    CommissionSlotCmd,
    CreateChannelCmd,
    CreateSlotCmd,
    ScheduleDeliveryCmd,
    SubmitDailiesDecisionCmd,
    VerifiedActor,
)
from lumen_social.domain.dailies import DailiesCard, DailiesMediaAsset, PlatformPostPreview
from lumen_social.domain.publishing import current_pt_date
from lumen_social.domain.types import (
    ActorKind,
    ChannelLifecycleState,
    DailiesDecision,
    DeleteFailedError,
    DeliveryState,
    HumanGateScope,
    LumenURI,
    Platform,
    PostType,
    Provider,
    PublisherBackend,
    SlotHoldState,
)
from lumen_social.infra.config import Settings
from lumen_social.infra.crypto import TokenCipher
from lumen_social.infra.db.models import (
    ChannelRow,
    DeliveryRow,
    EventRow,
    QuotaBucketRow,
    R2TransitObjectRow,
    SlotRow,
)
from lumen_social.infra.db.repositories import UnitOfWork
from lumen_social.infra.dispatch import (
    DispatchOutcome,
    DispatchStatus,
    ReactiveDispatchWorker,
)
from lumen_social.infra.logging import configure_logging
from lumen_social.infra.transit import R2TransitStore, persist_staged_record
from lumen_social.sdk import (
    PluginKind,
    PluginManifest,
    PluginRegistry,
    PublishReceipt,
    PublishRequest,
    RemoteDeleteReceipt,
)


def _human_actor(actor_id: str = "operator-primary") -> VerifiedActor:
    return VerifiedActor(
        actor_id=actor_id,
        actor_kind=ActorKind.HUMAN,
        scopes=frozenset(scope.value for scope in HumanGateScope),
    )


def _agent_actor(actor_id: str = "planner-agent") -> VerifiedActor:
    return VerifiedActor(
        actor_id=actor_id,
        actor_kind=ActorKind.AGENT,
        scopes=frozenset({"channels:write", "slots:write", "deliveries:write"}),
    )


def _service_actor(actor_id: str = "quota-service") -> VerifiedActor:
    return VerifiedActor(
        actor_id=actor_id,
        actor_kind=ActorKind.SYSTEM,
        scopes=frozenset({"quota:write"}),
    )


def _make_card(
    *,
    slot_id: UUID,
    commission_order_id: UUID,
    channel_slug: str,
    scheduled_for: datetime,
    platform: Platform = Platform.YOUTUBE,
    post_type: PostType = PostType.YOUTUBE_SHORT,
    digest: str = "a" * 64,
    version: int = 1,
) -> DailiesCard:
    return DailiesCard(
        slot_id=slot_id,
        channel_slug=channel_slug,
        commission_order_id=commission_order_id,
        deliverable_version=version,
        deliverable_digest_sha256=digest,
        episode_title="How Geothermal Power Scales",
        episode_caption="Primary source geothermal breakdown.",
        scheduled_for=scheduled_for,
        assets=(
            DailiesMediaAsset(
                slot_role="video",
                uri=LumenURI.parse(f"lumen://cas/sha256/{digest}"),
                sha256=digest,
                mime_type="video/mp4",
            ),
        ),
        platform_targets=(
            PlatformPostPreview(
                platform=platform,
                post_type=post_type,
                title="How Geothermal Power Scales" if platform == Platform.YOUTUBE else "",
                text="Primary source geothermal breakdown.",
            ),
        ),
    )


class _FakeDirectPublisher:
    """In-memory PublisherPlugin for PG19 reactive dispatch & atomic recall tests."""

    def __init__(
        self,
        *,
        backend: PublisherBackend = PublisherBackend.DIRECT,
        platforms: frozenset[Platform] | None = None,
    ) -> None:
        self._backend = backend
        self._platforms = platforms or frozenset(
            {Platform.YOUTUBE, Platform.INSTAGRAM, Platform.THREADS, Platform.FACEBOOK}
        )
        self.published: list[tuple[PublishRequest, dict[str, object], dict[str, str] | None]] = []
        self.live_posts: dict[str, dict[str, object]] = {}
        self.fail_publish_with_url: bool = False
        self.delete_returns_false: bool = False
        self.zombie_after_delete: bool = False
        self._seq = 0

    @property
    def manifest(self) -> PluginManifest:
        return PluginManifest(
            plugin_id=f"fake-{self._backend.value}",
            kind=PluginKind.PUBLISHER,
            version="0.1.0",
            display_name="Fake Publisher",
            supported_platforms=tuple(sorted(self._platforms, key=lambda p: p.value)),
        )

    def backend(self) -> PublisherBackend:
        return self._backend

    def supported_platforms(self) -> frozenset[Platform]:
        return self._platforms

    async def publish_or_schedule(
        self,
        request: PublishRequest,
        *,
        credentials: Mapping[str, object],
        transit_urls: Mapping[str, str] | None = None,
    ) -> PublishReceipt:
        urls_copy = dict(transit_urls) if transit_urls is not None else None
        self.published.append((request, dict(credentials), urls_copy))
        if self.fail_publish_with_url:
            leaked = next(iter(urls_copy.values())) if urls_copy else "https://r2.example/missing"
            raise RuntimeError(f"Upstream ingestion error fetching {leaked}")

        self._seq += 1
        remote_id = f"{request.platform.value}-remote-{self._seq}"
        state = DeliveryState.SCHEDULED if request.scheduled_for else DeliveryState.PUBLISHED
        self.live_posts[remote_id] = {"exists": True, "state": state.value}
        return PublishReceipt(
            state=state,
            remote_post_id=remote_id,
            remote_url=f"https://platform.example/{remote_id}",
            scheduled_for=request.scheduled_for,
            published_at=None if request.scheduled_for else datetime.now(UTC),
            ai_disclosure_sent=request.ai_disclosure,
        )

    async def delete_remote(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> RemoteDeleteReceipt:
        _ = credentials
        if self.delete_returns_false:
            return RemoteDeleteReceipt(
                deleted=False,
                platform=platform,
                remote_post_id=remote_post_id,
                detail="HTTP 502 upstream delete error",
            )
        if not self.zombie_after_delete:
            self.live_posts[remote_post_id] = {"exists": False, "state": "deleted"}
        return RemoteDeleteReceipt(
            deleted=True,
            platform=platform,
            remote_post_id=remote_post_id,
            detail="deleted",
        )

    async def get_delivery_status(
        self,
        *,
        platform: Platform,
        remote_post_id: str,
        credentials: Mapping[str, object],
    ) -> Mapping[str, object]:
        _ = (platform, credentials)
        return self.live_posts.get(remote_post_id, {"exists": False, "state": "not_found"})


class _MockR2S3:
    def __init__(self, *, sig_marker: str = "INTEGRATION_SIG_SECRET_XYZ123") -> None:
        self.sig_marker = sig_marker
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self.objects[(str(kwargs["Bucket"]), str(kwargs["Key"]))] = bytes(kwargs["Body"])
        return {"ETag": "mock-etag"}

    def delete_object(self, **kwargs: Any) -> dict[str, Any]:
        self.objects.pop((str(kwargs["Bucket"]), str(kwargs["Key"])), None)
        return {"DeleteMarker": True}

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        key = (str(kwargs["Bucket"]), str(kwargs["Key"]))
        if key not in self.objects:
            raise ClientError(
                {
                    "Error": {"Code": "404", "Message": "Not Found"},
                    "ResponseMetadata": {"HTTPStatusCode": 404},
                },
                "HeadObject",
            )
        return {"ContentLength": len(self.objects[key])}

    def generate_presigned_url(
        self,
        client_method: str,
        Params: dict[str, Any] | None = None,
        ExpiresIn: int = 3600,
    ) -> str:
        _ = client_method
        params = Params or {}
        bucket = params.get("Bucket", "bucket")
        key = params.get("Key", "key")
        return (
            f"https://private-r2-int.example/{bucket}/{key}"
            f"?X-Amz-Algorithm=AWS4-HMAC-SHA256"
            f"&X-Amz-Credential=AKIA_INT_SECRET"
            f"&X-Amz-Signature={self.sig_marker}"
            f"&X-Amz-Expires={ExpiresIn}"
        )


@pytest.mark.asyncio
async def test_reactive_listen_notify_dispatches_after_dailies_and_first_five_gates(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    bus = SocialCommandBus(sessionmaker, cipher=cipher)
    human = _human_actor()
    agent = _agent_actor()

    publisher = _FakeDirectPublisher()
    registry = PluginRegistry()
    registry.register(publisher)

    blocked_evt = asyncio.Event()
    dispatched_evts: list[DispatchOutcome] = []
    dispatched_1 = asyncio.Event()
    dispatched_2 = asyncio.Event()

    def _on_outcome(outcome: DispatchOutcome) -> None:
        if outcome.status == DispatchStatus.BLOCKED_FIRST_FIVE:
            blocked_evt.set()
        elif outcome.status == DispatchStatus.DISPATCHED:
            dispatched_evts.append(outcome)
            if len(dispatched_evts) == 1:
                dispatched_1.set()
            elif len(dispatched_evts) >= 2:
                dispatched_2.set()

    fixed_now = datetime(2026, 12, 20, 18, 0, tzinfo=UTC)
    worker = ReactiveDispatchWorker(
        sessionmaker,
        registry=registry,
        cipher=cipher,
        database_url=pg_settings.database_url.get_secret_value(),
        on_outcome=_on_outcome,
    )

    ready = asyncio.Event()
    stop = asyncio.Event()
    listener_task = asyncio.create_task(
        worker.run_listener(
            stop_event=stop,
            poll_timeout=0.2,
            on_ready=ready,
            now_fn=lambda: fixed_now,
        )
    )
    try:
        await asyncio.wait_for(ready.wait(), timeout=5.0)

        channel = await bus.create_channel(
            agent,
            CreateChannelCmd(
                slug="reactive-yt",
                display_name="Reactive YT",
                publisher_backend=PublisherBackend.DIRECT,
            ),
        )
        await bus.approve_launch(
            human, ApproveChannelLaunchCmd(channel_id=channel.id, approved=True)
        )
        await bus.link_social_account(
            human,
            channel_id=channel.id,
            platform=Platform.YOUTUBE,
            provider=Provider.GOOGLE,
            external_account_id="UC_reactive_ok",
            display_name="Reactive YT",
            oauth_app_key="google-app-reactive",
            credentials={"refresh_token": "yt-refresh-secret"},
        )

        # Episode 1 while FIRST_FIVE_GATED: dailies.approved without first_five MUST block.
        slot_1 = await bus.open_slot(
            agent,
            CreateSlotCmd(
                channel_id=channel.id,
                slot_key="slot-ff-1",
                scheduled_for=fixed_now + timedelta(hours=12),
                target_platforms=[Platform.YOUTUBE],
            ),
        )
        order_1 = await bus.commission_slot(
            agent,
            CommissionSlotCmd(slot_id=slot_1.id, idempotency_key="comm-ff-1"),
        )
        review_1 = await bus.receive_commission_delivery(
            agent,
            commission_order_id=order_1.id,
            card=_make_card(
                slot_id=slot_1.id,
                commission_order_id=order_1.id,
                channel_slug=channel.slug,
                scheduled_for=slot_1.scheduled_for,
                digest="1" * 64,
            ),
        )
        await bus.approve_dailies(
            human,
            SubmitDailiesDecisionCmd(
                dailies_review_id=review_1.id,
                decision=DailiesDecision.APPROVED,
                approve_first_five=False,
            ),
        )
        await asyncio.wait_for(blocked_evt.wait(), timeout=5.0)
        assert len(publisher.published) == 0

        # Clearing first-five human gate wakes LISTEN immediately and dispatches Episode 1!
        await bus.approve_first_five(
            human,
            channel_id=channel.id,
            dailies_review_id=review_1.id,
            approved=True,
            note="First-five cleared",
        )
        await asyncio.wait_for(dispatched_1.wait(), timeout=5.0)
        assert len(publisher.published) == 1
        assert dispatched_evts[0].remote_post_id == "youtube-remote-1"

        # Verify PG19 DB state: delivery booked, slot BOOKED, PT quota debited (1 upload, 1600u).
        async with sessionmaker() as session:
            assert dispatched_evts[0].delivery_id is not None
            deliv = await session.get(DeliveryRow, dispatched_evts[0].delivery_id)
            slot_row = await session.get(SlotRow, slot_1.id)
            assert deliv is not None
            assert deliv.state == DeliveryState.SCHEDULED.value
            assert deliv.remote_post_id == "youtube-remote-1"
            assert slot_row is not None
            assert slot_row.hold_state == SlotHoldState.BOOKED.value

            pt_day = current_pt_date(fixed_now)
            q_rows = {
                row.bucket_name: row.used_count
                for row in (
                    await session.execute(
                        select(QuotaBucketRow).where(
                            QuotaBucketRow.oauth_app_key == "google-app-reactive",
                            QuotaBucketRow.bucket_date_pt == pt_day,
                        )
                    )
                )
                .scalars()
                .all()
            }
            assert q_rows == {"yt_uploads": 1, "yt_units": 1600}

            # Graduate channel to ACTIVE (published_count=5) to prove post-5 auto-dispatch.
            ch_row = await session.get(ChannelRow, channel.id)
            assert ch_row is not None
            ch_row.published_count = 5
            ch_row.lifecycle_state = ChannelLifecycleState.ACTIVE.value
            await session.commit()

        # Episode 6 on ACTIVE channel dispatches immediately on dailies.approved without first-five.
        slot_6 = await bus.open_slot(
            agent,
            CreateSlotCmd(
                channel_id=channel.id,
                slot_key="slot-active-6",
                scheduled_for=fixed_now + timedelta(hours=24),
                target_platforms=[Platform.YOUTUBE],
            ),
        )
        order_6 = await bus.commission_slot(
            agent,
            CommissionSlotCmd(slot_id=slot_6.id, idempotency_key="comm-active-6"),
        )
        review_6 = await bus.receive_commission_delivery(
            agent,
            commission_order_id=order_6.id,
            card=_make_card(
                slot_id=slot_6.id,
                commission_order_id=order_6.id,
                channel_slug=channel.slug,
                scheduled_for=slot_6.scheduled_for,
                digest="6" * 64,
            ),
        )
        await bus.approve_dailies(
            human,
            SubmitDailiesDecisionCmd(
                dailies_review_id=review_6.id,
                decision=DailiesDecision.APPROVED,
                approve_first_five=False,
            ),
        )
        await asyncio.wait_for(dispatched_2.wait(), timeout=5.0)
        assert len(publisher.published) == 2
        assert dispatched_evts[1].remote_post_id == "youtube-remote-2"
    finally:
        stop.set()
        await asyncio.wait_for(listener_task, timeout=5.0)


@pytest.mark.asyncio
async def test_pt_quota_exhaustion_defers_cleanly_and_resumes_next_pt_day(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    bus = SocialCommandBus(sessionmaker, cipher=cipher)
    human = _human_actor()
    agent = _agent_actor()
    service = _service_actor()

    publisher = _FakeDirectPublisher()
    registry = PluginRegistry()
    registry.register(publisher)
    worker = ReactiveDispatchWorker(sessionmaker, registry=registry, cipher=cipher)

    # 2026-12-20 07:30 UTC == 2026-12-19 23:30 PT; 08:30 UTC == 2026-12-20 00:30 PT.
    before_pt_midnight = datetime(2026, 12, 20, 7, 30, tzinfo=UTC)
    after_pt_midnight = datetime(2026, 12, 20, 8, 30, tzinfo=UTC)

    channel = await bus.create_channel(
        agent,
        CreateChannelCmd(
            slug="quota-ig",
            display_name="Quota IG",
            publisher_backend=PublisherBackend.DIRECT,
        ),
    )
    await bus.approve_launch(human, ApproveChannelLaunchCmd(channel_id=channel.id, approved=True))
    account = await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.INSTAGRAM,
        provider=Provider.META,
        external_account_id="ig_acct_quota_1",
        display_name="Quota IG",
        oauth_app_key="meta-app-quota",
        credentials={"access_token": "ig-token-secret"},
    )
    slot = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="ig-quota-slot-1",
            scheduled_for=before_pt_midnight + timedelta(hours=10),
            target_platforms=[Platform.INSTAGRAM],
        ),
    )
    order = await bus.commission_slot(
        agent, CommissionSlotCmd(slot_id=slot.id, idempotency_key="comm-ig-q1")
    )
    review = await bus.receive_commission_delivery(
        agent,
        commission_order_id=order.id,
        card=_make_card(
            slot_id=slot.id,
            commission_order_id=order.id,
            channel_slug=channel.slug,
            scheduled_for=slot.scheduled_for,
            platform=Platform.INSTAGRAM,
            post_type=PostType.INSTAGRAM_REEL,
            digest="2" * 64,
        ),
    )
    await bus.approve_dailies(
        human,
        SubmitDailiesDecisionCmd(
            dailies_review_id=review.id,
            decision=DailiesDecision.APPROVED,
            approve_first_five=True,
        ),
    )
    delivery = await bus.schedule_delivery(
        agent,
        ScheduleDeliveryCmd(
            slot_id=slot.id,
            social_account_id=account.id,
            platform=Platform.INSTAGRAM,
            post_type=PostType.INSTAGRAM_REEL,
            idempotency_key="del-ig-q1",
            text="Primary source geothermal breakdown.",
        ),
        dailies_review_id=review.id,
    )

    # Exhaust ig_publish daily PT quota (50/50) on 2026-12-19 PT.
    await bus.check_or_debit_pt_quota(
        service,
        oauth_app_key="meta-app-quota",
        bucket_name="ig_publish",
        cost=50,
        debit=True,
        now=before_pt_midnight,
    )

    # Dispatch defers cleanly without crashing or calling PublisherPlugin.
    deferred = await worker.dispatch_delivery(delivery.id, now=before_pt_midnight)
    assert deferred.status == DispatchStatus.DEFERRED_QUOTA
    assert len(publisher.published) == 0

    async with sessionmaker() as session:
        row = await session.get(DeliveryRow, delivery.id)
        assert row is not None
        assert row.state == DeliveryState.QUEUED.value
        assert row.remote_post_id is None
        assert row.last_error is not None and "Quota deferred" in row.last_error

        deferred_events = list(
            (
                await session.execute(
                    select(EventRow).where(EventRow.event_type == "delivery.quota_deferred")
                )
            )
            .scalars()
            .all()
        )
        assert len(deferred_events) == 1

    # Next PT calendar day resets bucket: retry dispatches cleanly and debits 1/50!
    resumed = await worker.dispatch_delivery(delivery.id, now=after_pt_midnight)
    assert resumed.status == DispatchStatus.DISPATCHED
    assert resumed.remote_post_id == "instagram-remote-1"
    assert len(publisher.published) == 1

    async with UnitOfWork(sessionmaker) as uow:
        bucket = await uow.quotas.get_bucket(
            oauth_app_key="meta-app-quota",
            bucket_date_pt=current_pt_date(after_pt_midnight),
            bucket_name="ig_publish",
        )
        assert bucket is not None
        assert bucket.used_count == 1


@pytest.mark.asyncio
async def test_delete_failed_blocks_dispatch_and_atomic_recall_verifies_zero_duplicates(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
    tmp_path: Path,
) -> None:
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    bus = SocialCommandBus(sessionmaker, cipher=cipher)
    human = _human_actor()
    agent = _agent_actor()

    mock_s3 = _MockR2S3()
    r2_store = R2TransitStore(bucket="private-recall-bucket", s3_client=mock_s3)
    publisher = _FakeDirectPublisher()
    registry = PluginRegistry()
    registry.register(publisher)
    worker = ReactiveDispatchWorker(
        sessionmaker,
        registry=registry,
        cipher=cipher,
        transit_store=r2_store,
    )

    now = datetime(2026, 12, 21, 14, 0, tzinfo=UTC)
    scheduled_at = now + timedelta(hours=12)
    channel = await bus.create_channel(
        agent,
        CreateChannelCmd(
            slug="recall-worker",
            display_name="Recall Worker",
            publisher_backend=PublisherBackend.DIRECT,
        ),
    )
    await bus.approve_launch(human, ApproveChannelLaunchCmd(channel_id=channel.id, approved=True))
    account = await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.YOUTUBE,
        provider=Provider.GOOGLE,
        external_account_id="UC_recall_worker_ok",
        display_name="Recall Worker",
        credentials={"refresh_token": "tok-recall-worker"},
    )
    slot = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="slot-recall-1",
            scheduled_for=scheduled_at,
            target_platforms=[Platform.YOUTUBE],
        ),
    )
    order = await bus.commission_slot(
        agent, CommissionSlotCmd(slot_id=slot.id, idempotency_key="comm-rw-1")
    )
    review = await bus.receive_commission_delivery(
        agent,
        commission_order_id=order.id,
        card=_make_card(
            slot_id=slot.id,
            commission_order_id=order.id,
            channel_slug=channel.slug,
            scheduled_for=scheduled_at,
            digest="3" * 64,
        ),
    )
    await bus.approve_dailies(
        human,
        SubmitDailiesDecisionCmd(
            dailies_review_id=review.id,
            decision=DailiesDecision.APPROVED,
            approve_first_five=True,
        ),
    )
    delivery = await bus.schedule_delivery(
        agent,
        ScheduleDeliveryCmd(
            slot_id=slot.id,
            social_account_id=account.id,
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            idempotency_key="del-rw-1",
            title="How Geothermal Power Scales",
        ),
        dailies_review_id=review.id,
    )

    first_dispatch = await worker.dispatch_delivery(delivery.id, now=now)
    assert first_dispatch.status == DispatchStatus.DISPATCHED
    assert first_dispatch.remote_post_id == "youtube-remote-1"

    # Attach an undeleted R2 transit object to verify recall cleans it up.
    clip = tmp_path / "recall_clip.mp4"
    clip.write_bytes(b"recall-media-bytes")
    staged = r2_store.stage_file(clip, delivery_id=delivery.id, now=now)
    async with UnitOfWork(sessionmaker) as uow:
        await persist_staged_record(uow.transit, staged)
        await uow.commit()

    # 1. Failed remote delete MUST raise DeleteFailedError, persist DELETE_FAILED, and block slot.
    publisher.delete_returns_false = True
    with pytest.raises(DeleteFailedError, match="upstream delete error"):
        await worker.execute_atomic_recall(
            delivery.id,
            reason="fix audio level",
            delete_remote=True,
            now=now,
        )

    blocked = await worker.dispatch_delivery(delivery.id, now=now)
    assert blocked.status == DispatchStatus.BLOCKED_DELETE_FAILED
    assert len(publisher.published) == 1

    # 2. Zombie remote post (delete claims True, status still reports exists=True) MUST fail closed.
    publisher.delete_returns_false = False
    publisher.zombie_after_delete = True
    with pytest.raises(DeleteFailedError, match="still exists"):
        await worker.execute_atomic_recall(
            delivery.id,
            reason="retry after zombie",
            delete_remote=True,
            now=now,
        )
    pre_check = await worker.verify_remote_absent(delivery.id, now=now)
    assert pre_check.verified_zero_duplicates is False
    assert pre_check.has_delete_failed is True
    assert pre_check.live_duplicate_count >= 1

    # 3. Clean remote delete + absence confirmation succeeds with 0 live duplicates & cleans R2!
    publisher.zombie_after_delete = False
    verified = await worker.execute_atomic_recall(
        delivery.id,
        reason="clean recall",
        delete_remote=True,
        now=now,
    )
    assert verified.verified_zero_duplicates is True
    assert verified.remote_absent is True
    assert verified.active_db_deliveries == 0
    assert verified.live_duplicate_count == 0
    assert verified.cleaned_r2_keys == (staged.r2_key,)
    assert r2_store.object_exists(staged.r2_key) is False

    async with sessionmaker() as session:
        slot_row = await session.get(SlotRow, slot.id)
        assert slot_row is not None
        assert slot_row.hold_state == SlotHoldState.REWORKING.value
        assert slot_row.scheduled_for == scheduled_at

    # 4. Replacement delivery on same (slot_id, platform) now dispatches cleanly.
    replacement = await bus.schedule_delivery(
        agent,
        ScheduleDeliveryCmd(
            slot_id=slot.id,
            social_account_id=account.id,
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            idempotency_key="del-rw-2",
            title="How Geothermal Power Scales (Fixed)",
        ),
        dailies_review_id=review.id,
    )
    second_dispatch = await worker.dispatch_delivery(replacement.id, now=now)
    assert second_dispatch.status == DispatchStatus.DISPATCHED
    assert second_dispatch.remote_post_id == "youtube-remote-2"
    assert len(publisher.published) == 2


@pytest.mark.asyncio
async def test_pg19_r2_transit_persistence_immediate_cleanup_expiry_and_zero_signed_url_in_logs(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging("INFO")
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    bus = SocialCommandBus(sessionmaker, cipher=cipher)
    human = _human_actor()
    agent = _agent_actor()

    sig_marker = "NEVER_LOG_THIS_PG19_R2_SIGNATURE_9999"
    mock_s3 = _MockR2S3(sig_marker=sig_marker)
    r2_store = R2TransitStore(
        bucket="lumen-pg19-transit",
        s3_client=mock_s3,
        default_ttl_seconds=300,
    )
    publisher = _FakeDirectPublisher()
    registry = PluginRegistry()
    registry.register(publisher)
    worker = ReactiveDispatchWorker(
        sessionmaker,
        registry=registry,
        cipher=cipher,
        transit_store=r2_store,
    )

    t0 = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    video_path = tmp_path / "reel_final.mp4"
    video_bytes = b"\x00\x00\x00\x18ftypmp42pg19-transit-media"
    video_path.write_bytes(video_bytes)

    channel = await bus.create_channel(
        agent,
        CreateChannelCmd(
            slug="r2-ig",
            display_name="R2 IG",
            publisher_backend=PublisherBackend.DIRECT,
        ),
    )
    await bus.approve_launch(human, ApproveChannelLaunchCmd(channel_id=channel.id, approved=True))
    account = await bus.link_social_account(
        human,
        channel_id=channel.id,
        platform=Platform.INSTAGRAM,
        provider=Provider.META,
        external_account_id="ig_r2_acct",
        display_name="R2 IG",
        oauth_app_key="meta-app-r2",
        credentials={"access_token": "ig-secret-tok"},
    )
    slot = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="slot-r2-1",
            scheduled_for=t0 + timedelta(hours=8),
            target_platforms=[Platform.INSTAGRAM],
        ),
    )
    order = await bus.commission_slot(
        agent, CommissionSlotCmd(slot_id=slot.id, idempotency_key="comm-r2-1")
    )
    review = await bus.receive_commission_delivery(
        agent,
        commission_order_id=order.id,
        card=_make_card(
            slot_id=slot.id,
            commission_order_id=order.id,
            channel_slug=channel.slug,
            scheduled_for=slot.scheduled_for,
            platform=Platform.INSTAGRAM,
            post_type=PostType.INSTAGRAM_REEL,
            digest="4" * 64,
        ),
    )
    await bus.approve_dailies(
        human,
        SubmitDailiesDecisionCmd(
            dailies_review_id=review.id,
            decision=DailiesDecision.APPROVED,
            approve_first_five=True,
        ),
    )
    delivery = await bus.schedule_delivery(
        agent,
        ScheduleDeliveryCmd(
            slot_id=slot.id,
            social_account_id=account.id,
            platform=Platform.INSTAGRAM,
            post_type=PostType.INSTAGRAM_REEL,
            idempotency_key="del-r2-1",
            text="Geothermal reel caption",
        ),
        dailies_review_id=review.id,
    )

    # Attach local_media_paths so ReactiveDispatchWorker stages in R2 -> PG19 -> cleanup.
    async with sessionmaker() as session, session.begin():
        d_row = await session.get(DeliveryRow, delivery.id)
        assert d_row is not None
        d_row.payload_json = {**d_row.payload_json, "local_media_paths": [str(video_path)]}

    outcome = await worker.dispatch_delivery(delivery.id, now=t0)
    assert outcome.status == DispatchStatus.DISPATCHED
    assert len(outcome.cleaned_r2_keys) == 1
    staged_key = outcome.cleaned_r2_keys[0]

    # Publisher received transient presigned URL, then R2 object was immediately deleted & marked.
    req_sent, _creds_sent, urls_sent = publisher.published[0]
    assert staged_key in req_sent.r2_keys
    assert urls_sent is not None and staged_key in urls_sent
    assert sig_marker in urls_sent[staged_key]
    assert r2_store.object_exists(staged_key) is False

    async with sessionmaker() as session:
        t_rows = list(
            (
                await session.execute(
                    select(R2TransitObjectRow).where(R2TransitObjectRow.r2_key == staged_key)
                )
            )
            .scalars()
            .all()
        )
        assert len(t_rows) == 1
        assert t_rows[0].delivery_id == delivery.id
        assert t_rows[0].content_sha256 == hashlib.sha256(video_bytes).hexdigest()
        assert t_rows[0].size_bytes == len(video_bytes)
        assert t_rows[0].deleted_at is not None

    # Test publish failure containing signed URL: cleans up R2 AND scrubs URL from DB & logs!
    slot_fail = await bus.open_slot(
        agent,
        CreateSlotCmd(
            channel_id=channel.id,
            slot_key="slot-r2-fail",
            scheduled_for=t0 + timedelta(hours=10),
            target_platforms=[Platform.INSTAGRAM],
        ),
    )
    order_fail = await bus.commission_slot(
        agent, CommissionSlotCmd(slot_id=slot_fail.id, idempotency_key="comm-r2-fail")
    )
    review_fail = await bus.receive_commission_delivery(
        agent,
        commission_order_id=order_fail.id,
        card=_make_card(
            slot_id=slot_fail.id,
            commission_order_id=order_fail.id,
            channel_slug=channel.slug,
            scheduled_for=slot_fail.scheduled_for,
            platform=Platform.INSTAGRAM,
            post_type=PostType.INSTAGRAM_REEL,
            digest="5" * 64,
        ),
    )
    await bus.approve_dailies(
        human,
        SubmitDailiesDecisionCmd(
            dailies_review_id=review_fail.id,
            decision=DailiesDecision.APPROVED,
            approve_first_five=True,
        ),
    )
    deliv_fail = await bus.schedule_delivery(
        agent,
        ScheduleDeliveryCmd(
            slot_id=slot_fail.id,
            social_account_id=account.id,
            platform=Platform.INSTAGRAM,
            post_type=PostType.INSTAGRAM_REEL,
            idempotency_key="del-r2-fail",
            text="Geothermal reel fail test",
        ),
        dailies_review_id=review_fail.id,
    )
    async with sessionmaker() as session, session.begin():
        f_row = await session.get(DeliveryRow, deliv_fail.id)
        assert f_row is not None
        f_row.payload_json = {**f_row.payload_json, "local_media_paths": [str(video_path)]}

    publisher.fail_publish_with_url = True
    failed_outcome = await worker.dispatch_delivery(deliv_fail.id, now=t0)
    assert failed_outcome.status == DispatchStatus.FAILED
    assert len(failed_outcome.cleaned_r2_keys) == 1
    assert r2_store.object_exists(failed_outcome.cleaned_r2_keys[0]) is False
    assert sig_marker not in failed_outcome.detail
    assert "private-r2-int.example" not in failed_outcome.detail

    # Real PG19 stale transit expiration sweep.
    stale_obj = r2_store.stage_bytes(b"stale", filename="stale.jpg", ttl_seconds=60, now=t0)
    fresh_obj = r2_store.stage_bytes(b"fresh", filename="fresh.jpg", ttl_seconds=600, now=t0)
    async with UnitOfWork(sessionmaker) as uow:
        await persist_staged_record(uow.transit, stale_obj)
        await persist_staged_record(uow.transit, fresh_obj)
        await uow.commit()

    sweep = await worker.expire_stale_transit_objects(now=t0 + timedelta(seconds=120))
    assert sweep.cleaned_keys == (stale_obj.r2_key,)
    assert sweep.failed == {}
    assert r2_store.object_exists(stale_obj.r2_key) is False
    assert r2_store.object_exists(fresh_obj.r2_key) is True

    # Audit PG19 deliveries/events AND structlog stdout: ZERO signed URLs or tokens anywhere!
    async with sessionmaker() as session:
        all_deliveries = list((await session.execute(select(DeliveryRow))).scalars().all())
        all_events = list((await session.execute(select(EventRow))).scalars().all())
        for d in all_deliveries:
            assert sig_marker not in (d.last_error or "")
            assert "private-r2-int.example" not in (d.last_error or "")
            assert sig_marker not in json.dumps(d.payload_json)
        for ev in all_events:
            dumped = json.dumps(ev.payload_json)
            assert sig_marker not in dumped
            assert "private-r2-int.example" not in dumped

    logs_out = capsys.readouterr().out
    assert logs_out.strip() != ""
    for line in logs_out.strip().splitlines():
        record = json.loads(line)
        assert "presigned_url" not in record
    assert sig_marker not in logs_out
    assert "X-Amz-Signature" not in logs_out
    assert "AKIA_INT_SECRET" not in logs_out
    assert "private-r2-int.example" not in logs_out
