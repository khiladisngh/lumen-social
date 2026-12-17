from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from lumen_social.domain.types import (
    ActorKind,
    CycleKind,
    DailiesDecision,
    DeliveryState,
    Platform,
    PostType,
    Provider,
    PublisherBackend,
    SlotHoldState,
)
from lumen_social.infra.config import Settings
from lumen_social.infra.crypto import TokenCipher
from lumen_social.infra.db.engine import create_sync_engine_and_sessionmaker
from lumen_social.infra.db.models import ALL_SOCIAL_TABLES
from lumen_social.infra.db.repositories import SyncUnitOfWork, UnitOfWork

EXPECTED_TABLES = set(ALL_SOCIAL_TABLES)

EXPECTED_INDEXES = {
    "uq_deliveries_active_slot_platform",
    "ix_deliveries_state_scheduled",
    "ix_slots_hold_scheduled",
    "ix_r2_transit_active_expires",
    "ix_analytics_snapshots_channel_captured",
    "ix_events_entity",
}


def test_0002_migration_up_down_head(alembic_config: Config, pg_settings: Settings) -> None:
    command.upgrade(alembic_config, "0002_social_network")
    command.downgrade(alembic_config, "0001_baseline")

    sync_engine = create_engine(pg_settings.database_url.get_secret_value())
    try:
        with sync_engine.connect() as conn:
            rows = conn.execute(text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'"))
            remaining = {row[0] for row in rows.all()}
            assert EXPECTED_TABLES.isdisjoint(remaining)
    finally:
        sync_engine.dispose()

    command.upgrade(alembic_config, "head")


@pytest.mark.asyncio
async def test_all_16_tables_and_indexes_exist_in_pg19(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
) -> None:
    _engine, sessionmaker = pg_db
    async with sessionmaker() as session:
        rows = await session.execute(
            text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        )
        present = {row[0] for row in rows.all()}
        assert len(EXPECTED_TABLES) == 16
        assert EXPECTED_TABLES.issubset(present)

        idx_rows = await session.execute(
            text("SELECT indexname FROM pg_indexes WHERE schemaname = 'public'")
        )
        indexes = {row[0] for row in idx_rows.all()}
        assert EXPECTED_INDEXES.issubset(indexes)


@pytest.mark.asyncio
async def test_partial_unique_deliveries_active_slot_platform(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    scheduled_at = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)

    async with UnitOfWork(sessionmaker) as uow:
        channel = await uow.channels.create(
            slug="pointstat",
            display_name="Pointstat",
            niche="data-stories",
            publisher_backend=PublisherBackend.DIRECT,
        )
        slot = await uow.slots.create_slot(
            channel_id=channel.id,
            slot_key="2026-12-20-slot-1",
            scheduled_for=scheduled_at,
            target_platforms=[Platform.YOUTUBE, Platform.INSTAGRAM],
        )
        yt_account = await uow.accounts.create(
            channel_id=channel.id,
            platform=Platform.YOUTUBE,
            provider=Provider.GOOGLE,
            external_account_id="UC_test_pointstat_001",
            display_name="Pointstat",
            encrypted_credentials=cipher.encrypt('{"refresh_token":"tok-yt-1"}'),
        )
        ig_account = await uow.accounts.create(
            channel_id=channel.id,
            platform=Platform.INSTAGRAM,
            provider=Provider.META,
            external_account_id="IG_test_pointstat_001",
            display_name="Pointstat IG",
            encrypted_credentials=cipher.encrypt('{"access_token":"tok-ig-1"}'),
        )
        first_yt = await uow.deliveries.create(
            slot_id=slot.id,
            channel_id=channel.id,
            social_account_id=yt_account.id,
            publisher_backend=PublisherBackend.DIRECT,
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            idempotency_key="del-yt-1",
            state=DeliveryState.SCHEDULED,
            scheduled_for=scheduled_at,
            title="Battery Prices 2010-2026",
        )
        # Different platform on the same slot is allowed.
        await uow.deliveries.create(
            slot_id=slot.id,
            channel_id=channel.id,
            social_account_id=ig_account.id,
            publisher_backend=PublisherBackend.DIRECT,
            platform=Platform.INSTAGRAM,
            post_type=PostType.INSTAGRAM_REEL,
            idempotency_key="del-ig-1",
            state=DeliveryState.QUEUED,
            scheduled_for=scheduled_at,
        )
        await uow.commit()

    # Verify Fernet BYTEA credential roundtrip.
    async with UnitOfWork(sessionmaker) as uow:
        loaded_acc = await uow.accounts.get(yt_account.id)
        assert loaded_acc is not None
        assert isinstance(loaded_acc.encrypted_credentials, bytes)
        assert cipher.decrypt(loaded_acc.encrypted_credentials) == '{"refresh_token":"tok-yt-1"}'

    # Simultaneous active delivery on same (slot_id, platform) MUST fail closed.
    with pytest.raises(IntegrityError):
        async with UnitOfWork(sessionmaker) as uow:
            await uow.deliveries.create(
                slot_id=slot.id,
                channel_id=channel.id,
                social_account_id=yt_account.id,
                publisher_backend=PublisherBackend.DIRECT,
                platform=Platform.YOUTUBE,
                post_type=PostType.YOUTUBE_SHORT,
                idempotency_key="del-yt-duplicate-active",
                state=DeliveryState.QUEUED,
                scheduled_for=scheduled_at,
            )
            await uow.commit()

    # Marking original delivery RECALLED frees the partial unique index for a replacement row.
    async with UnitOfWork(sessionmaker) as uow:
        await uow.deliveries.update_state(first_yt.id, DeliveryState.RECALLED)
        replacement = await uow.deliveries.create(
            slot_id=slot.id,
            channel_id=channel.id,
            social_account_id=yt_account.id,
            publisher_backend=PublisherBackend.DIRECT,
            platform=Platform.YOUTUBE,
            post_type=PostType.YOUTUBE_SHORT,
            idempotency_key="del-yt-replacement",
            state=DeliveryState.SCHEDULED,
            scheduled_for=scheduled_at,
            title="Battery Prices 2010-2026 (v2)",
        )
        await uow.commit()

    async with UnitOfWork(sessionmaker) as uow:
        active = await uow.deliveries.get_active_for_slot_platform(slot.id, Platform.YOUTUBE)
        assert active is not None
        assert active.id == replacement.id
        all_rows = await uow.deliveries.list_for_slot(slot.id)
        assert len(all_rows) == 3


@pytest.mark.asyncio
async def test_core_repos_unique_constraints_t6h_query_and_sync_reads(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _engine, sessionmaker = pg_db
    cipher = TokenCipher(pg_settings.fernet_key)
    now = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)

    async with UnitOfWork(sessionmaker) as uow:
        ch = await uow.channels.create(slug="spacecount", display_name="Spacecount")
        recipe = await uow.channels.create_format_recipe(
            channel_id=ch.id,
            slug="bar-race-short",
            display_name="Bar Race Short",
            format_kind="short",
        )
        await uow.channels.add_recipe_step(
            recipe_id=recipe.id,
            step_key="render",
            step_order=1,
            studio_slug="faceless-data",
            studio_rev_num=1,
        )
        entity = await uow.bibles.create_entity(
            channel_id=ch.id,
            entity_kind="brand",
            slug="tokens",
            display_name="Brand Tokens",
        )
        bver = await uow.bibles.create_version(
            entity_id=entity.id,
            version_num=await uow.bibles.next_version_num(entity.id),
            uri="lumen://bible/spacecount/brand/tokens@v1",
            content_sha256="a" * 64,
            payload_json={"palette": "obsidian"},
            created_by_actor="operator-1",
        )
        await uow.bibles.set_active_version(entity.id, bver.id)

        cycle = await uow.slots.create_cycle(
            channel_id=ch.id,
            cycle_kind=CycleKind.SLATE,
            title="Week 51",
            starts_at=now,
            ends_at=now + timedelta(days=7),
        )
        open_soon = await uow.slots.create_slot(
            channel_id=ch.id,
            cycle_id=cycle.id,
            recipe_id=recipe.id,
            slot_key="w51-open",
            scheduled_for=now + timedelta(hours=3),
            target_platforms=[Platform.YOUTUBE],
            hold_state=SlotHoldState.OPEN,
        )
        await uow.slots.create_slot(
            channel_id=ch.id,
            cycle_id=cycle.id,
            recipe_id=recipe.id,
            slot_key="w51-commissioned",
            scheduled_for=now + timedelta(hours=2),
            target_platforms=[Platform.YOUTUBE],
            hold_state=SlotHoldState.COMMISSIONED,
        )
        comm = await uow.commissions.create(
            slot_id=open_soon.id,
            channel_id=ch.id,
            idempotency_key="comm-spacecount-1",
            brief_json={"topic": "Orbital launches 2026"},
        )
        await uow.commissions.record_deliverable(
            comm.id,
            deliverable_version=1,
            deliverable_digest_sha256="c" * 64,
            deliverable_json={"title": "Orbital Launches 2026"},
            cost_usd=Decimal("0.125000"),
        )
        review = await uow.dailies.create_review(
            slot_id=open_soon.id,
            commission_order_id=comm.id,
            deliverable_version=1,
            deliverable_digest_sha256="c" * 64,
            card_payload_json={"episode_title": "Orbital Launches 2026"},
        )
        await uow.dailies.record_decision(
            review.id,
            decision=DailiesDecision.APPROVED,
            reviewer_actor_id="operator-1",
            first_five_approved=True,
        )
        acc = await uow.accounts.create(
            channel_id=ch.id,
            platform=Platform.YOUTUBE,
            provider=Provider.GOOGLE,
            external_account_id="UC_spacecount_test",
            display_name="Spacecount",
            encrypted_credentials=cipher.encrypt('{"token":"enc"}'),
        )
        b1 = await uow.quotas.increment_bucket(
            oauth_app_key="google-main",
            bucket_date_pt=date(2026, 12, 20),
            bucket_name="yt_uploads",
            delta=1,
            limit_count=100,
        )
        assert b1.used_count == 1
        b2 = await uow.quotas.increment_bucket(
            oauth_app_key="google-main",
            bucket_date_pt=date(2026, 12, 20),
            bucket_name="yt_uploads",
            delta=2,
            limit_count=100,
        )
        assert b2.used_count == 3
        fetched_bucket = await uow.quotas.get_bucket(
            oauth_app_key="google-main",
            bucket_date_pt=date(2026, 12, 20),
            bucket_name="yt_uploads",
        )
        assert fetched_bucket is not None
        assert fetched_bucket.used_count == 3

        await uow.transit.create(
            r2_key="transit/2026/ep1.mp4",
            content_sha256="d" * 64,
            content_type="video/mp4",
            size_bytes=4096,
            expires_at=now - timedelta(minutes=5),
        )
        await uow.analytics.record_snapshot(
            channel_id=ch.id,
            platform=Platform.YOUTUBE,
            remote_post_id="vid_999",
            captured_at=now,
            views=12000,
            likes=800,
        )
        await uow.comments.create_thread(
            channel_id=ch.id,
            social_account_id=acc.id,
            platform=Platform.YOUTUBE,
            remote_thread_id="thread_001",
            remote_post_id="vid_999",
            comment_text="Great chart!",
            author_name="viewer1",
        )
        ev = await uow.events.append(
            correlation_id="corr-s2-1",
            actor_kind=ActorKind.HUMAN,
            actor_id="operator-1",
            event_type="dailies.approved",
            entity_type="dailies_review",
            entity_id=review.id,
            payload_json={"decision": "approved"},
        )
        assert ev.seq >= 1
        await uow.commit()

    # T-6h cutoff query returns ONLY the OPEN slot, never the COMMISSIONED slot.
    async with UnitOfWork(sessionmaker) as uow:
        releasable = await uow.slots.list_open_slots_within_cutoff(now + timedelta(hours=6))
        assert [s.slot_key for s in releasable] == ["w51-open"]
        expired = await uow.transit.list_expired_undeleted(now)
        assert [obj.r2_key for obj in expired] == ["transit/2026/ep1.mp4"]

    # Duplicate bible_versions URI fails closed.
    with pytest.raises(IntegrityError):
        async with UnitOfWork(sessionmaker) as uow:
            await uow.bibles.create_version(
                entity_id=entity.id,
                version_num=2,
                uri="lumen://bible/spacecount/brand/tokens@v1",
                content_sha256="e" * 64,
                payload_json={},
                created_by_actor="operator-1",
            )
            await uow.commit()

    # SyncUnitOfWork reads committed state cleanly.
    sync_engine, sync_factory = create_sync_engine_and_sessionmaker(pg_settings)
    try:
        with SyncUnitOfWork(sync_factory) as suow:
            found = suow.reads.get_channel_by_slug("spacecount")
            assert found is not None
            assert len(suow.reads.list_slots(found.id)) == 2
            assert len(suow.reads.list_events_after(0)) >= 1
    finally:
        sync_engine.dispose()


@pytest.mark.asyncio
async def test_unit_of_work_rolls_back_on_exception(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
) -> None:
    _engine, sessionmaker = pg_db
    with pytest.raises(RuntimeError, match="boom"):
        async with UnitOfWork(sessionmaker) as uow:
            await uow.channels.create(
                slug="rolled-back-ch",
                display_name="Should Roll Back",
            )
            raise RuntimeError("boom")

    async with UnitOfWork(sessionmaker) as uow:
        found = await uow.channels.get_by_slug("rolled-back-ch")
        assert found is None

    # Duplicate channel slug fails closed cleanly without leaving dirty state.
    async with UnitOfWork(sessionmaker) as uow:
        await uow.channels.create(slug="unique-ch", display_name="Unique")
        await uow.commit()

    with pytest.raises(IntegrityError):
        async with UnitOfWork(sessionmaker) as uow:
            await uow.channels.create(slug="unique-ch", display_name="Duplicate")
            await uow.commit()

    # Verify unknown lookup fails closed.
    async with UnitOfWork(sessionmaker) as uow:
        assert await uow.channels.get(uuid4()) is None
