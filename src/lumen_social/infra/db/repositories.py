from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Self
from uuid import UUID, uuid4

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session, sessionmaker

from lumen_social.domain.types import (
    AccountStatus,
    ActorKind,
    ChannelLifecycleState,
    CommentReplyStatus,
    CommissionOrderStatus,
    CycleKind,
    DailiesDecision,
    DeliveryState,
    Platform,
    PostType,
    Provider,
    PublisherBackend,
    SlotHoldState,
)
from lumen_social.infra.db.models import (
    AnalyticsSnapshotRow,
    BibleEntityRow,
    BibleVersionRow,
    ChannelFormatRecipeRow,
    ChannelRecipeStepRow,
    ChannelRow,
    CommentThreadRow,
    CommissionOrderRow,
    CycleRow,
    DailiesReviewRow,
    DeliveryRow,
    EventRow,
    QuotaBucketRow,
    R2TransitObjectRow,
    SlotRow,
    SocialAccountRow,
    utcnow,
)


class ChannelRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self,
        *,
        slug: str,
        display_name: str,
        niche: str = "",
        timezone: str = "Asia/Kolkata",
        lifecycle_state: ChannelLifecycleState = ChannelLifecycleState.INCUBATING,
        publisher_backend: PublisherBackend = PublisherBackend.POSTSYNCER,
        ai_disclosure_default: bool = False,
        draft_mode: bool = True,
        metadata_json: dict[str, Any] | None = None,
    ) -> ChannelRow:
        now = utcnow()
        row = ChannelRow(
            id=uuid4(),
            slug=slug,
            display_name=display_name,
            niche=niche,
            timezone=timezone,
            lifecycle_state=lifecycle_state.value,
            publisher_backend=publisher_backend.value,
            published_count=0,
            ai_disclosure_default=ai_disclosure_default,
            draft_mode=draft_mode,
            metadata_json=dict(metadata_json or {}),
            created_at=now,
            updated_at=now,
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def get(self, channel_id: UUID) -> ChannelRow | None:
        return await self._session.get(ChannelRow, channel_id)

    async def get_by_slug(self, slug: str) -> ChannelRow | None:
        stmt = select(ChannelRow).where(ChannelRow.slug == slug)
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def list_channels(self) -> list[ChannelRow]:
        stmt = select(ChannelRow).order_by(ChannelRow.created_at.asc())
        return list((await self._session.execute(stmt)).scalars().all())

    async def update_lifecycle(
        self,
        channel_id: UUID,
        state: ChannelLifecycleState,
        *,
        launch_approved_by: str | None = None,
        launch_approved_at: datetime | None = None,
    ) -> ChannelRow:
        row = await self._session.get(ChannelRow, channel_id, with_for_update=True)
        if row is None:
            raise LookupError(f"Unknown channel {channel_id}")
        row.lifecycle_state = state.value
        if launch_approved_by is not None:
            row.launch_approved_by = launch_approved_by
        if launch_approved_at is not None:
            row.launch_approved_at = launch_approved_at
        row.updated_at = utcnow()
        await self._session.flush()
        return row

    async def increment_published_count(self, channel_id: UUID) -> ChannelRow:
        row = await self._session.get(ChannelRow, channel_id, with_for_update=True)
        if row is None:
            raise LookupError(f"Unknown channel {channel_id}")
        row.published_count += 1
        row.updated_at = utcnow()
        await self._session.flush()
        return row

    async def create_format_recipe(
        self,
        *,
        channel_id: UUID,
        slug: str,
        display_name: str,
        format_kind: str,
        version_num: int = 1,
        config_json: dict[str, Any] | None = None,
    ) -> ChannelFormatRecipeRow:
        row = ChannelFormatRecipeRow(
            id=uuid4(),
            channel_id=channel_id,
            slug=slug,
            display_name=display_name,
            format_kind=format_kind,
            version_num=version_num,
            is_active=True,
            config_json=dict(config_json or {}),
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def add_recipe_step(
        self,
        *,
        recipe_id: UUID,
        step_key: str,
        step_order: int,
        studio_slug: str,
        studio_rev_num: int | None = None,
        depends_on: Sequence[str] = (),
        overrides_json: dict[str, Any] | None = None,
    ) -> ChannelRecipeStepRow:
        row = ChannelRecipeStepRow(
            id=uuid4(),
            recipe_id=recipe_id,
            step_key=step_key,
            step_order=step_order,
            studio_slug=studio_slug,
            studio_rev_num=studio_rev_num,
            depends_on=list(depends_on),
            overrides_json=dict(overrides_json or {}),
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def list_recipe_steps(self, recipe_id: UUID) -> list[ChannelRecipeStepRow]:
        stmt = (
            select(ChannelRecipeStepRow)
            .where(ChannelRecipeStepRow.recipe_id == recipe_id)
            .order_by(ChannelRecipeStepRow.step_order.asc())
        )
        return list((await self._session.execute(stmt)).scalars().all())


class BibleRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create_entity(
        self,
        *,
        channel_id: UUID,
        entity_kind: str,
        slug: str,
        display_name: str,
    ) -> BibleEntityRow:
        row = BibleEntityRow(
            id=uuid4(),
            channel_id=channel_id,
            entity_kind=entity_kind,
            slug=slug,
            display_name=display_name,
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def get_entity(
        self, channel_id: UUID, entity_kind: str, slug: str
    ) -> BibleEntityRow | None:
        stmt = select(BibleEntityRow).where(
            BibleEntityRow.channel_id == channel_id,
            BibleEntityRow.entity_kind == entity_kind,
            BibleEntityRow.slug == slug,
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def next_version_num(self, entity_id: UUID) -> int:
        stmt = select(func.coalesce(func.max(BibleVersionRow.version_num), 0)).where(
            BibleVersionRow.entity_id == entity_id
        )
        current_max = (await self._session.execute(stmt)).scalar_one()
        return int(current_max) + 1

    async def create_version(
        self,
        *,
        entity_id: UUID,
        version_num: int,
        uri: str,
        content_sha256: str,
        payload_json: dict[str, Any],
        created_by_actor: str,
    ) -> BibleVersionRow:
        row = BibleVersionRow(
            id=uuid4(),
            entity_id=entity_id,
            version_num=version_num,
            uri=uri,
            content_sha256=content_sha256,
            payload_json=dict(payload_json),
            created_by_actor=created_by_actor,
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def set_active_version(self, entity_id: UUID, version_id: UUID) -> None:
        entity = await self._session.get(BibleEntityRow, entity_id, with_for_update=True)
        if entity is None:
            raise LookupError(f"Unknown bible entity {entity_id}")
        entity.active_version_id = version_id
        await self._session.flush()

    async def get_version_by_uri(self, uri: str) -> BibleVersionRow | None:
        stmt = select(BibleVersionRow).where(BibleVersionRow.uri == uri)
        return (await self._session.execute(stmt)).scalar_one_or_none()


class SlotRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create_cycle(
        self,
        *,
        channel_id: UUID,
        cycle_kind: CycleKind,
        title: str,
        starts_at: datetime,
        ends_at: datetime | None = None,
        metadata_json: dict[str, Any] | None = None,
    ) -> CycleRow:
        row = CycleRow(
            id=uuid4(),
            channel_id=channel_id,
            cycle_kind=cycle_kind.value,
            title=title,
            status="open",
            starts_at=starts_at,
            ends_at=ends_at,
            metadata_json=dict(metadata_json or {}),
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def list_cycles(self, channel_id: UUID) -> list[CycleRow]:
        stmt = (
            select(CycleRow)
            .where(CycleRow.channel_id == channel_id)
            .order_by(CycleRow.starts_at.asc())
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def create_slot(
        self,
        *,
        channel_id: UUID,
        slot_key: str,
        scheduled_for: datetime,
        target_platforms: Sequence[Platform],
        cycle_id: UUID | None = None,
        recipe_id: UUID | None = None,
        hold_state: SlotHoldState = SlotHoldState.OPEN,
        metadata_json: dict[str, Any] | None = None,
    ) -> SlotRow:
        now = utcnow()
        row = SlotRow(
            id=uuid4(),
            channel_id=channel_id,
            cycle_id=cycle_id,
            recipe_id=recipe_id,
            slot_key=slot_key,
            scheduled_for=scheduled_for,
            hold_state=hold_state.value,
            target_platforms=[p.value for p in target_platforms],
            metadata_json=dict(metadata_json or {}),
            created_at=now,
            updated_at=now,
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def get_slot(self, slot_id: UUID) -> SlotRow | None:
        return await self._session.get(SlotRow, slot_id)

    async def get_slot_by_key(self, channel_id: UUID, slot_key: str) -> SlotRow | None:
        stmt = select(SlotRow).where(
            SlotRow.channel_id == channel_id,
            SlotRow.slot_key == slot_key,
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def list_slots(
        self,
        channel_id: UUID,
        *,
        hold_state: SlotHoldState | None = None,
    ) -> list[SlotRow]:
        stmt = select(SlotRow).where(SlotRow.channel_id == channel_id)
        if hold_state is not None:
            stmt = stmt.where(SlotRow.hold_state == hold_state.value)
        stmt = stmt.order_by(SlotRow.scheduled_for.asc())
        return list((await self._session.execute(stmt)).scalars().all())

    async def update_hold_state(
        self,
        slot_id: UUID,
        hold_state: SlotHoldState,
        *,
        active_commission_id: UUID | None = None,
    ) -> SlotRow:
        row = await self._session.get(SlotRow, slot_id, with_for_update=True)
        if row is None:
            raise LookupError(f"Unknown slot {slot_id}")
        row.hold_state = hold_state.value
        if active_commission_id is not None:
            row.active_commission_id = active_commission_id
        row.updated_at = utcnow()
        await self._session.flush()
        return row

    async def list_open_slots_within_cutoff(self, cutoff_before: datetime) -> list[SlotRow]:
        """Return only unshielded OPEN slots scheduled at or before the T-6h cutoff."""
        stmt = (
            select(SlotRow)
            .where(
                SlotRow.hold_state == SlotHoldState.OPEN.value,
                SlotRow.scheduled_for <= cutoff_before,
            )
            .order_by(SlotRow.scheduled_for.asc())
        )
        return list((await self._session.execute(stmt)).scalars().all())


class CommissionRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self,
        *,
        slot_id: UUID,
        channel_id: UUID,
        idempotency_key: str,
        brief_json: dict[str, Any],
        studio_order_id: UUID | None = None,
        status: CommissionOrderStatus = CommissionOrderStatus.SUBMITTED,
    ) -> CommissionOrderRow:
        existing = await self.get_by_idempotency_key(idempotency_key)
        if existing is not None:
            return existing
        now = utcnow()
        row = CommissionOrderRow(
            id=uuid4(),
            slot_id=slot_id,
            channel_id=channel_id,
            idempotency_key=idempotency_key,
            studio_order_id=studio_order_id,
            status=status.value,
            brief_json=dict(brief_json),
            deliverable_json={},
            cost_usd=Decimal("0"),
            created_at=now,
            updated_at=now,
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def get(self, commission_id: UUID) -> CommissionOrderRow | None:
        return await self._session.get(CommissionOrderRow, commission_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> CommissionOrderRow | None:
        stmt = select(CommissionOrderRow).where(
            CommissionOrderRow.idempotency_key == idempotency_key
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def record_deliverable(
        self,
        commission_id: UUID,
        *,
        deliverable_version: int,
        deliverable_digest_sha256: str,
        deliverable_json: dict[str, Any],
        cost_usd: Decimal = Decimal("0"),
    ) -> CommissionOrderRow:
        row = await self._session.get(CommissionOrderRow, commission_id, with_for_update=True)
        if row is None:
            raise LookupError(f"Unknown commission order {commission_id}")
        row.deliverable_version = deliverable_version
        row.deliverable_digest_sha256 = deliverable_digest_sha256
        row.deliverable_json = dict(deliverable_json)
        row.cost_usd = cost_usd.quantize(Decimal("0.000001"))
        row.status = CommissionOrderStatus.DELIVERED.value
        row.updated_at = utcnow()
        await self._session.flush()
        return row


class DailiesRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create_review(
        self,
        *,
        slot_id: UUID,
        commission_order_id: UUID,
        deliverable_version: int,
        deliverable_digest_sha256: str,
        card_payload_json: dict[str, Any],
    ) -> DailiesReviewRow:
        row = DailiesReviewRow(
            id=uuid4(),
            slot_id=slot_id,
            commission_order_id=commission_order_id,
            deliverable_version=deliverable_version,
            deliverable_digest_sha256=deliverable_digest_sha256,
            card_payload_json=dict(card_payload_json),
            decision=DailiesDecision.PENDING.value,
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def get(self, review_id: UUID) -> DailiesReviewRow | None:
        return await self._session.get(DailiesReviewRow, review_id)

    async def list_pending(self) -> list[DailiesReviewRow]:
        stmt = (
            select(DailiesReviewRow)
            .where(DailiesReviewRow.decision == DailiesDecision.PENDING.value)
            .order_by(DailiesReviewRow.created_at.asc())
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def record_decision(
        self,
        review_id: UUID,
        *,
        decision: DailiesDecision,
        reviewer_actor_id: str,
        reviewer_note: str = "",
        first_five_approved: bool = False,
        decided_at: datetime | None = None,
    ) -> DailiesReviewRow:
        row = await self._session.get(DailiesReviewRow, review_id, with_for_update=True)
        if row is None:
            raise LookupError(f"Unknown dailies review {review_id}")
        row.decision = decision.value
        row.reviewer_actor_id = reviewer_actor_id
        row.reviewer_note = reviewer_note
        row.first_five_approved = first_five_approved
        row.decided_at = decided_at or utcnow()
        await self._session.flush()
        return row


class SocialAccountRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self,
        *,
        channel_id: UUID,
        platform: Platform,
        provider: Provider,
        external_account_id: str,
        display_name: str,
        encrypted_credentials: bytes,
        handle: str = "",
        oauth_app_key: str = "",
        ai_disclosure_default: bool = False,
        status: AccountStatus = AccountStatus.CONNECTED,
        token_expires_at: datetime | None = None,
        metadata_json: dict[str, Any] | None = None,
    ) -> SocialAccountRow:
        now = utcnow()
        row = SocialAccountRow(
            id=uuid4(),
            channel_id=channel_id,
            platform=platform.value,
            provider=provider.value,
            external_account_id=external_account_id,
            display_name=display_name,
            handle=handle,
            oauth_app_key=oauth_app_key,
            encrypted_credentials=encrypted_credentials,
            status=status.value,
            ai_disclosure_default=ai_disclosure_default,
            token_expires_at=token_expires_at,
            metadata_json=dict(metadata_json or {}),
            created_at=now,
            updated_at=now,
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def get(self, account_id: UUID) -> SocialAccountRow | None:
        return await self._session.get(SocialAccountRow, account_id)

    async def list_for_channel(
        self, channel_id: UUID, *, platform: Platform | None = None
    ) -> list[SocialAccountRow]:
        stmt = select(SocialAccountRow).where(SocialAccountRow.channel_id == channel_id)
        if platform is not None:
            stmt = stmt.where(SocialAccountRow.platform == platform.value)
        stmt = stmt.order_by(SocialAccountRow.created_at.asc())
        return list((await self._session.execute(stmt)).scalars().all())

    async def update_status(
        self,
        account_id: UUID,
        status: AccountStatus,
        *,
        last_error: str | None = None,
    ) -> SocialAccountRow:
        row = await self._session.get(SocialAccountRow, account_id, with_for_update=True)
        if row is None:
            raise LookupError(f"Unknown social account {account_id}")
        row.status = status.value
        row.last_error = last_error
        row.last_checked_at = utcnow()
        row.updated_at = utcnow()
        await self._session.flush()
        return row


class DeliveryRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self,
        *,
        slot_id: UUID,
        channel_id: UUID,
        social_account_id: UUID,
        publisher_backend: PublisherBackend,
        platform: Platform,
        post_type: PostType,
        idempotency_key: str,
        state: DeliveryState = DeliveryState.QUEUED,
        dailies_review_id: UUID | None = None,
        scheduled_for: datetime | None = None,
        title: str = "",
        text_body: str = "",
        ai_disclosure_sent: bool = False,
        payload_json: dict[str, Any] | None = None,
    ) -> DeliveryRow:
        now = utcnow()
        row = DeliveryRow(
            id=uuid4(),
            slot_id=slot_id,
            channel_id=channel_id,
            social_account_id=social_account_id,
            dailies_review_id=dailies_review_id,
            publisher_backend=publisher_backend.value,
            platform=platform.value,
            post_type=post_type.value,
            idempotency_key=idempotency_key,
            state=state.value,
            scheduled_for=scheduled_for,
            title=title,
            text_body=text_body,
            ai_disclosure_sent=ai_disclosure_sent,
            payload_json=dict(payload_json or {}),
            created_at=now,
            updated_at=now,
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def get(self, delivery_id: UUID) -> DeliveryRow | None:
        return await self._session.get(DeliveryRow, delivery_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryRow | None:
        stmt = select(DeliveryRow).where(DeliveryRow.idempotency_key == idempotency_key)
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def get_active_for_slot_platform(
        self, slot_id: UUID, platform: Platform
    ) -> DeliveryRow | None:
        stmt = select(DeliveryRow).where(
            DeliveryRow.slot_id == slot_id,
            DeliveryRow.platform == platform.value,
            DeliveryRow.state.not_in((DeliveryState.RECALLED.value, DeliveryState.CANCELLED.value)),
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def list_for_slot(self, slot_id: UUID) -> list[DeliveryRow]:
        stmt = (
            select(DeliveryRow)
            .where(DeliveryRow.slot_id == slot_id)
            .order_by(DeliveryRow.created_at.asc())
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def update_state(
        self,
        delivery_id: UUID,
        state: DeliveryState,
        *,
        remote_post_id: str | None = None,
        remote_container_id: str | None = None,
        remote_url: str | None = None,
        published_at: datetime | None = None,
        last_error: str | None = None,
    ) -> DeliveryRow:
        row = await self._session.get(DeliveryRow, delivery_id, with_for_update=True)
        if row is None:
            raise LookupError(f"Unknown delivery {delivery_id}")
        row.state = state.value
        if remote_post_id is not None:
            row.remote_post_id = remote_post_id
        if remote_container_id is not None:
            row.remote_container_id = remote_container_id
        if remote_url is not None:
            row.remote_url = remote_url
        if published_at is not None:
            row.published_at = published_at
        if last_error is not None:
            row.last_error = last_error
        row.updated_at = utcnow()
        await self._session.flush()
        return row


class QuotaRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_bucket(
        self,
        *,
        oauth_app_key: str,
        bucket_date_pt: date,
        bucket_name: str,
    ) -> QuotaBucketRow | None:
        stmt = select(QuotaBucketRow).where(
            QuotaBucketRow.oauth_app_key == oauth_app_key,
            QuotaBucketRow.bucket_date_pt == bucket_date_pt,
            QuotaBucketRow.bucket_name == bucket_name,
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def increment_bucket(
        self,
        *,
        oauth_app_key: str,
        bucket_date_pt: date,
        bucket_name: str,
        delta: int,
        limit_count: int,
    ) -> QuotaBucketRow:
        now = utcnow()
        stmt = (
            pg_insert(QuotaBucketRow)
            .values(
                id=uuid4(),
                oauth_app_key=oauth_app_key,
                bucket_date_pt=bucket_date_pt,
                bucket_name=bucket_name,
                used_count=delta,
                limit_count=limit_count,
                updated_at=now,
            )
            .on_conflict_do_update(
                constraint="uq_quota_buckets_key",
                set_={
                    "used_count": QuotaBucketRow.used_count + delta,
                    "limit_count": limit_count,
                    "updated_at": now,
                },
            )
            .returning(QuotaBucketRow)
        )
        result = await self._session.execute(
            stmt,
            execution_options={"populate_existing": True},
        )
        return result.scalar_one()


class TransitRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self,
        *,
        r2_key: str,
        content_sha256: str,
        content_type: str,
        size_bytes: int,
        expires_at: datetime,
        delivery_id: UUID | None = None,
    ) -> R2TransitObjectRow:
        row = R2TransitObjectRow(
            id=uuid4(),
            r2_key=r2_key,
            delivery_id=delivery_id,
            content_sha256=content_sha256,
            content_type=content_type,
            size_bytes=size_bytes,
            expires_at=expires_at,
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def mark_deleted(self, r2_key: str, *, deleted_at: datetime | None = None) -> None:
        stmt = select(R2TransitObjectRow).where(R2TransitObjectRow.r2_key == r2_key)
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        if row is None:
            raise LookupError(f"Unknown R2 transit object {r2_key!r}")
        row.deleted_at = deleted_at or utcnow()
        await self._session.flush()

    async def list_expired_undeleted(self, now: datetime) -> list[R2TransitObjectRow]:
        stmt = (
            select(R2TransitObjectRow)
            .where(
                R2TransitObjectRow.deleted_at.is_(None),
                R2TransitObjectRow.expires_at <= now,
            )
            .order_by(R2TransitObjectRow.expires_at.asc())
        )
        return list((await self._session.execute(stmt)).scalars().all())


class AnalyticsRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def record_snapshot(
        self,
        *,
        channel_id: UUID,
        platform: Platform,
        remote_post_id: str,
        captured_at: datetime,
        delivery_id: UUID | None = None,
        views: int = 0,
        likes: int = 0,
        comments: int = 0,
        shares: int = 0,
        watch_time_sec: Decimal = Decimal("0"),
        estimated_revenue_usd: Decimal = Decimal("0"),
        extra_json: dict[str, Any] | None = None,
    ) -> AnalyticsSnapshotRow:
        row = AnalyticsSnapshotRow(
            id=uuid4(),
            channel_id=channel_id,
            delivery_id=delivery_id,
            platform=platform.value,
            remote_post_id=remote_post_id,
            captured_at=captured_at,
            views=views,
            likes=likes,
            comments=comments,
            shares=shares,
            watch_time_sec=watch_time_sec,
            estimated_revenue_usd=estimated_revenue_usd,
            extra_json=dict(extra_json or {}),
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def list_for_channel(
        self, channel_id: UUID, *, limit: int = 100
    ) -> list[AnalyticsSnapshotRow]:
        stmt = (
            select(AnalyticsSnapshotRow)
            .where(AnalyticsSnapshotRow.channel_id == channel_id)
            .order_by(AnalyticsSnapshotRow.captured_at.desc())
            .limit(limit)
        )
        return list((await self._session.execute(stmt)).scalars().all())


class CommentRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create_thread(
        self,
        *,
        channel_id: UUID,
        social_account_id: UUID,
        platform: Platform,
        remote_thread_id: str,
        remote_post_id: str,
        comment_text: str,
        author_name: str = "",
        delivery_id: UUID | None = None,
    ) -> CommentThreadRow:
        now = utcnow()
        row = CommentThreadRow(
            id=uuid4(),
            channel_id=channel_id,
            delivery_id=delivery_id,
            social_account_id=social_account_id,
            platform=platform.value,
            remote_thread_id=remote_thread_id,
            remote_post_id=remote_post_id,
            author_name=author_name,
            comment_text=comment_text,
            reply_status=CommentReplyStatus.OPEN.value,
            created_at=now,
            updated_at=now,
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def get(self, thread_id: UUID) -> CommentThreadRow | None:
        return await self._session.get(CommentThreadRow, thread_id)

    async def list_for_channel(
        self,
        channel_id: UUID,
        *,
        reply_status: CommentReplyStatus | None = None,
    ) -> list[CommentThreadRow]:
        stmt = select(CommentThreadRow).where(CommentThreadRow.channel_id == channel_id)
        if reply_status is not None:
            stmt = stmt.where(CommentThreadRow.reply_status == reply_status.value)
        stmt = stmt.order_by(CommentThreadRow.created_at.asc())
        return list((await self._session.execute(stmt)).scalars().all())


class EventRepo:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def append(
        self,
        *,
        correlation_id: str,
        actor_kind: ActorKind,
        actor_id: str,
        event_type: str,
        entity_type: str,
        entity_id: UUID,
        payload_json: dict[str, Any],
    ) -> EventRow:
        row = EventRow(
            correlation_id=correlation_id,
            actor_kind=actor_kind.value,
            actor_id=actor_id,
            event_type=event_type,
            entity_type=entity_type,
            entity_id=entity_id,
            payload_json=dict(payload_json),
        )
        self._session.add(row)
        await self._session.flush()
        return row

    async def list_after(self, after_seq: int = 0, *, limit: int = 100) -> list[EventRow]:
        stmt = (
            select(EventRow)
            .where(EventRow.seq > after_seq)
            .order_by(EventRow.seq.asc())
            .limit(limit)
        )
        return list((await self._session.execute(stmt)).scalars().all())


class UnitOfWork:
    """Async ACID unit of work bundling all core PG19 repositories for Lumen Social."""

    def __init__(self, sessionmaker_factory: async_sessionmaker[AsyncSession]) -> None:
        self._sessionmaker = sessionmaker_factory
        self.session: AsyncSession
        self.channels: ChannelRepo
        self.bibles: BibleRepo
        self.slots: SlotRepo
        self.commissions: CommissionRepo
        self.dailies: DailiesRepo
        self.accounts: SocialAccountRepo
        self.deliveries: DeliveryRepo
        self.quotas: QuotaRepo
        self.transit: TransitRepo
        self.analytics: AnalyticsRepo
        self.comments: CommentRepo
        self.events: EventRepo

    async def __aenter__(self) -> Self:
        self.session = self._sessionmaker()
        await self.session.__aenter__()
        self.channels = ChannelRepo(self.session)
        self.bibles = BibleRepo(self.session)
        self.slots = SlotRepo(self.session)
        self.commissions = CommissionRepo(self.session)
        self.dailies = DailiesRepo(self.session)
        self.accounts = SocialAccountRepo(self.session)
        self.deliveries = DeliveryRepo(self.session)
        self.quotas = QuotaRepo(self.session)
        self.transit = TransitRepo(self.session)
        self.analytics = AnalyticsRepo(self.session)
        self.comments = CommentRepo(self.session)
        self.events = EventRepo(self.session)
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        if exc_type is not None:
            await self.session.rollback()
        await self.session.close()

    async def commit(self) -> None:
        await self.session.commit()

    async def rollback(self) -> None:
        await self.session.rollback()


class SyncSocialReadRepo:
    """Lightweight synchronous read repository for CLI inspection and sync verification."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def get_channel_by_slug(self, slug: str) -> ChannelRow | None:
        stmt = select(ChannelRow).where(ChannelRow.slug == slug)
        return self._session.execute(stmt).scalar_one_or_none()

    def list_channels(self) -> list[ChannelRow]:
        stmt = select(ChannelRow).order_by(ChannelRow.created_at.asc())
        return list(self._session.execute(stmt).scalars().all())

    def list_slots(self, channel_id: UUID) -> list[SlotRow]:
        stmt = (
            select(SlotRow)
            .where(SlotRow.channel_id == channel_id)
            .order_by(SlotRow.scheduled_for.asc())
        )
        return list(self._session.execute(stmt).scalars().all())

    def list_deliveries_for_slot(self, slot_id: UUID) -> list[DeliveryRow]:
        stmt = (
            select(DeliveryRow)
            .where(DeliveryRow.slot_id == slot_id)
            .order_by(DeliveryRow.created_at.asc())
        )
        return list(self._session.execute(stmt).scalars().all())

    def list_events_after(self, after_seq: int = 0, *, limit: int = 100) -> list[EventRow]:
        stmt = (
            select(EventRow)
            .where(EventRow.seq > after_seq)
            .order_by(EventRow.seq.asc())
            .limit(limit)
        )
        return list(self._session.execute(stmt).scalars().all())


class SyncUnitOfWork:
    """Synchronous ACID unit of work for CLI commands and sync test verification."""

    def __init__(self, sessionmaker_factory: sessionmaker[Session]) -> None:
        self._sessionmaker = sessionmaker_factory
        self.session: Session
        self.reads: SyncSocialReadRepo

    def __enter__(self) -> Self:
        self.session = self._sessionmaker()
        self.reads = SyncSocialReadRepo(self.session)
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        if exc_type is not None:
            self.session.rollback()
        self.session.close()

    def commit(self) -> None:
        self.session.commit()

    def rollback(self) -> None:
        self.session.rollback()
