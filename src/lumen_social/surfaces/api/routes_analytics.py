from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Query
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import select

from lumen_social.domain.analytics import AnalyticsSnapshotSpec, MonthlyPnL
from lumen_social.domain.commands import ApprovePublicReplyCmd
from lumen_social.domain.publishing import current_pt_date
from lumen_social.domain.types import Platform, validate_strict_bool_field
from lumen_social.infra.db.models import CommentThreadRow, QuotaBucketRow, utcnow
from lumen_social.infra.db.repositories import UnitOfWork
from lumen_social.surfaces.api.deps import (
    ActorDep,
    BusDep,
    SessionmakerDep,
    raise_http_for_error,
)

router = APIRouter(prefix="/api/v1", tags=["analytics"])


class RecordSnapshotBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    channel_id: UUID
    delivery_id: UUID | None = None
    snapshot: AnalyticsSnapshotSpec
    extra_json: dict[str, Any] = Field(default_factory=dict)


class SunsetCandidatesBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    now: datetime | None = None
    monthly_pnl_by_channel: dict[UUID, list[MonthlyPnL]] | None = None
    monetization_trending_by_channel: dict[UUID, bool] | None = None

    @field_validator("monetization_trending_by_channel", mode="before")
    @classmethod
    def _strict_trending_map(cls, value: object) -> object:
        if value is None:
            return None
        if not isinstance(value, dict):
            raise ValueError("monetization_trending_by_channel must be an object")
        for key, raw_flag in value.items():
            validate_strict_bool_field(raw_flag, field=f"monetization_trending_by_channel[{key}]")
        return value


class QuotaCheckDebitBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    oauth_app_key: str = Field(min_length=1)
    bucket_name: str = Field(min_length=1)
    cost: int = Field(ge=0)
    debit: bool = True
    now: datetime | None = None
    limit_override: int | None = Field(default=None, ge=0)

    @field_validator("debit", mode="before")
    @classmethod
    def _strict_debit(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="debit")


class IngestCommentBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    channel_id: UUID
    social_account_id: UUID
    platform: Platform
    remote_thread_id: str = Field(min_length=1)
    remote_post_id: str = Field(min_length=1)
    comment_text: str = Field(min_length=1)
    author_name: str = ""
    delivery_id: UUID | None = None


class QueueReplyBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    draft_text: str = Field(min_length=1)


class ApproveReplyBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reply_text: str = Field(min_length=1)
    approved: bool

    @field_validator("approved", mode="before")
    @classmethod
    def _strict_approved(cls, value: object) -> bool:
        return validate_strict_bool_field(value, field="approved")


def _serialize_comment(row: CommentThreadRow) -> dict[str, object]:
    return {
        "id": str(row.id),
        "channel_id": str(row.channel_id),
        "social_account_id": str(row.social_account_id),
        "platform": row.platform,
        "remote_thread_id": row.remote_thread_id,
        "remote_post_id": row.remote_post_id,
        "author_name": row.author_name,
        "comment_text": row.comment_text,
        "reply_draft_text": row.reply_draft_text,
        "reply_status": row.reply_status,
        "approved_by_actor": row.approved_by_actor,
        "approved_at": row.approved_at.isoformat() if row.approved_at else None,
    }


@router.post("/analytics/snapshots", status_code=201)
async def record_analytics_snapshot(
    body: RecordSnapshotBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.record_analytics_snapshot(
            actor,
            channel_id=body.channel_id,
            snapshot=body.snapshot,
            delivery_id=body.delivery_id,
            extra_json=body.extra_json,
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return {
        "id": str(row.id),
        "channel_id": str(row.channel_id),
        "platform": row.platform,
        "remote_post_id": row.remote_post_id,
        "captured_at": row.captured_at.isoformat(),
        "views": row.views,
        "likes": row.likes,
        "comments": row.comments,
        "shares": row.shares,
        "estimated_revenue_usd": str(row.estimated_revenue_usd),
    }


@router.get("/analytics/summary")
async def get_analytics_summary(
    _actor: ActorDep,
    sessionmaker: SessionmakerDep,
    channel_id: Annotated[UUID, Query()],
) -> dict[str, object]:
    async with UnitOfWork(sessionmaker) as uow:
        channel = await uow.channels.get(channel_id)
        if channel is None:
            raise_http_for_error(LookupError(f"Unknown channel {channel_id}"))
        rows = await uow.analytics.list_for_channel(channel_id, limit=500)
    total_views = sum(r.views for r in rows)
    total_likes = sum(r.likes for r in rows)
    total_comments = sum(r.comments for r in rows)
    total_shares = sum(r.shares for r in rows)
    total_revenue = sum((r.estimated_revenue_usd for r in rows), Decimal("0"))
    return {
        "channel_id": str(channel_id),
        "slug": channel.slug,
        "lifecycle_state": channel.lifecycle_state,
        "snapshot_count": len(rows),
        "total_views": total_views,
        "total_likes": total_likes,
        "total_comments": total_comments,
        "total_shares": total_shares,
        "total_estimated_revenue_usd": str(total_revenue),
    }


@router.post("/analytics/sunset-candidates")
async def evaluate_sunset_candidates(
    actor: ActorDep,
    bus: BusDep,
    body: SunsetCandidatesBody | None = None,
) -> dict[str, object]:
    try:
        evals = await bus.evaluate_sunset_candidates(
            actor,
            now=body.now if body else None,
            monthly_pnl_by_channel=body.monthly_pnl_by_channel if body else None,
            monetization_trending_by_channel=(
                body.monetization_trending_by_channel if body else None
            ),
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return {
        "evaluations": {
            str(channel_id): ev.model_dump(mode="json") for channel_id, ev in evals.items()
        }
    }


@router.post("/quota/check-or-debit")
async def check_or_debit_quota(
    body: QuotaCheckDebitBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        result = await bus.check_or_debit_pt_quota(
            actor,
            oauth_app_key=body.oauth_app_key,
            bucket_name=body.bucket_name,
            cost=body.cost,
            debit=body.debit,
            now=body.now,
            limit_override=body.limit_override,
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return result.model_dump(mode="json")


@router.get("/quota/summary")
async def get_quota_summary(
    _actor: ActorDep,
    sessionmaker: SessionmakerDep,
    now: Annotated[datetime | None, Query()] = None,
) -> dict[str, object]:
    pt_date = current_pt_date(now or utcnow())
    async with UnitOfWork(sessionmaker) as uow:
        stmt = (
            select(QuotaBucketRow)
            .where(QuotaBucketRow.bucket_date_pt == pt_date)
            .order_by(QuotaBucketRow.oauth_app_key.asc(), QuotaBucketRow.bucket_name.asc())
        )
        rows = list((await uow.session.execute(stmt)).scalars().all())
    return {
        "bucket_date_pt": pt_date.isoformat(),
        "buckets": [
            {
                "oauth_app_key": r.oauth_app_key,
                "bucket_name": r.bucket_name,
                "used": r.used_count,
                "limit": r.limit_count,
                "remaining": max(0, r.limit_count - r.used_count),
            }
            for r in rows
        ],
    }


@router.post("/comments/threads", status_code=201)
async def ingest_comment_thread(
    body: IngestCommentBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.ingest_comment_thread(
            actor,
            channel_id=body.channel_id,
            social_account_id=body.social_account_id,
            platform=body.platform,
            remote_thread_id=body.remote_thread_id,
            remote_post_id=body.remote_post_id,
            comment_text=body.comment_text,
            author_name=body.author_name,
            delivery_id=body.delivery_id,
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return _serialize_comment(row)


@router.post("/comments/{comment_thread_id}/queue-reply")
async def queue_comment_reply(
    comment_thread_id: UUID,
    body: QueueReplyBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.queue_comment_reply(
            actor,
            comment_thread_id=comment_thread_id,
            draft_text=body.draft_text,
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return _serialize_comment(row)


@router.post("/comments/{comment_thread_id}/approve-reply")
async def approve_comment_reply(
    comment_thread_id: UUID,
    body: ApproveReplyBody,
    actor: ActorDep,
    bus: BusDep,
) -> dict[str, object]:
    try:
        row = await bus.approve_comment_reply(
            actor,
            ApprovePublicReplyCmd(
                comment_thread_id=comment_thread_id,
                reply_text=body.reply_text,
                approved=body.approved,
            ),
        )
    except Exception as exc:
        raise_http_for_error(exc)
    return _serialize_comment(row)
