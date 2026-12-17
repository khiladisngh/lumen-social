from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, model_validator

from lumen_social.domain.types import Platform, require_strict_bool

SUNSET_MAX_DAYS_WITHOUT_MONETIZATION = 90
SUNSET_CONSECUTIVE_LOSS_MONTHS = 3


class SunsetReason(StrEnum):
    NONE = "none"
    NOT_TRENDING_TOWARD_MONETIZATION_90D = "not_trending_toward_monetization_90d"
    THREE_CONSECUTIVE_LOSS_MONTHS = "three_consecutive_loss_months"
    BOTH = "both"


class MonthlyPnL(BaseModel):
    """Single calendar month of channel revenue vs. production/operating spend."""

    model_config = ConfigDict(frozen=True)

    year_month: str = Field(pattern=r"^\d{4}-(0[1-9]|1[0-2])$")
    revenue_usd: Decimal = Field(ge=Decimal("0"))
    spend_usd: Decimal = Field(ge=Decimal("0"))

    @property
    def net_usd(self) -> Decimal:
        return self.revenue_usd - self.spend_usd

    @property
    def is_loss_month(self) -> bool:
        return self.spend_usd > self.revenue_usd


class SunsetEvaluation(BaseModel):
    """Pure outcome of applying the 90-day / 3-consecutive-loss-month sunset rule."""

    model_config = ConfigDict(frozen=True)

    recommend_sunset: bool
    reason: SunsetReason
    days_live: int
    trending_toward_monetization: bool
    consecutive_loss_months: int
    details: str


class AnalyticsSnapshotSpec(BaseModel):
    """Typed analytics measurement point for a published delivery or channel."""

    model_config = ConfigDict(frozen=True)

    platform: Platform
    remote_post_id: str = Field(min_length=1)
    captured_at: datetime
    views: int = Field(default=0, ge=0)
    likes: int = Field(default=0, ge=0)
    comments: int = Field(default=0, ge=0)
    shares: int = Field(default=0, ge=0)
    watch_time_sec: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    estimated_revenue_usd: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))

    @model_validator(mode="after")
    def _validate_captured_at(self) -> AnalyticsSnapshotSpec:
        if self.captured_at.tzinfo is None or self.captured_at.utcoffset() is None:
            raise ValueError("captured_at must be timezone-aware")
        return self


def evaluate_channel_sunset(
    *,
    days_live: int,
    trending_toward_monetization: bool,
    monthly_pnl: Sequence[MonthlyPnL] = (),
) -> SunsetEvaluation:
    """Evaluate whether a channel triggers the 90-day or 3-consecutive-loss-month sunset rule."""
    if isinstance(days_live, bool) or days_live < 0:
        raise ValueError("days_live must be a non-negative int")
    trending = require_strict_bool(
        trending_toward_monetization,
        field="trending_toward_monetization",
    )

    seen_months: set[str] = set()
    for entry in monthly_pnl:
        if entry.year_month in seen_months:
            raise ValueError(f"Duplicate year_month in monthly_pnl: {entry.year_month!r}")
        seen_months.add(entry.year_month)

    ordered = sorted(monthly_pnl, key=lambda item: item.year_month)
    consecutive_losses = 0
    for entry in reversed(ordered):
        if entry.is_loss_month:
            consecutive_losses += 1
        else:
            break

    hit_90d = days_live >= SUNSET_MAX_DAYS_WITHOUT_MONETIZATION and not trending
    hit_3mo_loss = consecutive_losses >= SUNSET_CONSECUTIVE_LOSS_MONTHS

    if hit_90d and hit_3mo_loss:
        return SunsetEvaluation(
            recommend_sunset=True,
            reason=SunsetReason.BOTH,
            days_live=days_live,
            trending_toward_monetization=trending,
            consecutive_loss_months=consecutive_losses,
            details=(
                f"Channel live {days_live} days without monetization trend and "
                f"{consecutive_losses} consecutive loss months."
            ),
        )
    if hit_90d:
        return SunsetEvaluation(
            recommend_sunset=True,
            reason=SunsetReason.NOT_TRENDING_TOWARD_MONETIZATION_90D,
            days_live=days_live,
            trending_toward_monetization=trending,
            consecutive_loss_months=consecutive_losses,
            details=f"Channel live {days_live} days (>= 90) and not trending toward monetization.",
        )
    if hit_3mo_loss:
        return SunsetEvaluation(
            recommend_sunset=True,
            reason=SunsetReason.THREE_CONSECUTIVE_LOSS_MONTHS,
            days_live=days_live,
            trending_toward_monetization=trending,
            consecutive_loss_months=consecutive_losses,
            details=(
                f"Channel spent more than it earned for {consecutive_losses} consecutive months."
            ),
        )
    return SunsetEvaluation(
        recommend_sunset=False,
        reason=SunsetReason.NONE,
        days_live=days_live,
        trending_toward_monetization=trending,
        consecutive_loss_months=consecutive_losses,
        details="Channel healthy under 90-day monetization and 3-month P&L rules.",
    )
