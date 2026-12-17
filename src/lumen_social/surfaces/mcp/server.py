from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Any
from uuid import UUID

from fastmcp import FastMCP
from fastmcp.server.auth import AccessToken, TokenVerifier, require_scopes
from fastmcp.server.dependencies import get_access_token
from fastmcp.server.providers import Provider
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumen_social.app.bus import SocialCommandBus
from lumen_social.domain.commands import (
    ApproveChannelLaunchCmd,
    ApprovePublicReplyCmd,
    CommissionSlotCmd,
    CreateChannelCmd,
    CreateSlotCmd,
    SubmitDailiesDecisionCmd,
    VerifiedActor,
    assert_human_gate,
)
from lumen_social.domain.types import (
    ActorKind,
    DailiesDecision,
    GateRejectedError,
    HumanGateScope,
    Platform,
    PublisherBackend,
    require_strict_bool,
)
from lumen_social.infra.auth.tokens import TokenService
from lumen_social.infra.db.repositories import UnitOfWork


class JwtTokenVerifier(TokenVerifier):
    """Verifies HS256 Lumen Social JWTs and projects caller scopes into FastMCP."""

    def __init__(self, tokens: TokenService) -> None:
        super().__init__()
        self._tokens = tokens

    async def verify_token(self, token: str) -> AccessToken | None:
        try:
            actor = self._tokens.verify_token(token)
        except GateRejectedError:
            return None
        return AccessToken(
            token=token,
            client_id=actor.actor_id,
            scopes=list(actor.scopes),
            subject=actor.actor_id,
            claims={"actor_kind": actor.actor_kind.value},
        )


def _actor_from_access_token(token: AccessToken | None) -> VerifiedActor:
    if token is None:
        raise GateRejectedError("Authentication required")
    raw_kind = str(token.claims.get("actor_kind", ActorKind.AGENT.value))
    return VerifiedActor(
        actor_id=token.client_id,
        actor_kind=ActorKind(raw_kind),
        scopes=frozenset(token.scopes),
    )


def create_mcp_server(
    bus_getter: Callable[[], SocialCommandBus],
    tokens: TokenService,
    sessionmaker_getter: Callable[[], async_sessionmaker[AsyncSession]] | None = None,
) -> FastMCP:
    """Create the mounted FastMCP server enforcing the 4-tool HumanGateScope wall."""
    mcp = FastMCP(
        name="lumen-social-mcp",
        version="0.1.0",
        auth=JwtTokenVerifier(tokens),
        mask_error_details=False,
    )

    @mcp.tool()
    async def list_channels() -> list[dict[str, object]]:
        """List registered Lumen Social channels."""
        rows = await bus_getter().list_channels()
        return [
            {
                "id": str(row.id),
                "slug": row.slug,
                "display_name": row.display_name,
                "lifecycle_state": row.lifecycle_state,
                "publisher_backend": row.publisher_backend,
                "published_count": row.published_count,
            }
            for row in rows
        ]

    @mcp.tool()
    async def create_channel(
        slug: str,
        display_name: str,
        niche: str = "",
        timezone: str = "Asia/Kolkata",
        publisher_backend: str = "postsyncer",
        ai_disclosure_default: bool = False,
        draft_mode: bool = True,
    ) -> dict[str, object]:
        """Create a new incubating channel identity."""
        actor = _actor_from_access_token(get_access_token())
        cmd = CreateChannelCmd(
            slug=slug,
            display_name=display_name,
            niche=niche,
            timezone=timezone,
            publisher_backend=PublisherBackend(publisher_backend),
            ai_disclosure_default=require_strict_bool(
                ai_disclosure_default, field="ai_disclosure_default"
            ),
            draft_mode=require_strict_bool(draft_mode, field="draft_mode"),
        )
        row = await bus_getter().create_channel(actor, cmd)
        return {"id": str(row.id), "slug": row.slug, "lifecycle_state": row.lifecycle_state}

    @mcp.tool()
    async def open_slot(
        channel_id: str,
        slot_key: str,
        scheduled_for: str,
        target_platforms: list[str],
    ) -> dict[str, object]:
        """Open a scheduled publishing slot on a channel."""
        actor = _actor_from_access_token(get_access_token())
        cmd = CreateSlotCmd(
            channel_id=UUID(channel_id),
            slot_key=slot_key,
            scheduled_for=datetime.fromisoformat(scheduled_for),
            target_platforms=[Platform(p) for p in target_platforms],
        )
        row = await bus_getter().open_slot(actor, cmd)
        return {
            "id": str(row.id),
            "slot_key": row.slot_key,
            "hold_state": row.hold_state,
            "scheduled_for": row.scheduled_for.isoformat(),
        }

    @mcp.tool()
    async def run_t6h_sweeper(now: str | None = None) -> dict[str, object]:
        """Release unshielded OPEN slots within T-6h while shielding active work."""
        actor = _actor_from_access_token(get_access_token())
        parsed_now = datetime.fromisoformat(now) if now else None
        released = await bus_getter().run_t6h_sweeper(actor, now=parsed_now)
        return {
            "released_count": len(released),
            "released_slot_keys": [row.slot_key for row in released],
        }

    @mcp.tool()
    async def commission_slot(
        slot_id: str,
        idempotency_key: str,
        brief: dict[str, Any] | None = None,
        requires_paid_spend: bool = False,
    ) -> dict[str, object]:
        """Commission a slot to Lumen Studio and shield it from T-6h release."""
        actor = _actor_from_access_token(get_access_token())
        cmd = CommissionSlotCmd(
            slot_id=UUID(slot_id),
            idempotency_key=idempotency_key,
            brief=dict(brief or {}),
            requires_paid_spend=require_strict_bool(
                requires_paid_spend, field="requires_paid_spend"
            ),
        )
        order = await bus_getter().commission_slot(actor, cmd)
        return {"id": str(order.id), "slot_id": str(order.slot_id), "status": order.status}

    @mcp.tool()
    async def list_pending_dailies() -> list[dict[str, object]]:
        """List pending Episode-Grouped Dailies cards (1 Card = 1 Post)."""
        if sessionmaker_getter is None:
            return []
        async with UnitOfWork(sessionmaker_getter()) as uow:
            rows = await uow.dailies.list_pending()
        return [
            {
                "id": str(row.id),
                "slot_id": str(row.slot_id),
                "commission_order_id": str(row.commission_order_id),
                "deliverable_version": row.deliverable_version,
                "decision": row.decision,
            }
            for row in rows
        ]

    @mcp.tool()
    async def check_or_debit_pt_quota(
        oauth_app_key: str,
        bucket_name: str,
        cost: int,
        debit: bool = False,
    ) -> dict[str, object]:
        """Check or debit a Pacific Time daily API quota bucket."""
        actor = _actor_from_access_token(get_access_token())
        res = await bus_getter().check_or_debit_pt_quota(
            actor,
            oauth_app_key=oauth_app_key,
            bucket_name=bucket_name,
            cost=cost,
            debit=require_strict_bool(debit, field="debit"),
        )
        return res.model_dump(mode="json")

    @mcp.tool()
    async def evaluate_sunset_candidates() -> dict[str, object]:
        """Evaluate channels against the 90-day and 3-consecutive-loss-month sunset rule."""
        actor = _actor_from_access_token(get_access_token())
        evals = await bus_getter().evaluate_sunset_candidates(actor)
        return {str(cid): ev.model_dump(mode="json") for cid, ev in evals.items()}

    @mcp.tool()
    async def queue_comment_reply(
        comment_thread_id: str,
        draft_text: str,
    ) -> dict[str, object]:
        """Draft a comment reply for human approval (never publishes publicly)."""
        actor = _actor_from_access_token(get_access_token())
        row = await bus_getter().queue_comment_reply(
            actor,
            comment_thread_id=UUID(comment_thread_id),
            draft_text=draft_text,
        )
        return {"id": str(row.id), "reply_status": row.reply_status}

    # ------------------------------------------------------------------
    # Human-Only Gate Tools (hidden from non-human tools/list & blocked on call)
    # ------------------------------------------------------------------

    @mcp.tool(auth=require_scopes(HumanGateScope.APPROVE_LAUNCH.value))
    async def approve_launch(
        channel_id: str,
        approved: bool,
        note: str = "",
    ) -> dict[str, object]:
        """Human-only gate to approve or reject a new channel launch."""
        actor = _actor_from_access_token(get_access_token())
        assert_human_gate(actor, HumanGateScope.APPROVE_LAUNCH)
        strict_approved = require_strict_bool(approved, field="approved")
        row = await bus_getter().approve_launch(
            actor,
            ApproveChannelLaunchCmd(
                channel_id=UUID(channel_id),
                approved=strict_approved,
                note=note,
            ),
        )
        return {
            "id": str(row.id),
            "lifecycle_state": row.lifecycle_state,
            "launch_approved_by": row.launch_approved_by,
        }

    @mcp.tool(auth=require_scopes(HumanGateScope.APPROVE_FIRST_FIVE.value))
    async def approve_first_five(
        channel_id: str,
        dailies_review_id: str,
        approved: bool,
        note: str = "",
    ) -> dict[str, object]:
        """Human-only gate to approve one of a channel's first five publishes."""
        actor = _actor_from_access_token(get_access_token())
        assert_human_gate(actor, HumanGateScope.APPROVE_FIRST_FIVE)
        strict_approved = require_strict_bool(approved, field="approved")
        channel, review = await bus_getter().approve_first_five(
            actor,
            channel_id=UUID(channel_id),
            dailies_review_id=UUID(dailies_review_id),
            approved=strict_approved,
            note=note,
        )
        return {
            "channel_id": str(channel.id),
            "lifecycle_state": channel.lifecycle_state,
            "published_count": channel.published_count,
            "first_five_approved": review.first_five_approved,
        }

    @mcp.tool(auth=require_scopes(HumanGateScope.APPROVE_DAILIES.value))
    async def approve_dailies(
        dailies_review_id: str,
        decision: str = "approved",
        note: str = "",
        approve_first_five: bool = False,
    ) -> dict[str, object]:
        """Human-only gate to approve, request changes on, or recall a Dailies Card."""
        actor = _actor_from_access_token(get_access_token())
        assert_human_gate(actor, HumanGateScope.APPROVE_DAILIES)
        strict_ff = require_strict_bool(approve_first_five, field="approve_first_five")
        row = await bus_getter().approve_dailies(
            actor,
            SubmitDailiesDecisionCmd(
                dailies_review_id=UUID(dailies_review_id),
                decision=DailiesDecision(decision),
                note=note,
                approve_first_five=strict_ff,
            ),
        )
        return {
            "id": str(row.id),
            "decision": row.decision,
            "first_five_approved": row.first_five_approved,
        }

    @mcp.tool(auth=require_scopes(HumanGateScope.PUBLIC_REPLY.value))
    async def approve_comment_reply(
        comment_thread_id: str,
        reply_text: str,
        approved: bool,
    ) -> dict[str, object]:
        """Human-only gate to approve or reject a public comment reply."""
        actor = _actor_from_access_token(get_access_token())
        assert_human_gate(actor, HumanGateScope.PUBLIC_REPLY)
        strict_approved = require_strict_bool(approved, field="approved")
        row = await bus_getter().approve_comment_reply(
            actor,
            ApprovePublicReplyCmd(
                comment_thread_id=UUID(comment_thread_id),
                reply_text=reply_text,
                approved=strict_approved,
            ),
        )
        return {
            "id": str(row.id),
            "reply_status": row.reply_status,
            "approved_by_actor": row.approved_by_actor,
        }

    return mcp


async def export_mcp_tool_contracts(mcp: FastMCP) -> list[dict[str, object]]:
    """Export all declared MCP tool contracts offline for schema snapshots."""
    tools = await Provider.list_tools(mcp)
    return [
        {
            "name": tool.name,
            "description": tool.description or "",
            "parameters": tool.parameters,
        }
        for tool in sorted(tools, key=lambda item: item.name)
    ]
