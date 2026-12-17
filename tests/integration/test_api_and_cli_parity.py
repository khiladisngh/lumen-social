from __future__ import annotations

import hashlib
import hmac
import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from typer.testing import CliRunner

from lumen_social.domain.types import HumanGateScope
from lumen_social.infra.auth.tokens import TokenService
from lumen_social.infra.config import Settings
from lumen_social.infra.db.models import DeliveryRow
from lumen_social.surfaces.api.main import create_app
from lumen_social.surfaces.cli.main import EXIT_OK
from lumen_social.surfaces.cli.main import app as cli_app


def _cli_env(settings: Settings) -> dict[str, str]:
    return {
        "LUMEN_SOCIAL_DATABASE_URL": settings.database_url.get_secret_value(),
        "LUMEN_SOCIAL_JWT_SECRET": settings.jwt_secret.get_secret_value(),
        "LUMEN_SOCIAL_FERNET_KEY": settings.fernet_key.get_secret_value(),
        "LUMEN_SOCIAL_WEBHOOK_SECRET": settings.webhook_secret.get_secret_value(),
        "LUMEN_SOCIAL_ENVIRONMENT": "test",
    }


def _sign(raw_body: bytes, secret: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


@pytest.mark.asyncio
async def test_commission_contract_v1_context_webhook_and_sse_stream(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _ = pg_db
    tokens = TokenService(pg_settings.jwt_secret)
    human_token = tokens.issue_human_token(
        "operator-primary",
        scopes=[s.value for s in HumanGateScope] + ["channels:write", "slots:write"],
    )
    agent_token = tokens.issue_agent_token(
        "planner-agent", scopes=["channels:write", "slots:write"]
    )
    secret = pg_settings.webhook_secret.get_secret_value()

    app = create_app(pg_settings)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        ch_res = await client.post(
            "/api/v1/channels",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={"slug": "pointstat", "display_name": "Pointstat", "niche": "data"},
        )
        assert ch_res.status_code == 201, ch_res.text
        channel_id = ch_res.json()["id"]

        bible_res = await client.post(
            f"/api/v1/channels/{channel_id}/bible",
            headers={"Authorization": f"Bearer {human_token}"},
            json={
                "entity_kind": "brand",
                "slug": "tokens",
                "display_name": "Pointstat Brand Tokens",
                "content_sha256": "1" * 64,
                "payload": {"accent": "#22d3ee"},
            },
        )
        assert bible_res.status_code == 201, bible_res.text
        assert bible_res.json()["uri"] == "lumen://bible/pointstat/brand/tokens@v1"

        slot_res = await client.post(
            "/api/v1/slots",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "channel_id": channel_id,
                "slot_key": "ps-2026-12-25-01",
                "scheduled_for": (datetime.now(UTC) + timedelta(days=2)).isoformat(),
                "target_platforms": ["youtube", "instagram"],
            },
        )
        assert slot_res.status_code == 201, slot_res.text
        slot_id = slot_res.json()["id"]

        comm_res = await client.post(
            f"/api/v1/slots/{slot_id}/commission",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={"idempotency_key": "ps-order-001", "brief": {"topic": "Copper Demand"}},
        )
        assert comm_res.status_code == 201, comm_res.text

        # Commission Contract v1: context endpoint echoes external_ref & pinned bible metadata.
        for ext_ref in ("ps-order-001", "ps-2026-12-25-01"):
            ctx_res = await client.get(f"/api/v1/commissions/{ext_ref}/context")
            assert ctx_res.status_code == 200, ctx_res.text
            ctx = ctx_res.json()
            assert ctx["external_ref"] == ext_ref
            assert ctx["channel"]["slug"] == "pointstat"
            assert ctx["slot"]["slot_key"] == "ps-2026-12-25-01"
            assert len(ctx["bible"]) == 1
            assert ctx["bible"][0]["uri"] == "lumen://bible/pointstat/brand/tokens@v1"

        # Commission Contract v1: signed order.delivered webhook creates 1 Card = 1 Post Dailies.
        digest = "c" * 64
        idem = f"order.delivered:ps-order-001:{digest}"
        raw_body = json.dumps(
            {
                "event_type": "order.delivered",
                "idempotency_key": idem,
                "payload": {
                    "external_ref": "ps-order-001",
                    "content_digest_sha256": digest,
                    "deliverable": {
                        "title": "Copper Demand Through 2035",
                        "caption": "Electrification drives global grid copper usage.",
                        "assets": [
                            {"slot_role": "video", "sha256": digest, "mime_type": "video/mp4"}
                        ],
                    },
                    "cost_receipt": {"total_usd": "0.04"},
                },
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Idempotency-Key": idem,
            "X-Lumen-Event": "order.delivered",
            "X-Lumen-Signature-256": _sign(raw_body, secret),
        }
        wh1 = await client.post("/api/v1/commissions/webhooks", content=raw_body, headers=headers)
        assert wh1.status_code == 200, wh1.text
        wh2 = await client.post("/api/v1/commissions/webhooks", content=raw_body, headers=headers)
        assert wh2.status_code == 200, wh2.text
        assert wh1.json()["dailies_review_id"] == wh2.json()["dailies_review_id"]

        dailies_res = await client.get(
            "/api/v1/dailies",
            headers={"Authorization": f"Bearer {agent_token}"},
        )
        assert dailies_res.status_code == 200
        cards = dailies_res.json()
        assert len(cards) == 1
        assert cards[0]["deliverable_digest_sha256"] == digest
        assert len(cards[0]["card"]["platform_targets"]) == 2

        # SSE /api/v1/events/stream delivers structured event frames.
        sse_res = await client.get(
            "/api/v1/events/stream",
            params={"since_seq": 0, "limit": 20},
            headers={"Authorization": f"Bearer {agent_token}"},
        )
        assert sse_res.status_code == 200
        assert "text/event-stream" in sse_res.headers["content-type"]
        assert "event: channel.created" in sse_res.text
        assert "event: commission.delivered" in sse_res.text


@pytest.mark.asyncio
async def test_rest_full_lifecycle_t6h_recall_502_quota_429_and_analytics(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _engine, sessionmaker = pg_db
    tokens = TokenService(pg_settings.jwt_secret)
    human_token = tokens.issue_human_token(
        "operator-primary",
        scopes=[s.value for s in HumanGateScope] + ["channels:write", "slots:write"],
    )
    agent_token = tokens.issue_agent_token(
        "planner-agent", scopes=["channels:write", "slots:write"]
    )
    secret = pg_settings.webhook_secret.get_secret_value()
    now = datetime.now(UTC)

    app = create_app(pg_settings)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        ch_id = (
            await client.post(
                "/api/v1/channels",
                headers={"Authorization": f"Bearer {agent_token}"},
                json={
                    "slug": "spacecount",
                    "display_name": "Spacecount",
                    "publisher_backend": "direct",
                },
            )
        ).json()["id"]

        sub_res = await client.post(
            f"/api/v1/channels/{ch_id}/submit-launch",
            headers={"Authorization": f"Bearer {agent_token}"},
        )
        assert sub_res.status_code == 200
        assert sub_res.json()["lifecycle_state"] == "launch_pending_approval"

        app_res = await client.post(
            f"/api/v1/channels/{ch_id}/approve-launch",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"approved": True},
        )
        assert app_res.status_code == 200

        rec_res = await client.post(
            f"/api/v1/channels/{ch_id}/recipes",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "recipe": {
                    "slug": "orbital-short",
                    "display_name": "Orbital Short",
                    "format_kind": "short",
                    "steps": [{"step_key": "render", "studio_slug": "faceless-data"}],
                }
            },
        )
        assert rec_res.status_code == 201

        cyc_res = await client.post(
            "/api/v1/cycles",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "channel_id": ch_id,
                "cycle_kind": "slate",
                "title": "Week 52",
                "starts_at": now.isoformat(),
                "ends_at": (now + timedelta(days=7)).isoformat(),
            },
        )
        assert cyc_res.status_code == 201
        cycle_id = cyc_res.json()["id"]

        open_soon = (
            await client.post(
                "/api/v1/slots",
                headers={"Authorization": f"Bearer {agent_token}"},
                json={
                    "channel_id": ch_id,
                    "cycle_id": cycle_id,
                    "slot_key": "sc-open-soon",
                    "scheduled_for": (now + timedelta(hours=2)).isoformat(),
                    "target_platforms": ["youtube"],
                },
            )
        ).json()
        comm_soon = (
            await client.post(
                "/api/v1/slots",
                headers={"Authorization": f"Bearer {agent_token}"},
                json={
                    "channel_id": ch_id,
                    "cycle_id": cycle_id,
                    "slot_key": "sc-comm-soon",
                    "scheduled_for": (now + timedelta(hours=3)).isoformat(),
                    "target_platforms": ["youtube"],
                },
            )
        ).json()
        await client.post(
            f"/api/v1/slots/{comm_soon['id']}/commission",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={"idempotency_key": "sc-comm-1"},
        )

        # T-6h sweep releases ONLY sc-open-soon; sc-comm-soon stays shielded!
        sweep = await client.post(
            "/api/v1/slots/t6h-sweep",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={"now": now.isoformat()},
        )
        assert sweep.status_code == 200
        assert sweep.json()["released_count"] == 1
        assert sweep.json()["released_slots"][0]["slot_key"] == "sc-open-soon"
        assert open_soon["id"] == sweep.json()["released_slots"][0]["id"]

        # Link account, deliver via webhook, approve, schedule, and test 502 vs 200 atomic-recall.
        acc_id = (
            await client.post(
                "/api/v1/accounts/link",
                headers={"Authorization": f"Bearer {human_token}"},
                json={
                    "channel_id": ch_id,
                    "platform": "youtube",
                    "provider": "google",
                    "external_account_id": "UC_sc_live",
                    "display_name": "Spacecount",
                    "credentials": {"refresh_token": "tok"},
                },
            )
        ).json()["id"]

        digest = "d" * 64
        body = json.dumps(
            {
                "event_type": "order.delivered",
                "idempotency_key": f"order.delivered:sc-comm-1:{digest}",
                "payload": {
                    "external_ref": "sc-comm-1",
                    "content_digest_sha256": digest,
                    "deliverable": {
                        "title": "Orbital Launches 2026",
                        "caption": "Record annual launch cadence.",
                        "assets": [
                            {"slot_role": "video", "sha256": digest, "mime_type": "video/mp4"}
                        ],
                    },
                },
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        wh = await client.post(
            "/api/v1/commissions/webhooks",
            content=body,
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": f"order.delivered:sc-comm-1:{digest}",
                "X-Lumen-Event": "order.delivered",
                "X-Lumen-Signature-256": _sign(body, secret),
            },
        )
        assert wh.status_code == 200, wh.text
        rev_id = wh.json()["dailies_review_id"]

        await client.post(
            f"/api/v1/dailies/{rev_id}/approve",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"decision": "approved", "approve_first_five": True},
        )
        deliv_res = await client.post(
            "/api/v1/deliveries/schedule",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "slot_id": comm_soon["id"],
                "social_account_id": acc_id,
                "dailies_review_id": rev_id,
                "platform": "youtube",
                "post_type": "youtube_short",
                "idempotency_key": "del-sc-1",
                "title": "Orbital Launches 2026",
            },
        )
        assert deliv_res.status_code == 201, deliv_res.text
        deliv_id = deliv_res.json()["id"]

        async with sessionmaker() as session, session.begin():
            row = await session.get(DeliveryRow, UUID(deliv_id))
            assert row is not None
            row.remote_post_id = "yt_sc_remote_1"

        async def _fail_delete(_row: DeliveryRow) -> bool:
            return False

        app.state.remote_delete_fn = _fail_delete
        recall_502 = await client.post(
            f"/api/v1/deliveries/{deliv_id}/atomic-recall",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"reason": "bad frame", "delete_remote": True},
        )
        assert recall_502.status_code == 502

        async def _ok_delete(_row: DeliveryRow) -> bool:
            return True

        app.state.remote_delete_fn = _ok_delete
        recall_200 = await client.post(
            f"/api/v1/deliveries/{deliv_id}/atomic-recall",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"reason": "bad frame retry", "delete_remote": True},
        )
        assert recall_200.status_code == 200
        assert recall_200.json()["delivery"]["state"] == "recalled"
        assert recall_200.json()["slot_hold_state"] == "reworking"

        # Quota 429 + Analytics summary + Sunset evaluation.
        q_ok = await client.post(
            "/api/v1/quota/check-or-debit",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "oauth_app_key": "meta-rest",
                "bucket_name": "ig_publish",
                "cost": 50,
                "debit": True,
                "now": now.isoformat(),
            },
        )
        assert q_ok.status_code == 200
        q_429 = await client.post(
            "/api/v1/quota/check-or-debit",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "oauth_app_key": "meta-rest",
                "bucket_name": "ig_publish",
                "cost": 1,
                "debit": True,
                "now": now.isoformat(),
            },
        )
        assert q_429.status_code == 429

        snap_res = await client.post(
            "/api/v1/analytics/snapshots",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "channel_id": ch_id,
                "snapshot": {
                    "platform": "youtube",
                    "remote_post_id": "yt_sc_remote_1",
                    "captured_at": now.isoformat(),
                    "views": 24000,
                    "likes": 1200,
                    "estimated_revenue_usd": "45.50",
                },
            },
        )
        assert snap_res.status_code == 201

        sum_res = await client.get(
            "/api/v1/analytics/summary",
            params={"channel_id": ch_id},
            headers={"Authorization": f"Bearer {agent_token}"},
        )
        assert sum_res.status_code == 200
        assert sum_res.json()["total_views"] == 24000

        sun_res = await client.post(
            "/api/v1/analytics/sunset-candidates",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={"now": (now + timedelta(days=95)).isoformat()},
        )
        assert sun_res.status_code == 200
        assert sun_res.json()["evaluations"][ch_id]["recommend_sunset"] is True


def test_cli_full_parity_lifecycle_end_to_end(clean_pg19: Settings) -> None:
    tokens = TokenService(clean_pg19.jwt_secret)
    human_token = tokens.issue_human_token(
        "operator-primary",
        scopes=[s.value for s in HumanGateScope] + ["channels:write", "slots:write"],
    )
    agent_token = tokens.issue_agent_token(
        "planner-agent", scopes=["channels:write", "slots:write"]
    )
    env = _cli_env(clean_pg19)
    runner = CliRunner()

    c_res = runner.invoke(
        cli_app,
        [
            "channels",
            "create",
            "--slug",
            "cardboardcents",
            "--display-name",
            "Cardboard Cents",
            "--token",
            agent_token,
            "--json",
        ],
        env=env,
    )
    assert c_res.exit_code == EXIT_OK, c_res.output
    ch_id = json.loads(c_res.stdout)["id"]

    l_res = runner.invoke(cli_app, ["channels", "list", "--json"], env=env)
    assert l_res.exit_code == EXIT_OK
    assert [c["slug"] for c in json.loads(l_res.stdout)] == ["cardboardcents"]

    a_res = runner.invoke(
        cli_app,
        ["channels", "approve-launch", ch_id, "--approved", "--token", human_token, "--json"],
        env=env,
    )
    assert a_res.exit_code == EXIT_OK, a_res.output
    assert json.loads(a_res.stdout)["lifecycle_state"] == "first_five_gated"

    b_res = runner.invoke(
        cli_app,
        [
            "channels",
            "pin-bible",
            ch_id,
            "--kind",
            "character",
            "--slug",
            "penny",
            "--display-name",
            "Penny",
            "--sha256",
            "2" * 64,
            "--token",
            human_token,
            "--json",
        ],
        env=env,
    )
    assert b_res.exit_code == EXIT_OK, b_res.output
    assert json.loads(b_res.stdout)["uri"] == "lumen://bible/cardboardcents/character/penny@v1"

    s_res = runner.invoke(
        cli_app,
        [
            "slots",
            "open",
            "--channel-id",
            ch_id,
            "--slot-key",
            "cc-cli-1",
            "--scheduled-for",
            (datetime.now(UTC) + timedelta(hours=3)).isoformat(),
            "--platform",
            "youtube",
            "--token",
            agent_token,
            "--json",
        ],
        env=env,
    )
    assert s_res.exit_code == EXIT_OK, s_res.output
    slot_id = json.loads(s_res.stdout)["id"]

    comm_res = runner.invoke(
        cli_app,
        [
            "slots",
            "commission",
            slot_id,
            "--idempotency-key",
            "cc-comm-cli-1",
            "--token",
            agent_token,
            "--json",
        ],
        env=env,
    )
    assert comm_res.exit_code == EXIT_OK, comm_res.output

    # T-6h sweep preserves the commissioned slot (0 released).
    sweep_res = runner.invoke(
        cli_app,
        ["slots", "t6h-sweep", "--token", agent_token, "--json"],
        env=env,
    )
    assert sweep_res.exit_code == EXIT_OK, sweep_res.output
    assert json.loads(sweep_res.stdout)["released_count"] == 0

    # Quota check + summary + Analytics snapshot + summary.
    q_res = runner.invoke(
        cli_app,
        [
            "quota",
            "check",
            "--oauth-app-key",
            "google-cli",
            "--bucket",
            "yt_uploads",
            "--cost",
            "2",
            "--debit",
            "--token",
            agent_token,
            "--json",
        ],
        env=env,
    )
    assert q_res.exit_code == EXIT_OK, q_res.output
    assert json.loads(q_res.stdout)["used"] == 2

    q_sum = runner.invoke(cli_app, ["quota", "summary", "--json"], env=env)
    assert q_sum.exit_code == EXIT_OK, q_sum.output
    assert len(json.loads(q_sum.stdout)["buckets"]) == 1

    snap_res = runner.invoke(
        cli_app,
        [
            "analytics",
            "snapshot",
            "--channel-id",
            ch_id,
            "--platform",
            "youtube",
            "--remote-post-id",
            "yt_cli_1",
            "--views",
            "9000",
            "--revenue-usd",
            "18.25",
            "--token",
            agent_token,
            "--json",
        ],
        env=env,
    )
    assert snap_res.exit_code == EXIT_OK, snap_res.output

    an_sum = runner.invoke(
        cli_app,
        ["analytics", "summary", "--channel-id", ch_id, "--json"],
        env=env,
    )
    assert an_sum.exit_code == EXIT_OK, an_sum.output
    assert json.loads(an_sum.stdout)["total_views"] == 9000
