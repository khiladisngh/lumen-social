from __future__ import annotations

import hashlib
import hmac
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session
from typer.testing import CliRunner

from lumen_social.domain.types import HumanGateScope, Platform, PostType
from lumen_social.infra.auth.tokens import TokenService
from lumen_social.infra.config import Settings
from lumen_social.infra.db.models import DeliveryRow
from lumen_social.surfaces.api.main import create_app
from lumen_social.surfaces.cli.main import (
    EXIT_AUTH_GATE,
    EXIT_OK,
    EXIT_PLATFORM_DB,
    EXIT_QUOTA,
    EXIT_VALIDATION,
)
from lumen_social.surfaces.cli.main import app as cli_app

HUMAN_GATE_TOOLS = {
    "approve_launch",
    "approve_first_five",
    "approve_dailies",
    "approve_comment_reply",
}


def _mcp_headers(token: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json, text/event-stream",
        "Content-Type": "application/json",
    }


def _cli_env(settings: Settings) -> dict[str, str]:
    return {
        "LUMEN_SOCIAL_DATABASE_URL": settings.database_url.get_secret_value(),
        "LUMEN_SOCIAL_JWT_SECRET": settings.jwt_secret.get_secret_value(),
        "LUMEN_SOCIAL_FERNET_KEY": settings.fernet_key.get_secret_value(),
        "LUMEN_SOCIAL_WEBHOOK_SECRET": settings.webhook_secret.get_secret_value(),
        "LUMEN_SOCIAL_ENVIRONMENT": "test",
    }


def _sign_body(raw_body: bytes, secret: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


async def _seed_channel_slot_deliverable_and_comment(
    client: AsyncClient,
    *,
    human_token: str,
    agent_token: str,
    webhook_secret: str,
    slug: str,
) -> dict[str, str]:
    ch_res = await client.post(
        "/api/v1/channels",
        headers={"Authorization": f"Bearer {agent_token}"},
        json={
            "slug": slug,
            "display_name": f"Channel {slug}",
            "niche": "data",
            "publisher_backend": "direct",
        },
    )
    assert ch_res.status_code == 201, ch_res.text
    channel_id = str(ch_res.json()["id"])

    acc_res = await client.post(
        "/api/v1/accounts/link",
        headers={"Authorization": f"Bearer {human_token}"},
        json={
            "channel_id": channel_id,
            "platform": "youtube",
            "provider": "google",
            "external_account_id": f"UC_{slug}_001",
            "display_name": f"Channel {slug}",
            "credentials": {"refresh_token": "super-secret-oauth-refresh-token"},
        },
    )
    assert acc_res.status_code == 201, acc_res.text
    account_id = str(acc_res.json()["id"])

    slot_res = await client.post(
        "/api/v1/slots",
        headers={"Authorization": f"Bearer {agent_token}"},
        json={
            "channel_id": channel_id,
            "slot_key": f"{slug}-slot-1",
            "scheduled_for": (datetime.now(UTC) + timedelta(days=2)).isoformat(),
            "target_platforms": ["youtube"],
        },
    )
    assert slot_res.status_code == 201, slot_res.text
    slot_id = str(slot_res.json()["id"])

    comm_key = f"comm-{slug}-1"
    comm_res = await client.post(
        f"/api/v1/slots/{slot_id}/commission",
        headers={"Authorization": f"Bearer {agent_token}"},
        json={"idempotency_key": comm_key, "brief": {"topic": "Grid Storage"}},
    )
    assert comm_res.status_code == 201, comm_res.text
    commission_id = str(comm_res.json()["id"])

    digest = "a" * 64
    webhook_body = json.dumps(
        {
            "event_type": "order.delivered",
            "idempotency_key": f"order.delivered:{comm_key}:{digest}",
            "payload": {
                "external_ref": comm_key,
                "content_digest_sha256": digest,
                "deliverable": {
                    "title": "Grid Storage Breakthroughs",
                    "caption": "Utility-scale batteries doubled capacity.",
                    "assets": [
                        {
                            "slot_role": "video",
                            "sha256": digest,
                            "mime_type": "video/mp4",
                        }
                    ],
                },
                "cost_receipt": {"total_usd": "0.02"},
            },
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    wh_res = await client.post(
        "/api/v1/commissions/webhooks",
        content=webhook_body,
        headers={
            "Content-Type": "application/json",
            "Idempotency-Key": f"order.delivered:{comm_key}:{digest}",
            "X-Lumen-Event": "order.delivered",
            "X-Lumen-Signature-256": _sign_body(webhook_body, webhook_secret),
        },
    )
    assert wh_res.status_code == 200, wh_res.text
    dailies_id = str(wh_res.json()["dailies_review_id"])

    thread_res = await client.post(
        "/api/v1/comments/threads",
        headers={"Authorization": f"Bearer {agent_token}"},
        json={
            "channel_id": channel_id,
            "social_account_id": account_id,
            "platform": "youtube",
            "remote_thread_id": f"thr-{slug}-1",
            "remote_post_id": f"vid-{slug}-1",
            "comment_text": "Great data breakdown!",
            "author_name": "viewer",
        },
    )
    assert thread_res.status_code == 201, thread_res.text
    thread_id = str(thread_res.json()["id"])

    return {
        "channel_id": channel_id,
        "account_id": account_id,
        "slot_id": slot_id,
        "commission_id": commission_id,
        "dailies_id": dailies_id,
        "thread_id": thread_id,
    }


@pytest.mark.asyncio
async def test_rest_human_gates_reject_agent_service_unauth_and_non_bools(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _ = pg_db
    tokens = TokenService(pg_settings.jwt_secret)
    human_token = tokens.issue_human_token(
        "operator-primary",
        scopes=[s.value for s in HumanGateScope] + ["channels:write", "accounts:write"],
    )
    agent_token = tokens.issue_agent_token(
        "planner-agent", scopes=["channels:write", "slots:write"]
    )
    service_token = tokens.issue_service_token("cron-service", scopes=["slots:sweep"])

    app = create_app(pg_settings)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        ids = await _seed_channel_slot_deliverable_and_comment(
            client,
            human_token=human_token,
            agent_token=agent_token,
            webhook_secret=pg_settings.webhook_secret.get_secret_value(),
            slug="gate-wall-rest",
        )

        # Personal "Gishant Singh" YT channel refused (403) and credentials never returned.
        blocked_yt = await client.post(
            "/api/v1/accounts/link",
            headers={"Authorization": f"Bearer {human_token}"},
            json={
                "channel_id": ids["channel_id"],
                "platform": "youtube",
                "provider": "google",
                "external_account_id": "UC_personal_refuse",
                "display_name": "Gishant Singh",
                "credentials": {"refresh_token": "never-persist"},
            },
        )
        assert blocked_yt.status_code == 403

        list_acc = await client.get(
            "/api/v1/accounts",
            params={"channel_id": ids["channel_id"]},
            headers={"Authorization": f"Bearer {agent_token}"},
        )
        assert list_acc.status_code == 200
        assert "encrypted_credentials" not in list_acc.text
        assert "super-secret-oauth-refresh-token" not in list_acc.text

        # Gate 1: approve-launch rejects unauth (401), AGENT/SERVICE (403), and string bool (422).
        unauth = await client.post(
            f"/api/v1/channels/{ids['channel_id']}/approve-launch",
            json={"approved": True},
        )
        assert unauth.status_code == 401

        for tok in (agent_token, service_token):
            denied = await client.post(
                f"/api/v1/channels/{ids['channel_id']}/approve-launch",
                headers={"Authorization": f"Bearer {tok}"},
                json={"approved": True},
            )
            assert denied.status_code == 403

        bad_bool = await client.post(
            f"/api/v1/channels/{ids['channel_id']}/approve-launch",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"approved": "false"},
        )
        assert bad_bool.status_code == 422

        ok_launch = await client.post(
            f"/api/v1/channels/{ids['channel_id']}/approve-launch",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"approved": True, "note": "cleared"},
        )
        assert ok_launch.status_code == 200
        assert ok_launch.json()["lifecycle_state"] == "first_five_gated"

        # Gate 2 & 3: dailies/approve & first-five reject AGENT/SERVICE (403) & non-bool (422).
        for tok in (agent_token, service_token):
            r_dailies = await client.post(
                f"/api/v1/dailies/{ids['dailies_id']}/approve",
                headers={"Authorization": f"Bearer {tok}"},
                json={"decision": "approved"},
            )
            assert r_dailies.status_code == 403
            r_ff = await client.post(
                f"/api/v1/dailies/{ids['dailies_id']}/first-five",
                headers={"Authorization": f"Bearer {tok}"},
                json={"channel_id": ids["channel_id"], "approved": True},
            )
            assert r_ff.status_code == 403

        bad_ff_bool = await client.post(
            f"/api/v1/dailies/{ids['dailies_id']}/first-five",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"channel_id": ids["channel_id"], "approved": 1},
        )
        assert bad_ff_bool.status_code == 422

        ok_dailies = await client.post(
            f"/api/v1/dailies/{ids['dailies_id']}/approve",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"decision": "approved", "approve_first_five": False},
        )
        assert ok_dailies.status_code == 200

        ok_ff = await client.post(
            f"/api/v1/dailies/{ids['dailies_id']}/first-five",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"channel_id": ids["channel_id"], "approved": True},
        )
        assert ok_ff.status_code == 200
        assert ok_ff.json()["published_count"] == 1

        # TextLimitError returns 422 (never truncated).
        oversized = await client.post(
            "/api/v1/deliveries/schedule",
            headers={"Authorization": f"Bearer {agent_token}"},
            json={
                "slot_id": ids["slot_id"],
                "social_account_id": ids["account_id"],
                "dailies_review_id": ids["dailies_id"],
                "platform": "youtube",
                "post_type": "youtube_short",
                "idempotency_key": "del-oversized",
                "title": "X" * 101,
            },
        )
        assert oversized.status_code == 422

        # Gate 4: comments/approve-reply rejects AGENT/SERVICE (403) & non-bool (422).
        for tok in (agent_token, service_token):
            r_reply = await client.post(
                f"/api/v1/comments/{ids['thread_id']}/approve-reply",
                headers={"Authorization": f"Bearer {tok}"},
                json={"reply_text": "Thanks for watching!", "approved": True},
            )
            assert r_reply.status_code == 403

        bad_reply_bool = await client.post(
            f"/api/v1/comments/{ids['thread_id']}/approve-reply",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"reply_text": "Thanks!", "approved": "true"},
        )
        assert bad_reply_bool.status_code == 422

        ok_reply = await client.post(
            f"/api/v1/comments/{ids['thread_id']}/approve-reply",
            headers={"Authorization": f"Bearer {human_token}"},
            json={"reply_text": "Thanks for watching!", "approved": True},
        )
        assert ok_reply.status_code == 200
        assert ok_reply.json()["reply_status"] == "replied"


@pytest.mark.asyncio
async def test_mcp_gate_wall_hides_and_blocks_all_four_human_tools_for_non_humans(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _ = pg_db
    tokens = TokenService(pg_settings.jwt_secret)
    human_token = tokens.issue_human_token(
        "operator-primary",
        scopes=[s.value for s in HumanGateScope] + ["channels:write", "slots:write"],
    )
    agent_token = tokens.issue_agent_token("planner-agent", scopes=["channels:read", "slots:write"])
    service_token = tokens.issue_service_token("cron-service", scopes=["slots:sweep"])

    app = create_app(pg_settings)
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        ids = await _seed_channel_slot_deliverable_and_comment(
            client,
            human_token=human_token,
            agent_token=agent_token,
            webhook_secret=pg_settings.webhook_secret.get_secret_value(),
            slug="gate-wall-mcp",
        )

        # Both AGENT and SERVICE tokens CANNOT see any of the 4 human tools in tools/list!
        for tok in (agent_token, service_token):
            init_res = await client.post(
                "/mcp/",
                headers=_mcp_headers(tok),
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "non-human-client", "version": "1.0"},
                    },
                },
            )
            assert init_res.status_code == 200, init_res.text

            list_res = await client.post(
                "/mcp/",
                headers=_mcp_headers(tok),
                json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
            )
            assert list_res.status_code == 200, list_res.text
            visible = {t["name"] for t in list_res.json()["result"]["tools"]}
            assert "list_channels" in visible
            assert HUMAN_GATE_TOOLS.isdisjoint(visible), f"Leaked human tools: {visible}"

        # Direct tools/call on ALL 4 human gate tools by AGENT MUST fail!
        call_payloads = [
            ("approve_launch", {"channel_id": ids["channel_id"], "approved": True}),
            (
                "approve_first_five",
                {
                    "channel_id": ids["channel_id"],
                    "dailies_review_id": ids["dailies_id"],
                    "approved": True,
                },
            ),
            ("approve_dailies", {"dailies_review_id": ids["dailies_id"], "decision": "approved"}),
            (
                "approve_comment_reply",
                {
                    "comment_thread_id": ids["thread_id"],
                    "reply_text": "Bypass",
                    "approved": True,
                },
            ),
        ]
        for idx, (tool_name, args) in enumerate(call_payloads, start=10):
            call_res = await client.post(
                "/mcp/",
                headers=_mcp_headers(agent_token),
                json={
                    "jsonrpc": "2.0",
                    "id": idx,
                    "method": "tools/call",
                    "params": {"name": tool_name, "arguments": args},
                },
            )
            body = call_res.json()
            assert (
                call_res.status_code >= 400
                or "error" in body
                or bool(body.get("result", {}).get("isError"))
            ), f"Agent unexpectedly succeeded calling {tool_name}: {body}"

        # HUMAN token sees ALL 4 human tools and executes approve_launch cleanly!
        human_list = await client.post(
            "/mcp/",
            headers=_mcp_headers(human_token),
            json={"jsonrpc": "2.0", "id": 20, "method": "tools/list", "params": {}},
        )
        assert human_list.status_code == 200, human_list.text
        human_tools = {t["name"] for t in human_list.json()["result"]["tools"]}
        assert HUMAN_GATE_TOOLS.issubset(human_tools)

        human_call = await client.post(
            "/mcp/",
            headers=_mcp_headers(human_token),
            json={
                "jsonrpc": "2.0",
                "id": 21,
                "method": "tools/call",
                "params": {
                    "name": "approve_launch",
                    "arguments": {"channel_id": ids["channel_id"], "approved": True},
                },
            },
        )
        assert human_call.status_code == 200, human_call.text
        assert not human_call.json().get("result", {}).get("isError")


@pytest.mark.asyncio
async def test_commission_webhook_rejects_missing_and_tampered_hmac_signatures(
    pg_db: tuple[AsyncEngine, async_sessionmaker[AsyncSession]],
    pg_settings: Settings,
) -> None:
    _ = pg_db
    app = create_app(pg_settings)
    body = b'{"event_type":"order.submitted","idempotency_key":"k1","payload":{}}'
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
    ):
        missing_sig = await client.post(
            "/api/v1/commissions/webhooks",
            content=body,
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": "k1",
                "X-Lumen-Event": "order.submitted",
            },
        )
        assert missing_sig.status_code == 401

        tampered = await client.post(
            "/api/v1/commissions/webhooks",
            content=body,
            headers={
                "Content-Type": "application/json",
                "Idempotency-Key": "k1",
                "X-Lumen-Event": "order.submitted",
                "X-Lumen-Signature-256": _sign_body(
                    b"tampered", pg_settings.webhook_secret.get_secret_value()
                ),
            },
        )
        assert tampered.status_code == 403


def test_cli_deterministic_exit_codes_and_gen_contracts(
    clean_pg19: Settings,
    tmp_path: Path,
) -> None:
    tokens = TokenService(clean_pg19.jwt_secret)
    human_token = tokens.issue_human_token(
        "operator-primary",
        scopes=[s.value for s in HumanGateScope] + ["channels:write", "accounts:write"],
    )
    agent_token = tokens.issue_agent_token(
        "planner-agent", scopes=["channels:write", "slots:write"]
    )
    env = _cli_env(clean_pg19)
    runner = CliRunner()

    # Exit 0: create channel.
    ch_res = runner.invoke(
        cli_app,
        [
            "channels",
            "create",
            "--slug",
            "cli-exit-demo",
            "--display-name",
            "CLI Exit Demo",
            "--token",
            agent_token,
            "--json",
        ],
        env=env,
    )
    assert ch_res.exit_code == EXIT_OK, ch_res.output
    channel_id = json.loads(ch_res.stdout)["id"]

    # Exit 2: missing --approved/--rejected flag on human gate command.
    missing_flag = runner.invoke(
        cli_app,
        ["channels", "approve-launch", channel_id, "--token", human_token],
        env=env,
    )
    assert missing_flag.exit_code == EXIT_VALIDATION

    # Exit 3: AGENT token refused on human launch gate.
    agent_denied = runner.invoke(
        cli_app,
        ["channels", "approve-launch", channel_id, "--approved", "--token", agent_token],
        env=env,
    )
    assert agent_denied.exit_code == EXIT_AUTH_GATE

    # Exit 2: Personal "Gishant Singh" YT channel refused.
    blocked_yt = runner.invoke(
        cli_app,
        [
            "accounts",
            "link",
            "--channel-id",
            channel_id,
            "--platform",
            Platform.YOUTUBE.value,
            "--provider",
            "google",
            "--external-account-id",
            "UC_personal_cli",
            "--display-name",
            "Gishant Singh",
            "--credentials-json",
            '{"refresh_token":"nope"}',
            "--token",
            human_token,
        ],
        env=env,
    )
    assert blocked_yt.exit_code == EXIT_VALIDATION

    # Exit 2: TextLimitError (YouTube title > 100 chars).
    oversized = runner.invoke(
        cli_app,
        [
            "deliveries",
            "schedule",
            "--token",
            agent_token,
            "--dailies-review-id",
            "00000000-0000-0000-0000-000000000001",
            "--spec-json",
            json.dumps(
                {
                    "slot_id": "00000000-0000-0000-0000-000000000002",
                    "social_account_id": "00000000-0000-0000-0000-000000000003",
                    "platform": Platform.YOUTUBE.value,
                    "post_type": PostType.YOUTUBE_SHORT.value,
                    "idempotency_key": "cli-over-1",
                    "title": "A" * 101,
                }
            ),
        ],
        env=env,
    )
    assert oversized.exit_code == EXIT_VALIDATION

    # Exit 4: PT quota exhausted (ig_publish cap = 50).
    quota_exceeded = runner.invoke(
        cli_app,
        [
            "quota",
            "check",
            "--oauth-app-key",
            "meta-cli",
            "--bucket",
            "ig_publish",
            "--cost",
            "51",
            "--debit",
            "--token",
            agent_token,
        ],
        env=env,
    )
    assert quota_exceeded.exit_code == EXIT_QUOTA

    # Exit 5: DeleteFailedError on atomic-recall of delivery with remote_post_id and no callback.
    approve_ok = runner.invoke(
        cli_app,
        ["channels", "approve-launch", channel_id, "--approved", "--token", human_token],
        env=env,
    )
    assert approve_ok.exit_code == EXIT_OK
    acc_ok = runner.invoke(
        cli_app,
        [
            "accounts",
            "link",
            "--channel-id",
            channel_id,
            "--platform",
            "youtube",
            "--provider",
            "google",
            "--external-account-id",
            "UC_cli_ok_1",
            "--display-name",
            "CLI Exit Demo",
            "--credentials-json",
            '{"refresh_token":"ok"}',
            "--token",
            human_token,
        ],
        env=env,
    )
    assert acc_ok.exit_code == EXIT_OK
    account_id = json.loads(acc_ok.stdout)["id"]
    slot_ok = runner.invoke(
        cli_app,
        [
            "slots",
            "open",
            "--channel-id",
            channel_id,
            "--slot-key",
            "cli-s1",
            "--scheduled-for",
            (datetime.now(UTC) + timedelta(days=1)).isoformat(),
            "--platform",
            "youtube",
            "--token",
            agent_token,
        ],
        env=env,
    )
    assert slot_ok.exit_code == EXIT_OK
    slot_id = json.loads(slot_ok.stdout)["id"]

    # Insert a remote-published delivery row to trigger DeleteFailedError -> exit 5.
    delivery_id = UUID("00000000-0000-0000-0000-000000000099")
    sync_engine = create_engine(clean_pg19.database_url.get_secret_value())
    try:
        with Session(sync_engine) as session, session.begin():
            session.add(
                DeliveryRow(
                    id=delivery_id,
                    slot_id=UUID(slot_id),
                    channel_id=UUID(channel_id),
                    social_account_id=UUID(account_id),
                    publisher_backend="direct",
                    platform="youtube",
                    post_type="youtube_short",
                    idempotency_key="cli-del-remote-1",
                    state="published",
                    remote_post_id="yt_remote_cannot_delete",
                )
            )
    finally:
        sync_engine.dispose()

    recall_fail = runner.invoke(
        cli_app,
        [
            "deliveries",
            "atomic-recall",
            str(delivery_id),
            "--reason",
            "test delete failure",
            "--delete-remote",
            "--token",
            human_token,
        ],
        env=env,
    )
    assert recall_fail.exit_code == EXIT_PLATFORM_DB

    # gen-contracts exports both OpenAPI 3.1 JSON and FastMCP tool schema manifest.
    out_dir = tmp_path / "contracts"
    gen_res = runner.invoke(
        cli_app,
        ["gen-contracts", "--out", str(out_dir), "--json"],
        env=env,
    )
    assert gen_res.exit_code == EXIT_OK, gen_res.output
    openapi_doc = json.loads((out_dir / "openapi.json").read_text(encoding="utf-8"))
    mcp_doc = json.loads((out_dir / "mcp_tools.json").read_text(encoding="utf-8"))
    assert "/api/v1/commissions/{external_ref}/context" in openapi_doc["paths"]
    assert "/api/v1/commissions/webhooks" in openapi_doc["paths"]
    assert "/api/v1/events/stream" in openapi_doc["paths"]
    exported_tool_names = {t["name"] for t in mcp_doc["tools"]}
    assert "list_channels" in exported_tool_names
    assert HUMAN_GATE_TOOLS.issubset(exported_tool_names)
