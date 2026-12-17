# AGENTS.md — Lumen Social Engineering Rules

## Scope & 2-Plane Boundary
- `lumen-social` is the sovereign **Network, Channel Operations & Distribution Plane** owning channels, private Creative Bibles, recurring Open Slots (`T-6h` shield), Cycles, Episode-Grouped Dailies (`1 Card = 1 Post`), social accounts, deliveries, Pacific Time quotas, ephemeral R2 transit, comments, and 90-day / 3-month monetization sunset analytics.
- Never add video rendering, Blender, HyperFrames, Google Flow, or production LLM pipelines here — commission media from `lumen-studio` (`Supply & VFX Plane`) across the versioned Commission Contract.

## Architectural Boundaries (`tach.toml`)
- `lumen_social.domain`: pure functional core — **zero I/O imports** (`sqlalchemy`, `psycopg`, `fastapi`, `httpx`, `boto3`, `os`, `pathlib`, `subprocess`, `structlog` forbidden).
- `lumen_social.sdk`: imports only `lumen_social.domain`, stdlib, and `pydantic`.
- `lumen_social.infra`: imports only `lumen_social.domain` and `lumen_social.sdk`.
- `lumen_social.app`: imports only `lumen_social.domain`, `lumen_social.sdk`, and `lumen_social.infra`.
- `lumen_social.surfaces`: imports `lumen_social.{domain,sdk,infra,app}`.
- Core (`src/lumen_social/`) must never statically import concrete plugins (`plugins/*`) or `lumen_studio`; plugins may import only `lumen_social.{domain,sdk}`.

## Verification Gates (Must Pass Before Every Commit)
```bash
uv run ruff check .
uv run ruff format --check .
uv run ty check
uv run tach check
uv run pytest tests/unit/ -v
```
Set `LUMEN_SOCIAL_TEST_DATABASE_URL` to a disposable PostgreSQL `19` database and run `uv run pytest tests/ -v` for full integration and security suites.

## Non-Negotiable Engineering Invariants
1. Keep this public repository 100% free of secrets, private host/Tailscale CGNAT IPs, local filesystem paths, personal account IDs, signed CDN URLs, or rendered `.mp4`/`.wav` artifacts.
2. Enforce strict `bool` validation (`require_strict_bool`) on every gate/policy boolean and fail closed when `LUMEN_SOCIAL_DATABASE_URL`, `>=32`-char `LUMEN_SOCIAL_JWT_SECRET`, valid Fernet `LUMEN_SOCIAL_FERNET_KEY`, or `>=32`-char `LUMEN_SOCIAL_WEBHOOK_SECRET` is unset.
3. Enforce server-side human gate walls: agent JWTs never hold `human:*` scopes (`human:approve_launch`, `human:approve_first_five`, `human:approve_dailies`, `human:public_reply`), and gated tools stay hidden from `/mcp` `tools/list`.
4. Encrypt all social/OAuth credentials at rest with Fernet, redact secrets in structured JSON logs, hard-block personal YouTube accounts on account link and publish, block AI/tool attribution in public copy/metadata, preserve `T-6h` slot shields while `commissioned`/`reworking`, and never swallow remote delete or publish errors.
