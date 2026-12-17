# Lumen Social

Network, Channel Operations & Distribution Plane for the Lumen platform.

- Sovereign channel identities, creative bibles, recurring slots (`T-6h` shield), and Episode-Grouped Dailies (`1 Card = 1 Post`).
- PostgreSQL 19 core with transactional outbox, FastAPI REST/SSE, `FastMCP` `/mcp` human gate wall, and `Typer` CLI.
- Plugin-based publishing (`PostSyncer` and direct YouTube, Instagram, Facebook, and Threads adapters) + signed Commission Contract integration with `lumen-studio`.

## Architecture Layers (`tach.toml`)

- `lumen_social.domain` — pure functional core (zero I/O)
- `lumen_social.sdk` — typed plugin protocols (`domain` only)
- `lumen_social.infra` — fail-closed settings, Fernet encryption, structured logging, PostgreSQL 19, auth, storage
- `lumen_social.app` — command bus and transactional outbox use cases
- `lumen_social.surfaces` — FastAPI REST/SSE (`:8799`), `FastMCP` `/mcp`, and `Typer` CLI

## Local Development

```bash
uv sync
cp .env.example .env
uv run ruff check .
uv run ruff format --check .
uv run ty check
uv run tach check
uv run pytest tests/unit/ -v
```

Run PostgreSQL 19 integration tests against a disposable PG19 database (or let `testcontainers` boot `postgres:19-alpine` automatically when Docker is running):

```bash
LUMEN_SOCIAL_TEST_DATABASE_URL="postgresql+psycopg://user:pass@127.0.0.1:5432/lumen_social_test" \
  uv run pytest tests/ -v
```

## Container Stack

```bash
docker compose up --build
curl -fsS http://127.0.0.1:8799/healthz
curl -fsS http://127.0.0.1:8799/readyz
```
