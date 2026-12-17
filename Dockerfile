# syntax=docker/dockerfile:1.10

FROM ghcr.io/astral-sh/uv:python3.15-trixie-slim AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0 \
    UV_PYTHON_PREFERENCE=only-system

WORKDIR /app

COPY pyproject.toml uv.lock README.md ./
COPY plugins/provider-lumen-studio/pyproject.toml ./plugins/provider-lumen-studio/
COPY plugins/publisher-postsyncer/pyproject.toml ./plugins/publisher-postsyncer/
COPY plugins/publisher-direct/pyproject.toml ./plugins/publisher-direct/
RUN uv sync --frozen --no-install-workspace --no-dev

COPY src ./src
COPY plugins ./plugins
COPY migrations ./migrations
COPY alembic.ini ./
RUN uv sync --frozen --no-dev --no-editable


FROM python:3.15-slim AS runtime

RUN groupadd --gid 10001 lumen \
    && useradd --uid 10001 --gid 10001 --create-home --home-dir /home/lumen --shell /usr/sbin/nologin lumen \
    && mkdir -p /app \
    && chown -R 10001:10001 /app

WORKDIR /app

COPY --from=builder --chown=10001:10001 /app/.venv /app/.venv
COPY --from=builder --chown=10001:10001 /app/migrations /app/migrations
COPY --from=builder --chown=10001:10001 /app/alembic.ini /app/alembic.ini

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

USER 10001

EXPOSE 8799

HEALTHCHECK --interval=15s --timeout=5s --start-period=15s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8799/healthz', timeout=3)"]

CMD ["uvicorn", "lumen_social.surfaces.api.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8799"]
