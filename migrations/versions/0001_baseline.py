"""Baseline empty schema anchor for Lumen Social v2.

Revision ID: 0001_baseline
Revises:
Create Date: 2026-12-17
"""

from __future__ import annotations

from collections.abc import Sequence

revision: str = "0001_baseline"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Establish initial Alembic version tracking in PostgreSQL 19."""


def downgrade() -> None:
    """Revert cleanly to pre-baseline empty database."""
