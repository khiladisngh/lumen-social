from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import jwt
from pydantic import SecretStr

from lumen_social.domain.commands import VerifiedActor
from lumen_social.domain.types import ActorKind, GateRejectedError, HumanGateScope

_HUMAN_SCOPE_VALUES = {scope.value for scope in HumanGateScope}


def _contains_human_scope(scopes: Sequence[str]) -> bool:
    return any(scope in _HUMAN_SCOPE_VALUES or scope.startswith("human:") for scope in scopes)


class TokenService:
    """HS256 scoped JWT issuer/verifier refusing human:* scopes for all non-human actors."""

    def __init__(self, jwt_secret: str | SecretStr) -> None:
        raw = jwt_secret.get_secret_value() if isinstance(jwt_secret, SecretStr) else jwt_secret
        if len(raw.strip()) < 32:
            raise ValueError("JWT secret must be at least 32 characters")
        self._secret = raw

    def __repr__(self) -> str:
        return "TokenService(<redacted>)"

    def issue_human_token(
        self,
        actor_id: str,
        *,
        scopes: Sequence[str],
        ttl_s: int = 3600,
    ) -> str:
        return self._mint(actor_id, actor_kind=ActorKind.HUMAN, scopes=scopes, ttl_s=ttl_s)

    def issue_agent_token(
        self,
        actor_id: str,
        *,
        scopes: Sequence[str],
        ttl_s: int = 3600,
    ) -> str:
        if _contains_human_scope(scopes):
            raise GateRejectedError("Agent tokens can never be issued with human gate scopes")
        return self._mint(actor_id, actor_kind=ActorKind.AGENT, scopes=scopes, ttl_s=ttl_s)

    def issue_service_token(
        self,
        actor_id: str,
        *,
        scopes: Sequence[str],
        actor_kind: ActorKind = ActorKind.SYSTEM,
        ttl_s: int = 3600,
    ) -> str:
        if actor_kind == ActorKind.HUMAN:
            raise GateRejectedError("Use issue_human_token for human actors")
        if _contains_human_scope(scopes):
            raise GateRejectedError(
                f"{actor_kind.value} tokens can never be issued with human gate scopes"
            )
        return self._mint(actor_id, actor_kind=actor_kind, scopes=scopes, ttl_s=ttl_s)

    def issue_worker_token(
        self,
        actor_id: str,
        *,
        scopes: Sequence[str],
        ttl_s: int = 3600,
    ) -> str:
        return self.issue_service_token(
            actor_id,
            scopes=scopes,
            actor_kind=ActorKind.WORKER,
            ttl_s=ttl_s,
        )

    def verify_token(self, raw_token: str) -> VerifiedActor:
        try:
            payload = jwt.decode(raw_token, self._secret, algorithms=["HS256"])
        except jwt.PyJWTError as exc:
            raise GateRejectedError(f"Invalid bearer token: {exc}") from exc

        sub = str(payload.get("sub", "")).strip()
        actor_id_claim = str(payload.get("actor_id", "")).strip()
        actor_id = sub or actor_id_claim
        if sub and actor_id_claim and sub != actor_id_claim:
            raise GateRejectedError("Mismatched sub and actor_id claims in bearer token")

        raw_kind = str(payload.get("actor_kind", "")).strip()
        raw_scopes = payload.get("scopes", [])
        if not actor_id or not isinstance(raw_scopes, list):
            raise GateRejectedError("Malformed bearer token claims")

        try:
            actor_kind = ActorKind(raw_kind)
        except ValueError as exc:
            raise GateRejectedError(f"Unknown actor_kind {raw_kind!r}") from exc

        scopes = [str(s) for s in raw_scopes]
        if actor_kind != ActorKind.HUMAN and _contains_human_scope(scopes):
            raise GateRejectedError(
                f"Non-human actor {actor_kind.value!r} rejected for holding human gate scopes"
            )

        return VerifiedActor(actor_id=actor_id, actor_kind=actor_kind, scopes=frozenset(scopes))

    def _mint(
        self,
        actor_id: str,
        *,
        actor_kind: ActorKind,
        scopes: Sequence[str],
        ttl_s: int,
    ) -> str:
        cleaned_id = actor_id.strip()
        if not cleaned_id:
            raise ValueError("actor_id must not be empty")
        if isinstance(ttl_s, bool) or ttl_s <= 0:
            raise ValueError("ttl_s must be a positive integer")
        now = datetime.now(UTC)
        payload = {
            "sub": cleaned_id,
            "actor_id": cleaned_id,
            "actor_kind": actor_kind.value,
            "scopes": list(dict.fromkeys(scopes)),
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(seconds=ttl_s)).timestamp()),
        }
        return jwt.encode(payload, self._secret, algorithm="HS256")
