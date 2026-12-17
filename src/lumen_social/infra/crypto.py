"""Fernet authenticated encryption helpers for OAuth and platform credentials."""

from __future__ import annotations

from cryptography.fernet import Fernet, InvalidToken
from pydantic import SecretStr

__all__ = [
    "InvalidToken",
    "TokenCipher",
    "decrypt_secret",
    "encrypt_secret",
    "validate_fernet_key",
]


def validate_fernet_key(raw: bytes | str) -> bytes:
    """Validate and normalize a Fernet key without ever echoing raw key material."""
    if isinstance(raw, str):
        try:
            key_bytes = raw.strip().encode("ascii")
        except UnicodeEncodeError as exc:
            raise ValueError("Invalid Fernet key: must be valid ASCII.") from exc
    else:
        key_bytes = raw.strip()

    if not key_bytes:
        raise ValueError("Fernet key must not be empty.")

    try:
        Fernet(key_bytes)
    except (ValueError, TypeError) as exc:
        raise ValueError("Invalid Fernet key format.") from exc
    return key_bytes


def _unwrap_key(key: bytes | str | SecretStr) -> bytes:
    raw = key.get_secret_value() if isinstance(key, SecretStr) else key
    return validate_fernet_key(raw)


class TokenCipher:
    """Fernet authenticated cipher for credentials stored in PostgreSQL BYTEA."""

    def __init__(self, key: bytes | str | SecretStr) -> None:
        self._fernet = Fernet(_unwrap_key(key))

    def __repr__(self) -> str:
        return "TokenCipher(<redacted>)"

    def encrypt(self, plaintext: str) -> bytes:
        """Encrypt UTF-8 plaintext into an authenticated Fernet token (ASCII bytes)."""
        return self._fernet.encrypt(plaintext.encode("utf-8"))

    def decrypt(self, ciphertext: bytes | str) -> str:
        """Decrypt an authenticated Fernet token back into UTF-8 plaintext."""
        if isinstance(ciphertext, str):
            try:
                token = ciphertext.encode("ascii")
            except UnicodeEncodeError as exc:
                raise InvalidToken("Ciphertext must be valid ASCII.") from exc
        else:
            token = ciphertext
        return self._fernet.decrypt(token).decode("utf-8")


def encrypt_secret(plaintext: str, key: bytes | str | SecretStr) -> bytes:
    """Encrypt a secret string using a validated Fernet key."""
    return TokenCipher(key).encrypt(plaintext)


def decrypt_secret(ciphertext: bytes | str, key: bytes | str | SecretStr) -> str:
    """Decrypt a Fernet ciphertext token using a validated Fernet key."""
    return TokenCipher(key).decrypt(ciphertext)
