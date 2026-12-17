"""Private Cloudflare R2 transit store for URL-only Meta/Threads media ingestion."""

from __future__ import annotations

import hashlib
import mimetypes
import re
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol, cast, runtime_checkable
from uuid import UUID, uuid4

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator, model_validator

from lumen_social.infra.logging import get_logger
from lumen_social.sdk.manifest import validate_safe_url

MIN_TRANSIT_TTL_SECONDS = 1
DEFAULT_TRANSIT_TTL_SECONDS = 900
MAX_TRANSIT_TTL_SECONDS = 3600

_URL_RE = re.compile(r"https?://[^\s'\"<>]+", re.IGNORECASE)
_SIGNED_PARAM_RE = re.compile(
    r"(?i)\b("
    r"X-Amz-Signature|X-Amz-Credential|X-Amz-Security-Token|X-Amz-Algorithm|"
    r"AWSAccessKeyId|Signature|Expires|token|secret"
    r")=[^&\s'\"<>]+"
)
_SAFE_FILENAME_CHAR_RE = re.compile(r"[^A-Za-z0-9._-]+")


class R2TransitError(RuntimeError):
    """Raised when an R2 transit operation fails (never embeds presigned URLs)."""


def _validate_ttl_seconds(value: int, *, field: str = "ttl_seconds") -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field} must be an integer, got {type(value).__name__}")
    if value < MIN_TRANSIT_TTL_SECONDS or value > MAX_TRANSIT_TTL_SECONDS:
        raise ValueError(
            f"{field} must be between {MIN_TRANSIT_TTL_SECONDS} and "
            f"{MAX_TRANSIT_TTL_SECONDS} seconds, got {value}"
        )
    return value


def _require_tz_aware(dt: datetime, *, field: str) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"Field {field!r} must be timezone-aware")
    return dt


def sanitize_transit_error(
    exc: BaseException,
    *,
    extra_redactions: Iterable[str] = (),
) -> str:
    """Scrub URLs and SigV4/query secrets from an exception before logging or re-raising."""
    raw = str(exc).strip()
    for secret in extra_redactions:
        if secret:
            raw = raw.replace(secret, "[REDACTED_URL]")
    raw = _URL_RE.sub("[REDACTED_URL]", raw)
    raw = _SIGNED_PARAM_RE.sub(r"\1=[REDACTED]", raw)
    cleaned = " ".join(raw.split())
    return cleaned or type(exc).__name__


def _sanitize_key_prefix(key_prefix: str) -> str:
    cleaned = key_prefix.strip().strip("/")
    if not cleaned:
        raise ValueError("key_prefix must not be empty")
    if ".." in cleaned or not cleaned.isprintable() or any(ch.isspace() for ch in cleaned):
        raise ValueError(f"Unsafe key_prefix: {key_prefix!r}")
    return cleaned


def _sanitize_filename(filename: str) -> str:
    base = Path(filename).name
    sanitized = _SAFE_FILENAME_CHAR_RE.sub("_", base).lstrip(".")
    return sanitized or "media.bin"


@runtime_checkable
class S3ClientProtocol(Protocol):
    """Minimal S3 client structural interface satisfied by boto3 S3 clients and test fakes."""

    def put_object(self, **kwargs: Any) -> Any: ...

    def delete_object(self, **kwargs: Any) -> Any: ...

    def head_object(self, **kwargs: Any) -> Any: ...

    def generate_presigned_url(
        self,
        client_method: str,
        Params: dict[str, Any] | None = None,
        ExpiresIn: int = 3600,
    ) -> str: ...


@runtime_checkable
class R2TransitRecordLike(Protocol):
    """Structural interface satisfied by R2TransitObjectRow and R2TransitRecordPayload."""

    @property
    def r2_key(self) -> str: ...

    @property
    def expires_at(self) -> datetime: ...


@runtime_checkable
class TransitRecordStoreProtocol(Protocol):
    """Async DB persistence contract matching `lumen_social.infra.db.repositories.TransitRepo`."""

    async def create(
        self,
        *,
        r2_key: str,
        content_sha256: str,
        content_type: str,
        size_bytes: int,
        expires_at: datetime,
        delivery_id: UUID | None = None,
    ) -> Any: ...

    async def mark_deleted(self, r2_key: str, *, deleted_at: datetime | None = None) -> None: ...

    async def list_expired_undeleted(self, now: datetime) -> list[Any]: ...


class R2TransitConfig(BaseModel):
    """Fail-closed configuration for private Cloudflare R2 transit staging."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)

    bucket: str = Field(min_length=1)
    endpoint: str = Field(min_length=1)
    access_key_id: SecretStr
    secret_access_key: SecretStr
    region_name: str = Field(default="auto", min_length=1)
    default_ttl_seconds: int = DEFAULT_TRANSIT_TTL_SECONDS

    @field_validator("bucket")
    @classmethod
    def _validate_bucket(cls, value: str) -> str:
        cleaned = value.strip()
        if (
            not cleaned
            or cleaned != value
            or "/" in cleaned
            or not cleaned.isprintable()
            or any(ch.isspace() for ch in cleaned)
        ):
            raise ValueError(f"Invalid R2 bucket name: {value!r}")
        return cleaned

    @field_validator("endpoint")
    @classmethod
    def _validate_endpoint(cls, value: str) -> str:
        validate_safe_url(value, allow_http=True)
        return value.rstrip("/")

    @field_validator("access_key_id", "secret_access_key")
    @classmethod
    def _validate_non_empty_secret(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value().strip():
            raise ValueError("R2 credential secret must not be empty")
        return value

    @field_validator("default_ttl_seconds", mode="before")
    @classmethod
    def _validate_default_ttl(cls, value: object) -> int:
        if not isinstance(value, int) or isinstance(value, bool):
            raise ValueError("default_ttl_seconds must be an integer")
        return _validate_ttl_seconds(value, field="default_ttl_seconds")


class R2TransitRecordPayload(BaseModel):
    """DB persistence payload matching `r2_transit_objects` columns (zero presigned URLs)."""

    model_config = ConfigDict(frozen=True)

    r2_key: str = Field(min_length=1)
    delivery_id: UUID | None = None
    content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    content_type: str = Field(min_length=1)
    size_bytes: int = Field(ge=0)
    expires_at: datetime
    deleted_at: datetime | None = None

    @model_validator(mode="after")
    def _validate_timestamps(self) -> R2TransitRecordPayload:
        _require_tz_aware(self.expires_at, field="expires_at")
        if self.deleted_at is not None:
            _require_tz_aware(self.deleted_at, field="deleted_at")
        return self

    def to_repo_kwargs(self) -> dict[str, Any]:
        """Return exact keyword arguments accepted by `TransitRepo.create(...)`."""
        return {
            "r2_key": self.r2_key,
            "delivery_id": self.delivery_id,
            "content_sha256": self.content_sha256,
            "content_type": self.content_type,
            "size_bytes": self.size_bytes,
            "expires_at": self.expires_at,
        }

    def is_expired(self, *, now: datetime | None = None) -> bool:
        current = _require_tz_aware(now or datetime.now(UTC), field="now")
        return self.expires_at <= current


class StagedTransitObject(BaseModel):
    """Short-lived private R2 object handle keeping its presigned URL wrapped in SecretStr."""

    model_config = ConfigDict(frozen=True, hide_input_in_errors=True)

    r2_key: str = Field(min_length=1)
    presigned_url: SecretStr
    content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    content_type: str = Field(min_length=1)
    size_bytes: int = Field(ge=0)
    expires_at: datetime
    delivery_id: UUID | None = None

    @model_validator(mode="after")
    def _validate_expires_at(self) -> StagedTransitObject:
        _require_tz_aware(self.expires_at, field="expires_at")
        return self

    def reveal_presigned_url(self) -> str:
        """Unwrap the short-lived presigned GET URL solely for outbound platform ingestion."""
        return self.presigned_url.get_secret_value()

    def to_db_record(self) -> R2TransitRecordPayload:
        """Build the `r2_transit_objects` DB insert payload without any presigned URL."""
        return build_r2_transit_record_payload(self)


class TransitCleanupReport(BaseModel):
    """Structured summary returned by `expire_stale_objects`."""

    model_config = ConfigDict(frozen=True)

    cleaned_keys: tuple[str, ...] = ()
    skipped_keys: tuple[str, ...] = ()
    failed: dict[str, str] = Field(default_factory=dict)


def build_r2_transit_record_payload(staged: StagedTransitObject) -> R2TransitRecordPayload:
    """Convert a staged R2 object into an `r2_transit_objects` DB record payload."""
    return R2TransitRecordPayload(
        r2_key=staged.r2_key,
        delivery_id=staged.delivery_id,
        content_sha256=staged.content_sha256,
        content_type=staged.content_type,
        size_bytes=staged.size_bytes,
        expires_at=staged.expires_at,
    )


async def persist_staged_record(
    repo: TransitRecordStoreProtocol,
    staged: StagedTransitObject,
) -> Any:
    """Persist a staged R2 object into `r2_transit_objects` via `TransitRepo.create(...)`."""
    payload = build_r2_transit_record_payload(staged)
    return await repo.create(**payload.to_repo_kwargs())


def build_r2_s3_client(config: R2TransitConfig) -> S3ClientProtocol:
    """Create a path-style SigV4 S3 client configured for private Cloudflare R2."""
    client = boto3.client(
        "s3",
        endpoint_url=config.endpoint,
        aws_access_key_id=config.access_key_id.get_secret_value(),
        aws_secret_access_key=config.secret_access_key.get_secret_value(),
        region_name=config.region_name,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
        ),
    )
    return cast(S3ClientProtocol, client)


class R2TransitStore:
    """Stages private R2 transit media with short TTL, immediate cleanup, and zero URL leaks."""

    def __init__(
        self,
        *,
        bucket: str,
        s3_client: S3ClientProtocol,
        default_ttl_seconds: int = DEFAULT_TRANSIT_TTL_SECONDS,
    ) -> None:
        cleaned_bucket = bucket.strip()
        if (
            not cleaned_bucket
            or cleaned_bucket != bucket
            or "/" in cleaned_bucket
            or any(ch.isspace() for ch in cleaned_bucket)
        ):
            raise ValueError(f"Invalid R2 bucket name: {bucket!r}")
        self._bucket = cleaned_bucket
        self._s3 = s3_client
        self._default_ttl_seconds = _validate_ttl_seconds(
            default_ttl_seconds,
            field="default_ttl_seconds",
        )
        self._log = get_logger(__name__)

    @property
    def bucket(self) -> str:
        return self._bucket

    @property
    def default_ttl_seconds(self) -> int:
        return self._default_ttl_seconds

    @classmethod
    def from_config(cls, config: R2TransitConfig) -> R2TransitStore:
        """Instantiate an R2TransitStore backed by a SigV4 path-style boto3 R2 client."""
        return cls(
            bucket=config.bucket,
            s3_client=build_r2_s3_client(config),
            default_ttl_seconds=config.default_ttl_seconds,
        )

    def stage_bytes(
        self,
        data: bytes,
        *,
        filename: str,
        content_type: str | None = None,
        delivery_id: UUID | None = None,
        key_prefix: str = "transit",
        ttl_seconds: int | None = None,
        now: datetime | None = None,
    ) -> StagedTransitObject:
        """Upload raw bytes to private R2 and generate a short-lived presigned GET URL."""
        ttl = (
            self._default_ttl_seconds if ttl_seconds is None else _validate_ttl_seconds(ttl_seconds)
        )
        current_now = _require_tz_aware(now or datetime.now(UTC), field="now")
        clean_prefix = _sanitize_key_prefix(key_prefix)
        safe_name = _sanitize_filename(filename)
        scope = str(delivery_id) if delivery_id is not None else "manual"
        r2_key = f"{clean_prefix}/{scope}/{uuid4().hex[:12]}_{safe_name}"

        guessed_mime, _ = mimetypes.guess_type(safe_name)
        mime = (content_type or guessed_mime or "application/octet-stream").strip()
        content_sha256 = hashlib.sha256(data).hexdigest()
        size_bytes = len(data)
        expires_at = (current_now + timedelta(seconds=ttl)).replace(microsecond=0)

        try:
            self._s3.put_object(
                Bucket=self._bucket,
                Key=r2_key,
                Body=data,
                ContentType=mime,
            )
        except Exception as exc:
            detail = sanitize_transit_error(exc)
            self._log.error(
                "r2_transit_upload_failed",
                bucket=self._bucket,
                r2_key=r2_key,
                delivery_id=str(delivery_id) if delivery_id is not None else None,
                error_type=type(exc).__name__,
                detail=detail,
            )
            raise R2TransitError(f"R2 transit upload failed for {r2_key!r}: {detail}") from None

        try:
            presigned_url = self._s3.generate_presigned_url(
                "get_object",
                Params={"Bucket": self._bucket, "Key": r2_key},
                ExpiresIn=ttl,
            )
            if not isinstance(presigned_url, str) or not presigned_url.startswith(
                ("https://", "http://")
            ):
                raise R2TransitError("S3 client returned an invalid presigned URL")
        except Exception as exc:
            detail = sanitize_transit_error(exc)
            self._rollback_orphan_object(r2_key)
            self._log.error(
                "r2_transit_presign_failed",
                bucket=self._bucket,
                r2_key=r2_key,
                delivery_id=str(delivery_id) if delivery_id is not None else None,
                error_type=type(exc).__name__,
                detail=detail,
            )
            raise R2TransitError(f"R2 transit presign failed for {r2_key!r}: {detail}") from None

        self._log.info(
            "r2_transit_staged",
            bucket=self._bucket,
            r2_key=r2_key,
            delivery_id=str(delivery_id) if delivery_id is not None else None,
            content_sha256=content_sha256,
            content_type=mime,
            size_bytes=size_bytes,
            ttl_seconds=ttl,
            expires_at=expires_at.isoformat(),
        )
        return StagedTransitObject(
            r2_key=r2_key,
            presigned_url=SecretStr(presigned_url),
            content_sha256=content_sha256,
            content_type=mime,
            size_bytes=size_bytes,
            expires_at=expires_at,
            delivery_id=delivery_id,
        )

    def stage_file(
        self,
        local_path: Path,
        *,
        content_type: str | None = None,
        delivery_id: UUID | None = None,
        key_prefix: str = "transit",
        ttl_seconds: int | None = None,
        now: datetime | None = None,
    ) -> StagedTransitObject:
        """Read a local file and stage it in private R2 with a short-lived presigned GET URL."""
        if not local_path.is_file():
            raise FileNotFoundError(f"Transit source file not found: {local_path.name}")
        data = local_path.read_bytes()
        return self.stage_bytes(
            data,
            filename=local_path.name,
            content_type=content_type,
            delivery_id=delivery_id,
            key_prefix=key_prefix,
            ttl_seconds=ttl_seconds,
            now=now,
        )

    def cleanup_object(self, r2_key: str) -> bool:
        """Immediately delete a private transit object from R2."""
        cleaned_key = r2_key.strip()
        if not cleaned_key:
            raise ValueError("r2_key must not be empty")
        try:
            self._s3.delete_object(Bucket=self._bucket, Key=cleaned_key)
        except Exception as exc:
            detail = sanitize_transit_error(exc)
            self._log.error(
                "r2_transit_cleanup_failed",
                bucket=self._bucket,
                r2_key=cleaned_key,
                error_type=type(exc).__name__,
                detail=detail,
            )
            raise R2TransitError(
                f"R2 transit cleanup failed for {cleaned_key!r}: {detail}"
            ) from None

        self._log.info(
            "r2_transit_cleaned",
            bucket=self._bucket,
            r2_key=cleaned_key,
        )
        return True

    def object_exists(self, r2_key: str) -> bool:
        """Check whether an object currently exists in private R2."""
        cleaned_key = r2_key.strip()
        if not cleaned_key:
            raise ValueError("r2_key must not be empty")
        try:
            self._s3.head_object(Bucket=self._bucket, Key=cleaned_key)
            return True
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code in {"404", "NoSuchKey", "NotFound"} or status == 404:
                return False
            detail = sanitize_transit_error(exc)
            self._log.error(
                "r2_transit_head_failed",
                bucket=self._bucket,
                r2_key=cleaned_key,
                error_type=type(exc).__name__,
                detail=detail,
            )
            raise R2TransitError(f"R2 transit head failed for {cleaned_key!r}: {detail}") from None
        except Exception as exc:
            detail = sanitize_transit_error(exc)
            self._log.error(
                "r2_transit_head_failed",
                bucket=self._bucket,
                r2_key=cleaned_key,
                error_type=type(exc).__name__,
                detail=detail,
            )
            raise R2TransitError(f"R2 transit head failed for {cleaned_key!r}: {detail}") from None

    def expire_stale_objects(
        self,
        records: Iterable[R2TransitRecordLike | str],
        *,
        now: datetime | None = None,
    ) -> TransitCleanupReport:
        """Delete all expired, undeleted transit objects and return a structured cleanup report."""
        current_now = _require_tz_aware(now or datetime.now(UTC), field="now")
        cleaned: list[str] = []
        skipped: list[str] = []
        failed: dict[str, str] = {}

        for item in records:
            if isinstance(item, str):
                key = item
            else:
                key = item.r2_key
                deleted_at = getattr(item, "deleted_at", None)
                expires_at = _require_tz_aware(item.expires_at, field="expires_at")
                if deleted_at is not None or expires_at > current_now:
                    skipped.append(key)
                    continue

            try:
                self.cleanup_object(key)
                cleaned.append(key)
            except R2TransitError as exc:
                failed[key] = sanitize_transit_error(exc)

        self._log.info(
            "r2_transit_expire_sweep_completed",
            bucket=self._bucket,
            cleaned_count=len(cleaned),
            skipped_count=len(skipped),
            failed_count=len(failed),
        )
        return TransitCleanupReport(
            cleaned_keys=tuple(cleaned),
            skipped_keys=tuple(skipped),
            failed=failed,
        )

    async def cleanup_and_mark_deleted(
        self,
        r2_key: str,
        *,
        repo: TransitRecordStoreProtocol | None = None,
        deleted_at: datetime | None = None,
    ) -> bool:
        """Delete an R2 transit object immediately and mark its DB row deleted when supplied."""
        self.cleanup_object(r2_key)
        if repo is not None:
            await repo.mark_deleted(r2_key, deleted_at=deleted_at or datetime.now(UTC))
        return True

    async def expire_stale_from_repo(
        self,
        repo: TransitRecordStoreProtocol,
        *,
        now: datetime | None = None,
    ) -> TransitCleanupReport:
        """Query expired undeleted rows from DB, delete them in R2, and mark cleaned rows."""
        current_now = _require_tz_aware(now or datetime.now(UTC), field="now")
        stale_rows = await repo.list_expired_undeleted(current_now)
        report = self.expire_stale_objects(stale_rows, now=current_now)
        for key in report.cleaned_keys:
            await repo.mark_deleted(key, deleted_at=current_now)
        return report

    @contextmanager
    def staged_file(
        self,
        local_path: Path,
        *,
        content_type: str | None = None,
        delivery_id: UUID | None = None,
        key_prefix: str = "transit",
        ttl_seconds: int | None = None,
    ) -> Generator[StagedTransitObject]:
        """Stage a local file and guarantee immediate cleanup on exit."""
        staged = self.stage_file(
            local_path,
            content_type=content_type,
            delivery_id=delivery_id,
            key_prefix=key_prefix,
            ttl_seconds=ttl_seconds,
        )
        exc_raised = False
        try:
            yield staged
        except BaseException:
            exc_raised = True
            raise
        finally:
            if exc_raised:
                try:
                    self.cleanup_object(staged.r2_key)
                except R2TransitError as cleanup_exc:
                    self._log.warning(
                        "r2_transit_finally_cleanup_failed",
                        bucket=self._bucket,
                        r2_key=staged.r2_key,
                        detail=sanitize_transit_error(cleanup_exc),
                    )
            else:
                self.cleanup_object(staged.r2_key)

    def _rollback_orphan_object(self, r2_key: str) -> None:
        try:
            self._s3.delete_object(Bucket=self._bucket, Key=r2_key)
        except Exception as rollback_exc:
            self._log.warning(
                "r2_transit_rollback_delete_failed",
                bucket=self._bucket,
                r2_key=r2_key,
                error_type=type(rollback_exc).__name__,
                detail=sanitize_transit_error(rollback_exc),
            )
