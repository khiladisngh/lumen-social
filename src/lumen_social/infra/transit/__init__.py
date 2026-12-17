"""Temporary private media transit adapters (Cloudflare R2)."""

from lumen_social.infra.transit.r2 import (
    DEFAULT_TRANSIT_TTL_SECONDS,
    MAX_TRANSIT_TTL_SECONDS,
    MIN_TRANSIT_TTL_SECONDS,
    R2TransitConfig,
    R2TransitError,
    R2TransitRecordLike,
    R2TransitRecordPayload,
    R2TransitStore,
    S3ClientProtocol,
    StagedTransitObject,
    TransitCleanupReport,
    TransitRecordStoreProtocol,
    build_r2_s3_client,
    build_r2_transit_record_payload,
    persist_staged_record,
    sanitize_transit_error,
)

__all__ = [
    "DEFAULT_TRANSIT_TTL_SECONDS",
    "MAX_TRANSIT_TTL_SECONDS",
    "MIN_TRANSIT_TTL_SECONDS",
    "R2TransitConfig",
    "R2TransitError",
    "R2TransitRecordLike",
    "R2TransitRecordPayload",
    "R2TransitStore",
    "S3ClientProtocol",
    "StagedTransitObject",
    "TransitCleanupReport",
    "TransitRecordStoreProtocol",
    "build_r2_s3_client",
    "build_r2_transit_record_payload",
    "persist_staged_record",
    "sanitize_transit_error",
]
