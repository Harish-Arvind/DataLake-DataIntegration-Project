"""Domain-specific exceptions used across ingestion, transform, and API layers.

Keeping these separate from generic exceptions lets callers (e.g. the FastAPI
error handlers) map failures to meaningful HTTP status codes and messages
instead of leaking stack traces.
"""

from typing import Any


class LakeError(Exception):
    """Base class for all expected, handled errors in the lake."""

    code = "lake_error"
    status_code = 500

    def __init__(self, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}

    def to_envelope(self) -> dict[str, Any]:
        return {
            "error": {
                "code": self.code,
                "message": self.message,
                "details": self.details,
            }
        }


class SourceUnavailableError(LakeError):
    """Raised when a live upstream source (Vélib' API + its fallback) fails."""

    code = "source_unavailable"
    status_code = 503


class ValidationFailedError(LakeError):
    """Raised when a batch fails schema validation entirely (no valid rows)."""

    code = "validation_failed"
    status_code = 422


class NotFoundError(LakeError):
    """Raised when a requested resource (object key, table row) does not exist."""

    code = "not_found"
    status_code = 404


class DependencyUnavailableError(LakeError):
    """Raised when MinIO, Postgres, or Redis cannot be reached."""

    code = "dependency_unavailable"
    status_code = 503


class StorageError(LakeError):
    """Raised on unexpected object storage or database failures."""

    code = "storage_error"
    status_code = 500
