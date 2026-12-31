"""Error classes (P19.1 § Error classes) and `from_failure`, the one map from a core `Failure`."""

from __future__ import annotations

from typing import Any


class StairError(Exception):
    """A failure the core reported, or one of the client's own checks."""

    def __init__(
        self,
        message: str,
        *,
        code: str,
        details: str | None = None,
        hint: str | None = None,
        retryable: str | None = None,
        retry_after_ms: int | None = None,
        status: int | None = None,
        schema_revision: int | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.details = details
        self.hint = hint
        self.retryable = retryable
        self.retry_after_ms = retry_after_ms
        self.status = status
        self.schema_revision = schema_revision


class NotFoundError(StairError):
    pass


class PermissionDeniedError(StairError):
    pass


class InvalidRequestError(StairError):
    pass


class ConflictError(StairError):
    pass


class RetryableError(StairError):
    pass


class TransportError(StairError):
    """No reply. `outcome_unknown`: the request may have reached the server."""

    def __init__(self, message: str, *, outcome_unknown: bool, **fields: Any) -> None:
        super().__init__(message, **fields)
        self.outcome_unknown = outcome_unknown


class PartialWriteError(StairError):
    """Part of a write went through. Ranges are half-open input row indices; `__cause__` is the
    bare error that stopped the write; `rows` holds each Lake row's status and retry class."""

    def __init__(
        self,
        message: str,
        *,
        committed: list[range],
        failed: list[tuple[range, StairError]],
        unknown: list[range],
        not_sent: list[range],
        rows: list[Any],
        **fields: Any,
    ) -> None:
        super().__init__(message, **fields)
        self.committed = committed
        self.failed = failed
        self.unknown = unknown
        self.not_sent = not_sent
        self.rows = rows


class TruncatedResultError(StairError):
    """A result with `has_more` or `truncated` converted without `allow_truncated=True`."""


_BY_CLASS: dict[str, type[StairError]] = {
    "not_found": NotFoundError,
    "permission_denied": PermissionDeniedError,
    "invalid_request": InvalidRequestError,
    "conflict": ConflictError,
    "retryable": RetryableError,
}


def from_failure(failure: Any) -> StairError:
    """The error for a `stair_sdk._core.Failure`; its `class_` picks the class (PD6)."""
    fields: dict[str, Any] = {
        "code": failure.code,
        "details": failure.details,
        "hint": failure.hint,
        "retryable": failure.retryable,
        "retry_after_ms": failure.retry_after_ms,
        "status": failure.status,
        "schema_revision": failure.schema_revision,
    }
    if failure.class_ == "transport":
        return TransportError(failure.message, outcome_unknown=failure.outcome_unknown, **fields)
    if failure.class_ == "partial_write":
        partial = failure.partial
        error = PartialWriteError(
            failure.message,
            committed=[range(*rows) for rows in partial.committed],
            failed=[(range(*rows), from_failure(cause)) for rows, cause in partial.failed],
            unknown=[range(*rows) for rows in partial.unknown],
            not_sent=[range(*rows) for rows in partial.not_sent],
            rows=list(partial.lake_rows),
            **fields,
        )
        if failure.cause is not None:
            error.__cause__ = from_failure(failure.cause)
        return error
    return _BY_CLASS.get(failure.class_, StairError)(failure.message, **fields)
