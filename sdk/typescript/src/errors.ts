// SPDX-License-Identifier: Apache-2.0
// Error classes (P19.1 § Error classes) and `fromFailure`, the one map from a core `Failure`.

import type { Failure, LakeRow } from "./core.js";

/** Input row indices `[start, end]`, `end` exclusive. */
export type RowRange = [start: number, end: number];

export interface ErrorFields {
  code: string;
  details?: string | null;
  hint?: string | null;
  retryable?: string | null;
  retryAfterMs?: number | null;
  status?: number | null;
  schemaRevision?: number | null;
  cause?: unknown;
}

/** A failure the core reported, or one of the client's own checks. */
export class StairError extends Error {
  readonly code: string;
  readonly details: string | null;
  readonly hint: string | null;
  readonly retryable: string | null;
  readonly retryAfterMs: number | null;
  readonly status: number | null;
  readonly schemaRevision: number | null;

  constructor(message: string, fields: ErrorFields) {
    super(message, fields.cause === undefined ? undefined : { cause: fields.cause });
    this.name = new.target.name;
    this.code = fields.code;
    this.details = fields.details ?? null;
    this.hint = fields.hint ?? null;
    this.retryable = fields.retryable ?? null;
    this.retryAfterMs = fields.retryAfterMs ?? null;
    this.status = fields.status ?? null;
    this.schemaRevision = fields.schemaRevision ?? null;
  }
}

export class NotFoundError extends StairError {}

export class PermissionDeniedError extends StairError {}

export class InvalidRequestError extends StairError {}

export class ConflictError extends StairError {}

export class RetryableError extends StairError {}

/** No reply. `outcomeUnknown`: the request may have reached the server. */
export class TransportError extends StairError {
  readonly outcomeUnknown: boolean;

  constructor(message: string, fields: ErrorFields & { outcomeUnknown: boolean }) {
    super(message, fields);
    this.outcomeUnknown = fields.outcomeUnknown;
  }
}

export interface PartialRanges {
  committed: RowRange[];
  failed: [RowRange, StairError][];
  unknown: RowRange[];
  notSent: RowRange[];
  rows: LakeRow[];
}

/** Part of a write went through. `cause` is the bare error that stopped the write; `rows` holds
 * each Lake row's status and retry class. */
export class PartialWriteError extends StairError {
  readonly committed: RowRange[];
  readonly failed: [RowRange, StairError][];
  readonly unknown: RowRange[];
  readonly notSent: RowRange[];
  readonly rows: LakeRow[];

  constructor(message: string, fields: ErrorFields & PartialRanges) {
    super(message, fields);
    this.committed = fields.committed;
    this.failed = fields.failed;
    this.unknown = fields.unknown;
    this.notSent = fields.notSent;
    this.rows = fields.rows;
  }
}

const BY_CLASS: Record<string, typeof StairError> = {
  not_found: NotFoundError,
  permission_denied: PermissionDeniedError,
  invalid_request: InvalidRequestError,
  conflict: ConflictError,
  retryable: RetryableError,
};

function numberOrNull(value: bigint | undefined): number | null {
  return value === undefined ? null : Number(value);
}

/** The error for a core `Failure`; its `class` picks the error class (PD6). */
export function fromFailure(failure: Failure): StairError {
  const fields: ErrorFields = {
    code: failure.code,
    details: failure.details,
    hint: failure.hint,
    retryable: failure.retryable,
    retryAfterMs: numberOrNull(failure.retryAfterMs),
    status: failure.status,
    schemaRevision: numberOrNull(failure.schemaRevision),
  };
  if (failure.class === "transport") {
    return new TransportError(failure.message, { ...fields, outcomeUnknown: failure.outcomeUnknown });
  }
  const partial = failure.partial;
  if (failure.class === "partial_write" && partial) {
    return new PartialWriteError(failure.message, {
      ...fields,
      cause: failure.cause && fromFailure(failure.cause),
      committed: partial.committed,
      failed: partial.failed.map(([rows, cause]) => [rows, fromFailure(cause)]),
      unknown: partial.unknown,
      notSent: partial.notSent,
      rows: partial.lakeRows,
    });
  }
  const ErrorClass = BY_CLASS[failure.class] ?? StairError;
  return new ErrorClass(failure.message, fields);
}
