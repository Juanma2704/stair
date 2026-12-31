// SPDX-License-Identifier: Apache-2.0
// Connector sources (P14.6): a typed client for the integration layer's source API through the Table API's
// forward, `/v1/orgs/{org}/sources`. It writes no allowance: a person gives one in the console
// (O1). Every error body is the integration layer's `{error: {code, message}}` or the Table API's own
// `{code, message}`; both become a `StairError` with the status.

import {
  ConflictError,
  InvalidRequestError,
  NotFoundError,
  PermissionDeniedError,
  StairError,
  RetryableError,
  TransportError,
} from "./errors.ts";
import { env } from "./runtime.ts";

export type TableKind = "operational" | "lake";

export interface SourceColumn {
  name: string;
  type: string;
  [field: string]: unknown;
}

export interface Connector {
  connector: string;
  title: string;
  settings_schema: Record<string, unknown>;
  scope_fields: string[];
  fixed_shape?: { columns: SourceColumn[]; key: string[] };
  has_allowance: boolean;
}

export interface SourceTable {
  dataset: string;
  label: string;
  kind: TableKind;
  columns?: SourceColumn[];
  key?: string[];
}

export interface SourceSchedule {
  every_minutes: number;
}

export interface SourceSummary {
  id: string;
  name: string;
  connector: string;
  table: { dataset: string; label: string; kind: TableKind };
  state: string;
  last_run?: unknown;
}

export interface SourceDetail extends SourceSummary {
  settings: Record<string, unknown>;
  schedule: SourceSchedule;
  creator: string;
  allowance?: string;
}

export interface NewSource {
  name: string;
  connector: string;
  settings: Record<string, unknown>;
  table: SourceTable;
  schedule: SourceSchedule;
  /** An allowance id; an agent needs one, a person may leave it out. */
  allowance?: string;
}

export interface CreatedSource {
  id: string;
  name: string;
  state: string;
  table: unknown;
  errors_table: unknown;
}

export interface SourceChange {
  settings?: Record<string, unknown>;
  schedule?: SourceSchedule;
  allowance?: string;
}

export interface PreviewRequest {
  connector: string;
  settings: Record<string, unknown>;
  allowance?: string;
}

export interface Preview {
  columns: SourceColumn[];
  key?: string[];
  rows: Record<string, unknown>[];
}

export interface SourcesOptions {
  url?: string;
  token?: string;
  org?: string;
  fetch?: typeof globalThis.fetch;
}

const BY_STATUS: Record<number, typeof StairError> = {
  400: InvalidRequestError,
  401: PermissionDeniedError,
  403: PermissionDeniedError,
  404: NotFoundError,
  409: ConflictError,
};

/** Statuses that are worth a retry when the body names no retry class. */
const RETRY_STATUSES = [429, 503, 504];

/** The source API of one org. Nothing is sent until a method is called. */
export class Sources {
  readonly #base: string;
  readonly #token: string;
  readonly #fetch: typeof globalThis.fetch;

  constructor(options: SourcesOptions = {}) {
    const value = (given: string | undefined, name: string): string => {
      const found = given ?? env(name);
      if (!found) {
        const option = name.slice("STAIR_".length).toLowerCase();
        throw new InvalidRequestError(`No ${option} was given and ${name} is not set.`, { code: "invalid_request" });
      }
      return found;
    };
    const url = value(options.url, "STAIR_URL").replace(/\/+$/, "");
    this.#base = `${url}/v1/orgs/${encodeURIComponent(value(options.org, "STAIR_ORG"))}/sources`;
    this.#token = value(options.token, "STAIR_TOKEN");
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
  }

  async connectors(): Promise<Connector[]> {
    return this.#call("GET", "/connectors") as Promise<Connector[]>;
  }

  async list(options: { page?: number } = {}): Promise<SourceSummary[]> {
    const query = options.page === undefined ? "" : `?page=${options.page}`;
    return this.#call("GET", query) as Promise<SourceSummary[]>;
  }

  /** Sending the same name and body again answers the existing source, so a retry is safe. */
  async create(source: NewSource): Promise<CreatedSource> {
    named(source.name);
    return this.#call("POST", "", source) as Promise<CreatedSource>;
  }

  async get(name: string): Promise<SourceDetail> {
    return this.#call("GET", named(name)) as Promise<SourceDetail>;
  }

  async update(name: string, change: SourceChange): Promise<SourceDetail> {
    return this.#call("PATCH", named(name), change) as Promise<SourceDetail>;
  }

  async delete(name: string): Promise<void> {
    await this.#call("DELETE", named(name));
  }

  async run(name: string): Promise<{ run_id: string }> {
    return this.#call("POST", `${named(name)}/runs`) as Promise<{ run_id: string }>;
  }

  async pause(name: string): Promise<SourceDetail> {
    return this.#call("POST", `${named(name)}/pause`) as Promise<SourceDetail>;
  }

  async resume(name: string): Promise<SourceDetail> {
    return this.#call("POST", `${named(name)}/resume`) as Promise<SourceDetail>;
  }

  /** At most 10 rows, stored nowhere. */
  async preview(request: PreviewRequest): Promise<Preview> {
    return this.#call("POST", "/previews", request) as Promise<Preview>;
  }

  async #call(method: string, path: string, body?: object): Promise<unknown> {
    let response: Response;
    try {
      response = await this.#fetch(`${this.#base}${path}`, {
        method,
        headers: {
          authorization: `Bearer ${this.#token}`,
          ...(body === undefined ? {} : { "content-type": "application/json" }),
        },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        redirect: "manual",
      });
    } catch (error) {
      // A rejected `fetch` may have sent the request.
      throw new TransportError("The source API could not be reached.", {
        code: "transport",
        outcomeUnknown: true,
        cause: error,
      });
    }
    const text = await response.text();
    let parsed: unknown = null;
    try {
      parsed = text === "" ? null : JSON.parse(text);
    } catch {
      parsed = null;
    }
    if (response.ok) {
      return parsed;
    }
    const fields = (typeof parsed === "object" && parsed !== null ? parsed : {}) as Record<string, unknown>;
    const inner = (typeof fields.error === "object" && fields.error !== null ? fields.error : fields) as Record<
      string,
      unknown
    >;
    const code = typeof inner.code === "string" ? inner.code : "unexpected_status";
    const message = typeof inner.message === "string" ? inner.message : `The source API answered ${response.status}.`;
    const hint = typeof inner.hint === "string" ? inner.hint : null;
    const retryable = typeof inner.retryable === "string" ? inner.retryable : null;
    // Retry-After in delay-seconds; an HTTP-date is left out.
    const after = response.headers.get("retry-after")?.trim() ?? "";
    const retryAfterMs =
      typeof inner.retry_after_ms === "number" ? inner.retry_after_ms : /^\d+$/.test(after) ? Number(after) * 1000 : null;
    const retry =
      retryable === "yes" || retryable === "yes_with_care" || (retryable === null && RETRY_STATUSES.includes(response.status));
    const ErrorClass = retry ? RetryableError : (BY_STATUS[response.status] ?? StairError);
    throw new ErrorClass(message, { code, hint, retryable, retryAfterMs, status: response.status });
  }
}

/** `/<name>`. The integration layer's names are `[a-z][a-z0-9_]{0,62}`; `connectors`, `previews` and
 * `allowances` are reserved, so no name reaches another path. */
function named(name: string): string {
  if (!/^[a-z][a-z0-9_]{0,62}$/.test(name) || ["connectors", "previews", "allowances"].includes(name)) {
    throw new InvalidRequestError(
      "A source name is 1 to 63 of a-z, 0-9 and _, starts with a letter, and is not connectors, previews or allowances.",
      { code: "invalid_request" },
    );
  }
  return `/${name}`;
}
