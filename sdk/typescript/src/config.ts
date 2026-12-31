// SPDX-License-Identifier: Apache-2.0
// `stairlabs/config` (P19.3 AM-1, PD9): read, plan, apply and state of one org's document, and
// org create, on the core's org-config operations. URLs, `Authorization`, error classes and
// retries come from the core; `connect` sends no request, because a deploy key never reaches a
// data route. Callers branch on an error's `code`, never on its class.

import { Failure, Session } from "./core.js";
import { Driver } from "./driver.ts";
import { InvalidRequestError, fromFailure } from "./errors.ts";
import { env, loadCore } from "./runtime.ts";

const DEFAULT_TIMEOUT_MS = 30_000;
const encoder = new TextEncoder();

/** One row of a plan: what an apply does to one object. */
export interface Change {
  kind: string;
  name: string;
  action: string;
  detail: string;
}

/** A plan's rows and the revision it compared against. */
export interface Plan {
  revision: string;
  changes: Change[];
}

/** An apply's revision and the server's reply as it came. */
export interface Applied {
  revision: string;
  body: Record<string, unknown>;
}

/** One row of the org state. */
export interface StateRow {
  kind: string;
  name: string;
  state: string;
  detail: string;
  table_id?: string | null;
}

export interface OrgConfigOptions {
  url?: string;
  token?: string;
  org?: string;
  fetch?: typeof globalThis.fetch;
  timeoutMs?: number;
}

export interface CreateOrgOptions {
  url?: string;
  token?: string;
  name: string;
  /** The organization the new org belongs to; the console lists it there. */
  organization?: string;
  fetch?: typeof globalThis.fetch;
  timeoutMs?: number;
}

/** The org-config routes of one org. */
export class OrgConfig {
  readonly #session: Session;
  readonly #driver: Driver;

  private constructor(session: Session, driver: Driver) {
    this.#session = session;
    this.#driver = driver;
  }

  /** `url`, `org` and `token` fall back to `STAIR_URL`, `STAIR_ORG` and `STAIR_TOKEN`. */
  static async connect(options: OrgConfigOptions = {}): Promise<OrgConfig> {
    const url = setting(options.url, "STAIR_URL");
    const token = setting(options.token, "STAIR_TOKEN");
    const org = setting(options.org, "STAIR_ORG");
    loadCore();
    return new OrgConfig(newSession(url, org, token), driver(options));
  }

  /** `GET /v1/orgs/{org}/config`: the stored document and its revision. */
  async read(): Promise<{ document: string; revision: string }> {
    const [done] = await this.#driver.run(this.#session.configRead(), "config_read");
    return { document: done.body ?? "", revision: strong(done.etag) };
  }

  /** `POST /v1/orgs/{org}/plan`: what applying `document` on `ifMatch` would do. */
  async plan(document: string, ifMatch: string): Promise<Plan> {
    const operation = this.#session.configPlan(encoder.encode(document), ifMatch);
    const [done] = await this.#driver.run(operation, "config_plan");
    return JSON.parse(done.body ?? "{}") as Plan;
  }

  /** `PUT /v1/orgs/{org}/config`: applies `document` on `ifMatch`. Never resent once it left. */
  async apply(document: string, ifMatch: string): Promise<Applied> {
    const operation = this.#session.configApply(encoder.encode(document), ifMatch);
    const [done] = await this.#driver.run(operation, "config_apply");
    return { revision: strong(done.etag), body: JSON.parse(done.body ?? "{}") as Record<string, unknown> };
  }

  /** `GET /v1/orgs/{org}/state`: one row per object. */
  async state(): Promise<StateRow[]> {
    const [done] = await this.#driver.run(this.#session.configState(), "config_state");
    return (JSON.parse(done.body ?? "{}") as { rows?: StateRow[] }).rows ?? [];
  }

  /**
   * `POST /v1/orgs`: creates an org named `name` and answers its id. Never resent once it left. An
   * aborted `signal` ends it. An open installation holds one org and answers 404: apply a document
   * to create that org.
   */
  static async createOrg(options: CreateOrgOptions, signal?: AbortSignal): Promise<string> {
    const url = setting(options.url, "STAIR_URL");
    const token = setting(options.token, "STAIR_TOKEN");
    loadCore();
    // Org create names no org; the session needs one, and the route does not read it.
    const session = newSession(url, "_", token);
    const send = options.fetch ?? globalThis.fetch;
    const fetch: typeof send = signal === undefined ? send : (url, init) => send(url, { ...init, signal: AbortSignal.any([signal, ...(init?.signal ? [init.signal] : [])]) });
    const [done] = await driver({ ...options, fetch }).run(session.createOrg(options.name, options.organization), "create_org");
    return (JSON.parse(done.body ?? "{}") as { org_id?: string }).org_id ?? "";
  }
}

function setting(given: string | undefined, name: string): string {
  const found = given ?? env(name);
  if (!found) {
    const option = name.slice("STAIR_".length).toLowerCase();
    throw new InvalidRequestError(`No ${option} was given and ${name} is not set.`, { code: "invalid_request" });
  }
  return found;
}

function driver(options: { fetch?: typeof globalThis.fetch; timeoutMs?: number }): Driver {
  const fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
  return new Driver(fetch, [], options.timeoutMs ?? DEFAULT_TIMEOUT_MS);
}

function newSession(url: string, org: string, token: string): Session {
  try {
    return new Session(url, org, token);
  } catch (error) {
    throw error instanceof Failure ? fromFailure(error) : error;
  }
}

/** A proxy that compresses a reply, as Cloudflare does, marks its ETag weak. The revision is the same. */
function strong(etag: string | null | undefined): string {
  return (etag ?? "").replace(/^W\/|"/g, "");
}
