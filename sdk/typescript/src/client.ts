// SPDX-License-Identifier: Apache-2.0
// `Client` (D3): connect, handles, statements, `whoami`, and the schema types a generated
// `Database` fits (PD21).

import type { DeleteResult, InsertResult, UpdateResult } from "kysely";

import { type FunctionReference, type FunctionReturnType, type OptionalRestArgs, referenceName } from "./api.ts";

import { Failure, Param as CoreParam, Session } from "./core.js";
import { Driver } from "./driver.ts";
import { fromFailure, InvalidRequestError, StairError } from "./errors.ts";
import { Files } from "./files.ts";
import type { Interceptor } from "./interceptors.ts";
import {
  serverInfo,
  statementResult,
  tableSummaries,
  whoami,
  type ServerInfo,
  type StatementResult,
  type TableSummary,
  type Whoami,
} from "./results.ts";
import { env, loadCore } from "./runtime.ts";
import { Table, toJson, type TableContext } from "./table.ts";
import type { InsertOf as DeclInsertOf, RowOf as DeclRowOf } from "./declare/columns.ts";
import type { TableHandle } from "./declare/table.ts";

export type Schema = {
  tables: { [name: string]: { Row: object; Insert: object } };
  functions: { [name: string]: { Args: object; Result: unknown } };
};
export type AnySchema = {
  tables: { [name: string]: { Row: Record<string, unknown>; Insert: Record<string, unknown> } };
  functions: { [name: string]: { Args: Record<string, unknown>; Result: unknown } };
};
export type TableName<DB extends Schema> = Extract<keyof DB["tables"], string>;
export type RowOf<DB extends Schema, N extends TableName<DB>> = DB["tables"][N]["Row"];
export type InsertOf<DB extends Schema, N extends TableName<DB>> = DB["tables"][N]["Insert"];
export type FunctionName<DB extends Schema> = Extract<keyof DB["functions"], string>;
export type ArgsOf<DB extends Schema, N extends FunctionName<DB>> = DB["functions"][N]["Args"];
export type ResultOf<DB extends Schema, N extends FunctionName<DB>> = DB["functions"][N]["Result"];

export interface ConnectOptions {
  url?: string;
  token?: string;
  org?: string;
  interceptors?: Interceptor[];
  timeoutMs?: number;
  fetch?: typeof globalThis.fetch;
}

/** A statement parameter sent as written. */
export interface Param {
  value: string;
  type: "STRING" | "BOOLEAN" | "INT" | "DOUBLE" | "DATE" | "TIMESTAMP";
}

export type ParamValue = Param | string | boolean | number | bigint | Date;

const INT_MIN = -(2n ** 63n);
const INT_MAX = 2n ** 63n - 1n;
const DEFAULT_TIMEOUT_MS = 30_000;
const encoder = new TextEncoder();

/** The code of an answer that names no such function; nothing ran on the server. */
const NO_SUCH_FUNCTION = "PGRST202";
const REPEAT_MS = 250;
const REPEAT_LIMIT_MS = 10_000;

/** What a declared function resolves to (PD27): a function replies rows, or nothing when its last statement
 * writes without returning. */
export type ReplyOf<R> = [R] extends [void | InsertResult | UpdateResult | DeleteResult] ? null : R[];

/** A function handle. `call` takes its argument only when `Args` has a required key; a `void`
 * function resolves to `null`. */
export class Fn<Args, Result> {
  readonly #session: Session;
  readonly #driver: Driver;
  readonly #name: string;

  constructor(session: Session, driver: Driver, name: string) {
    this.#session = session;
    this.#driver = driver;
    this.#name = name;
  }

  async call(...args: {} extends Args ? [args?: Args] : [args: Args]): Promise<Result> {
    const argsJson = toJson(args[0] ?? {}, "invalid_record");
    const operation = this.#session.callFunction(this.#name, encoder.encode(argsJson));
    const [done] = await this.#driver.run(operation, "function");
    const body = done.body;
    return (body === undefined ? null : JSON.parse(body)) as Result;
  }
}

/** The core session for the options, each falling back to its environment variable; a missing
 * value throws before any request (D3). */
function settings(options: ConnectOptions): { url: string; token: string; org: string } {
  const value = (given: string | undefined, name: string): string => {
    const found = given ?? env(name);
    if (!found) {
      const option = name.slice("STAIR_".length).toLowerCase();
      throw new InvalidRequestError(`No ${option} was given and ${name} is not set.`, { code: "invalid_request" });
    }
    return found;
  };
  return {
    url: value(options.url, "STAIR_URL"),
    token: value(options.token, "STAIR_TOKEN"),
    org: value(options.org, "STAIR_ORG"),
  };
}

function newSession(url: string, org: string, token: string): Session {
  try {
    return new Session(url, org, token);
  } catch (error) {
    throw error instanceof Failure ? fromFailure(error) : error;
  }
}

/** A `ParamValue` as a core `Param`, in the program's order. */
function param(name: string, value: ParamValue): CoreParam {
  if (value instanceof Date) {
    return CoreParam.timestamp(
      name,
      value.getUTCFullYear(),
      value.getUTCMonth() + 1,
      value.getUTCDate(),
      value.getUTCHours(),
      value.getUTCMinutes(),
      value.getUTCSeconds(),
      value.getUTCMilliseconds() * 1000,
    );
  }
  switch (typeof value) {
    case "string":
      return CoreParam.text(name, value);
    case "boolean":
      return CoreParam.boolean(name, value);
    case "bigint":
      if (value < INT_MIN || value > INT_MAX) {
        throw new InvalidRequestError(`Parameter ${name} does not fit in 64 bits.`, { code: "invalid_filter" });
      }
      return CoreParam.integer(name, value);
    case "number":
      return Number.isSafeInteger(value) ? CoreParam.integer(name, BigInt(value)) : CoreParam.double(name, value);
    case "object":
      if (value !== null && typeof value.value === "string" && typeof value.type === "string") {
        try {
          return CoreParam.typed(name, value.value, value.type);
        } catch (error) {
          throw new InvalidRequestError((error as Error).message, { code: "invalid_filter", cause: error });
        }
      }
  }
  throw new InvalidRequestError(`Parameter ${name} has a type a statement cannot take.`, { code: "invalid_filter" });
}

/** The core session and the driver for the options; sends nothing. */
function opened(options: ConnectOptions): [Session, Driver] {
  const { url, token, org } = settings(options);
  loadCore();
  const fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
  const driver = new Driver(fetch, options.interceptors ?? [], options.timeoutMs ?? DEFAULT_TIMEOUT_MS);
  return [newSession(url, org, token), driver];
}

/**
 * A client. `new Client()` reads no setting and sends nothing until its first use, as
 * `new ConvexHttpClient(url)` does; `await Client.connect()` also checks the token at once.
 */
export class Client<DB extends Schema = AnySchema> {
  readonly #options: ConnectOptions;
  #opened: readonly [Session, Driver] | undefined;
  #server: ServerInfo | null = null;
  #files: Files | undefined;

  constructor(options: ConnectOptions = {}) {
    this.#options = options;
  }

  /** The session and driver, built at the first use. A failed build stores nothing, so the next
   * use tries again. */
  #open(): readonly [Session, Driver] {
    return (this.#opened ??= opened(this.#options));
  }

  /** The server's facts from `connect`; `null` on a client built with `new`. */
  get server(): ServerInfo | null {
    return this.#server;
  }

  get files(): Files {
    return (this.#files ??= new Files(...this.#open()));
  }

  static async connect<DB extends Schema = AnySchema>(options: ConnectOptions = {}): Promise<Client<DB>> {
    const client = new Client<DB>(options);
    const [session, driver] = client.#open();
    await driver.run(session.whoami(), "whoami");
    client.#server = serverInfo(session.server());
    return client;
  }

  table<D extends TableHandle>(decl: D): Table<DeclRowOf<D["columns"]>, DeclInsertOf<D["columns"]>>;
  table<N extends TableName<DB>>(name: N): Table<RowOf<DB, N>, InsertOf<DB, N>>;
  // `any`: the overloads above give each caller its row types.
  table(target: string | TableHandle): Table<any, any> {
    const name = typeof target === "string" ? target : target.label;
    const [session, driver] = this.#open();
    const context: TableContext = { session, driver, table: name };
    return new Table(context);
  }

  function<N extends FunctionName<DB>>(name: N): Fn<ArgsOf<DB, N>, ResultOf<DB, N>> {
    return new Fn(...this.#open(), name);
  }

  /** Runs a declared `query`, such as `client.query(api.notes.notesOf, { who })`. */
  async query<F extends FunctionReference<"query">>(ref: F, ...args: OptionalRestArgs<F>): Promise<FunctionReturnType<F>> {
    return (await this.#call(ref, args[0])) as FunctionReturnType<F>;
  }

  /** Runs a declared `write`, such as `client.write(api.notes.removeNoteOf, { who, note })`. */
  async write<F extends FunctionReference<"write">>(ref: F, ...args: OptionalRestArgs<F>): Promise<FunctionReturnType<F>> {
    return (await this.#call(ref, args[0])) as FunctionReturnType<F>;
  }

  /** After a save, `next dev` reloads before `stair dev` has applied a new function, so in
   * development a call waits for its deploy (P19.10 D6). */
  async #call(ref: FunctionReference<"query" | "write">, args: unknown): Promise<unknown> {
    const fn = new Fn<Record<string, unknown>, unknown>(...this.#open(), referenceName(ref));
    const deadline = Date.now() + REPEAT_LIMIT_MS;
    for (;;) {
      try {
        return await fn.call(args as Record<string, unknown> | undefined);
      } catch (error) {
        const missing = error instanceof StairError && error.code === NO_SUCH_FUNCTION;
        if (!missing || env("NODE_ENV") !== "development" || Date.now() >= deadline) {
          throw error;
        }
      }
      await new Promise((resolve) => setTimeout(resolve, REPEAT_MS));
    }
  }

  async statement(
    sql: string,
    params: Record<string, ParamValue> = {},
    options: { rowLimit?: number } = {},
  ): Promise<StatementResult> {
    const coreParams = Object.entries(params).map(([name, value]) => param(name, value));
    const rowLimit = options.rowLimit === undefined ? undefined : BigInt(options.rowLimit);
    const [session, driver] = this.#open();
    const [done] = await driver.run(session.statement(sql, coreParams, rowLimit), "statement");
    return statementResult(done);
  }

  /** The tables this token may read. */
  async tables(): Promise<TableSummary[]> {
    const [session, driver] = this.#open();
    const [done] = await driver.run(session.tables(), "tables");
    return tableSummaries(done);
  }

  async whoami(): Promise<Whoami> {
    const [session, driver] = this.#open();
    const [done] = await driver.run(session.whoami(), "whoami");
    return whoami(done);
  }
}
