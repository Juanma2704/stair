// SPDX-License-Identifier: Apache-2.0
// Table handles and their builders. Builders hold plain values and are thenable: each method
// returns a new builder, and `await` runs the call. Core `Filter` and `Order` objects are spent
// by one call, so each run builds fresh ones.

import { Filter, Order, type Operation, type Session } from "./core.js";
import type { Driver } from "./driver.ts";
import { InvalidRequestError } from "./errors.ts";
import { readResult, tableDescription, type ReadResult, type TableDescription } from "./results.ts";

export type Scalar = string | number | boolean | null;

/** The column names a handle of rows `Row` takes: any string when the columns are not known. */
export type ColumnOf<Row> = Extract<keyof Row, string>;

/** What a filter on column `K` compares with: the column's type, never `null`, because
 * `= null` matches no row. A column of unknown type takes any scalar. */
export type FilterValue<Row, K extends keyof Row> = unknown extends Row[K] ? Scalar : Exclude<Row[K], null | undefined>;

type Trim<S extends string> = S extends ` ${infer R}` ? Trim<R> : S extends `${infer R} ` ? Trim<R> : S;
/** The names in `"id,total"`. */
type Names<S extends string> = S extends `${infer Head},${infer Rest}` ? Trim<Head> | Names<Rest> : Trim<S>;

/** True when the columns of `select(S)` cannot be checked: an untyped row, a string not known at
 * compile time, or `*`. */
type Unchecked<Row, S extends string> = string extends keyof Row ? true : string extends S ? true : S extends "*" ? true : false;

/** `S` when every name in it is a column of `Row`, else `never`. */
type Selectable<Row, S extends string> = Unchecked<Row, S> extends true ? S : [Names<S>] extends [keyof Row] ? S : never;

/** The rows of `select(S)`. */
type Selected<Row, S extends string> = Unchecked<Row, S> extends true ? Row : Pick<Row, Extract<Names<S>, keyof Row>>;

type FilterSpec = readonly [column: string, op: string, valueJson: string];
type OrderSpec = readonly [column: string, descending: boolean, nulls: "first" | "last" | undefined];

const encoder = new TextEncoder();

/** JSON text, or `InvalidRequestError` with `code` before anything is sent. */
export function toJson(value: unknown, code: string): string {
  let text: string | undefined;
  try {
    text = JSON.stringify(value, (_key, item: unknown) => {
      if (typeof item === "number" && !Number.isFinite(item)) {
        throw new Error(`${item} is not a JSON number`);
      }
      return item;
    });
  } catch (error) {
    throw new InvalidRequestError(`The value is not JSON: ${(error as Error).message}`, { code, cause: error });
  }
  if (text === undefined) {
    throw new InvalidRequestError("The value is not JSON.", { code });
  }
  return text;
}

/** The session, the driver and the table name, shared by a handle and its builders. */
export interface TableContext {
  readonly session: Session;
  readonly driver: Driver;
  readonly table: string;
}

function coreFilters(specs: readonly FilterSpec[]): Filter[] {
  return specs.map(([column, op, valueJson]) => new Filter(column, op, valueJson));
}

abstract class Filtered<Row> {
  protected abstract withFilter(spec: FilterSpec): this;

  #where(column: string, op: string, value: unknown): this {
    return this.withFilter([column, op, toJson(value, "invalid_filter")]);
  }

  eq<K extends ColumnOf<Row>>(column: K, value: FilterValue<Row, K>): this {
    return this.#where(column, "eq", value);
  }

  neq<K extends ColumnOf<Row>>(column: K, value: FilterValue<Row, K>): this {
    return this.#where(column, "neq", value);
  }

  gt<K extends ColumnOf<Row>>(column: K, value: FilterValue<Row, K>): this {
    return this.#where(column, "gt", value);
  }

  gte<K extends ColumnOf<Row>>(column: K, value: FilterValue<Row, K>): this {
    return this.#where(column, "gte", value);
  }

  lt<K extends ColumnOf<Row>>(column: K, value: FilterValue<Row, K>): this {
    return this.#where(column, "lt", value);
  }

  lte<K extends ColumnOf<Row>>(column: K, value: FilterValue<Row, K>): this {
    return this.#where(column, "lte", value);
  }

  like(column: ColumnOf<Row>, pattern: string): this {
    return this.#where(column, "like", pattern);
  }

  ilike(column: ColumnOf<Row>, pattern: string): this {
    return this.#where(column, "ilike", pattern);
  }

  in<K extends ColumnOf<Row>>(column: K, values: readonly FilterValue<Row, K>[]): this {
    return this.#where(column, "in", values);
  }

  is(column: ColumnOf<Row>, value: boolean | null): this {
    return this.#where(column, "is", value);
  }
}

interface ReadQuery {
  readonly select: string | undefined;
  readonly filters: readonly FilterSpec[];
  readonly order: readonly OrderSpec[];
  readonly limit: number | undefined;
  readonly offset: number | undefined;
}

function optionalBigInt(value: number | undefined): bigint | undefined {
  return value === undefined ? undefined : BigInt(value);
}

/** Each method returns a new `Read`; `await` runs it. It filters and orders by any column of
 * `Row` and resolves to rows of `Out`, the selected columns. */
export class Read<Row, Out = Row> extends Filtered<Row> implements PromiseLike<ReadResult<Out>> {
  readonly #context: TableContext;
  readonly #query: ReadQuery;

  constructor(context: TableContext, query: ReadQuery) {
    super();
    this.#context = context;
    this.#query = query;
  }

  #with(change: Partial<ReadQuery>): this {
    return new Read<Row, Out>(this.#context, { ...this.#query, ...change }) as this;
  }

  protected withFilter(spec: FilterSpec): this {
    return this.#with({ filters: [...this.#query.filters, spec] });
  }

  order(column: ColumnOf<Row>, options: { desc?: boolean; nulls?: "first" | "last" } = {}): this {
    return this.#with({ order: [...this.#query.order, [column, options.desc ?? false, options.nulls]] });
  }

  limit(n: number): this {
    return this.#with({ limit: n });
  }

  offset(n: number): this {
    return this.#with({ offset: n });
  }

  async execute(): Promise<ReadResult<Out>> {
    const { session, driver, table } = this.#context;
    const query = this.#query;
    const order = query.order.map(([column, descending, nulls]) => new Order(column, descending, nulls));
    const operation = session.read(
      table,
      query.select,
      coreFilters(query.filters),
      order,
      optionalBigInt(query.limit),
      optionalBigInt(query.offset),
    );
    const [done] = await driver.run(operation, "read");
    return readResult<Out>(done);
  }

  then<A = ReadResult<Out>, B = never>(
    onFulfilled?: ((value: ReadResult<Out>) => A | PromiseLike<A>) | null,
    onRejected?: ((reason: unknown) => B | PromiseLike<B>) | null,
  ): Promise<A | B> {
    return this.execute().then(onFulfilled, onRejected);
  }
}

/**
 * An update (`set` given) or a delete; refuses an empty filter before sending. Resolves to the
 * number of rows the filters matched, so `0` is a miss or a lost race; `null` from a server
 * that does not send the count.
 */
export class FilteredWrite<Row = Record<string, unknown>> extends Filtered<Row> implements PromiseLike<number | null> {
  readonly #context: TableContext;
  readonly #set: Uint8Array | undefined;
  readonly #filters: readonly FilterSpec[];

  constructor(context: TableContext, set: Uint8Array | undefined, specs: readonly FilterSpec[] = []) {
    super();
    this.#context = context;
    this.#set = set;
    this.#filters = specs;
  }

  protected withFilter(spec: FilterSpec): this {
    return new FilteredWrite<Row>(this.#context, this.#set, [...this.#filters, spec]) as this;
  }

  async execute(): Promise<number | null> {
    if (this.#filters.length === 0) {
      throw new InvalidRequestError("An update or delete needs at least one filter.", { code: "invalid_filter" });
    }
    const { session, driver, table } = this.#context;
    const [done] =
      this.#set === undefined
        ? await driver.run(session.delete(table, coreFilters(this.#filters)), "delete")
        : await driver.run(session.update(table, coreFilters(this.#filters), this.#set), "update");
    const matched = done.matched;
    return matched === undefined ? null : Number(matched);
  }

  then<A = number | null, B = never>(
    onFulfilled?: ((value: number | null) => A | PromiseLike<A>) | null,
    onRejected?: ((reason: unknown) => B | PromiseLike<B>) | null,
  ): Promise<A | B> {
    return this.execute().then(onFulfilled, onRejected);
  }
}

/** An insert or an upsert; `await` runs it. */
export class Write implements PromiseLike<void> {
  readonly #context: TableContext;
  readonly #operation: (session: Session, table: string) => Operation;
  readonly #name: string;

  constructor(context: TableContext, name: string, operation: (session: Session, table: string) => Operation) {
    this.#context = context;
    this.#name = name;
    this.#operation = operation;
  }

  async execute(): Promise<void> {
    const { session, driver, table } = this.#context;
    await driver.run(this.#operation(session, table), this.#name);
  }

  then<A = void, B = never>(
    onFulfilled?: ((value: void) => A | PromiseLike<A>) | null,
    onRejected?: ((reason: unknown) => B | PromiseLike<B>) | null,
  ): Promise<A | B> {
    return this.execute().then(onFulfilled, onRejected);
  }
}

export class Table<Row, Insert> {
  readonly #context: TableContext;

  constructor(context: TableContext) {
    this.#context = context;
  }

  /** The table's columns, key and allowed operations, from the server. */
  async describe(): Promise<TableDescription> {
    const { session, driver, table } = this.#context;
    const [done] = await driver.run(session.describeTable(table), "describe");
    return tableDescription(done);
  }

  /** Every column, or the ones named in one string, such as `"id,total"`. */
  select<const S extends string = "*">(columns?: S & Selectable<Row, S>): Read<Row, Selected<Row, S>> {
    const text: string = columns ?? "*";
    return new Read<Row, Selected<Row, S>>(this.#context, {
      // `*` is every column, as no `select` at all.
      select: text.trim() === "*" ? undefined : text,
      filters: [],
      order: [],
      limit: undefined,
      offset: undefined,
    });
  }

  insert(rows: Insert[]): Write {
    const body = encoder.encode(toJson(rows, "invalid_record"));
    return new Write(this.#context, "insert", (session, table) => session.insert(table, body));
  }

  upsert(rows: Insert[], options: { onConflict?: ColumnOf<Row>[] } = {}): Write {
    const body = encoder.encode(toJson(rows, "invalid_record"));
    const onConflict = options.onConflict && [...options.onConflict];
    return new Write(this.#context, "upsert", (session, table) => session.upsert(table, body, onConflict));
  }

  update(values: Partial<Insert>): FilteredWrite<Row> {
    return new FilteredWrite<Row>(this.#context, encoder.encode(toJson(values, "invalid_record")));
  }

  delete(): FilteredWrite<Row> {
    return new FilteredWrite<Row>(this.#context, undefined);
  }
}
