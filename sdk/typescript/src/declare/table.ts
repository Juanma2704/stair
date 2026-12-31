// SPDX-License-Identifier: Apache-2.0
// `table`, `lakeTable` and `retired` (P19.3 D1, D7), with the one-table short forms of D2. Every
// result is frozen and branded; each modifier returns a new declaration.

import type { Expression } from "kysely";

import { type Branded, brandOf, branded } from "./brand.ts";
import { type Col, type ColumnMap, type InsertOf, type RowOf, type ValueOf, checkColumnNames } from "./columns.ts";
import type { ViewDecl } from "./pipeline.ts";

/** D2's placeholder: a Kysely expression whose node prints the argument's name (PD6). */
export type Param<T> = Expression<T>;

/** A value position of a short form: a plain value or a `Param` of the column's type. */
export type ValueIn<T> = T | Param<T>;

/** Column equalities of a short form's `where`. No `null`: `column = null` matches no row. */
export type Eq<S extends ColumnMap> = { [K in keyof S]?: ValueIn<Exclude<RowOf<S>[K], null>> };

/** `S` with the columns `K` not null, as a table's key columns are. */
export type Keyed<S extends ColumnMap, K extends keyof S> = {
  [C in keyof S]: C extends K ? Col<Exclude<ValueOf<S[C]>, null>> : S[C];
};

/** Values of a short form's `update`. */
export type Values<S extends ColumnMap> = { [K in keyof S]?: ValueIn<RowOf<S>[K]> };

/** Values of a short form's `insert`: it requires the columns that are never null. */
export type InsertValues<S extends ColumnMap> = { [K in keyof InsertOf<S>]: ValueIn<InsertOf<S>[K]> };

/** One index: its columns and an optional partial-index condition. */
export interface IndexDecl {
  readonly columns: readonly string[];
  readonly where?: string;
}

export type FilterOp = "=" | "!=" | ">" | ">=" | "<" | "<=" | "like" | "ilike" | "in" | "is";

/** One filter of a short form, beyond the equalities of its `where`. */
export type ShortFilter = readonly [column: string, op: FilterOp, value: unknown];

export type ShortOrder = readonly [column: string, desc: boolean, nulls: "first" | "last" | undefined];

/** What a filter on column `K` compares with; never `null`, which matches no row. */
type Operand<Row, K extends keyof Row> = ValueIn<Exclude<Row[K], null | undefined>>;

/** The client's filters, on a short form. Each returns a new one. */
export interface ShortFilters<Row> {
  eq<K extends keyof Row & string>(column: K, value: Operand<Row, K>): this;
  neq<K extends keyof Row & string>(column: K, value: Operand<Row, K>): this;
  gt<K extends keyof Row & string>(column: K, value: Operand<Row, K>): this;
  gte<K extends keyof Row & string>(column: K, value: Operand<Row, K>): this;
  lt<K extends keyof Row & string>(column: K, value: Operand<Row, K>): this;
  lte<K extends keyof Row & string>(column: K, value: Operand<Row, K>): this;
  in<K extends keyof Row & string>(column: K, values: readonly Operand<Row, K>[]): this;
  like(column: keyof Row & string, pattern: ValueIn<string>): this;
  ilike(column: keyof Row & string, pattern: ValueIn<string>): this;
  is(column: keyof Row & string, value: boolean | null): this;
}

/** A short-form read: every column of the rows that pass its `where` and filters. Body data,
 * not a declaration, so it carries no brand. */
export interface ShortSelect<R> extends ShortFilters<R> {
  readonly op: "select";
  readonly table: string;
  readonly where: Readonly<Record<string, unknown>>;
  readonly filters: readonly ShortFilter[];
  readonly orderBy: readonly ShortOrder[];
  readonly maxRows?: number;
  order(column: keyof R & string, options?: { desc?: boolean; nulls?: "first" | "last" }): this;
  limit(n: number): this;
  /** Phantom: the row type. */
  readonly __row?: R;
}

/** A short-form write. */
export interface ShortWrite {
  readonly op: "insert" | "update" | "delete";
  readonly table: string;
  readonly values: Readonly<Record<string, unknown>>;
  readonly where: Readonly<Record<string, unknown>>;
  readonly filters: readonly ShortFilter[];
}

/** A short-form `update` or `delete`, which takes more filters. */
export interface ShortFilteredWrite<Row> extends ShortWrite, ShortFilters<Row> {}

/** `update(set)` or `delete()` waiting for its `where`. */
export interface PendingWrite<S extends ColumnMap> {
  where(eq: Eq<S>): ShortFilteredWrite<RowOf<S>>;
}

/** What a table's readers need: `client.table` and `DatabaseOf` take any declaration with both. */
export interface TableHandle {
  readonly label: string;
  readonly columns: ColumnMap;
}

/** An Operational table (D1). */
export interface TableDecl<N extends string, S extends ColumnMap> extends Branded<"table"> {
  readonly label: N;
  readonly columns: S;
  readonly datasetName?: string;
  readonly keyColumns: readonly string[];
  readonly indexes: readonly IndexDecl[];
  dataset(name: string): TableDecl<N, S>;
  key<K extends Extract<keyof S, string>>(...columns: K[]): TableDecl<N, Keyed<S, K>>;
  index(columns: Extract<keyof S, string>[], options?: { where?: string }): TableDecl<N, S>;
  where(eq: Eq<S>): ShortSelect<RowOf<S>>;
  /** Every row, in this order. */
  order(column: keyof S & string, options?: { desc?: boolean; nulls?: "first" | "last" }): ShortSelect<RowOf<S>>;
  /** At most `n` rows. */
  limit(n: number): ShortSelect<RowOf<S>>;
  insert(row: InsertValues<S>): ShortWrite;
  update(set: Values<S>): PendingWrite<S>;
  delete(): PendingWrite<S>;
}

/** The own columns of a synced table: none that the view of rows `R` returns. An untyped
 * `selectAll()` has no known names, so the compiler checks those. */
export type OwnColumns<R> = string extends keyof R ? {} : { [K in keyof R]?: never };

/** Every column of a synced table: a key column is not null, any other view column may be. */
export type SyncedColumns<R, K, O extends ColumnMap> = {
  [C in keyof R | keyof O]: C extends keyof R ? Col<C extends K ? Exclude<R[C], null> : R[C] | null> : C extends keyof O ? O[C] : never;
};

/** What `table()` takes for a synced table (P12.48 ST1): the view itself, never its name. */
export interface SyncedSpec<R, K extends Extract<keyof R, string>, O extends ColumnMap> {
  readonly key: readonly K[];
  readonly from: ViewDecl<R>;
  readonly columns?: O & OwnColumns<R>;
}

/** An Operational table that shows a view and that an app edits (P12.48 ST1). `S` are all columns
 * with a known type, `P` the view's columns outside the key. At run time `columns` holds only
 * the own ones: the compiler knows the view's. */
export interface SyncedTableDecl<N extends string, S extends ColumnMap, P extends string>
  extends Omit<TableDecl<N, S>, "key" | "dataset" | "index"> {
  readonly from: ViewDecl<unknown>;
  readonly ownColumns: ColumnMap;
  /** Each `moveEdits` as `[old, new]`, in call order. */
  readonly movedEdits: readonly (readonly [string, string])[];
  dataset(name: string): SyncedTableDecl<N, S, P>;
  index(columns: Extract<keyof S, string>[], options?: { where?: string }): SyncedTableDecl<N, S, P>;
  /** The app's edits of `from`, a column that the view returned before, go to `to` (ST11). */
  moveEdits(from: string, to: P): SyncedTableDecl<N, S, P>;
}

/** A Lake table (D1): append-only or keyed for upsert; no function short forms. */
export interface LakeTableDecl<N extends string, S extends ColumnMap> extends Branded<"lakeTable"> {
  readonly label: N;
  readonly columns: S;
  readonly datasetName?: string;
  readonly keyColumns: readonly string[];
  readonly appendOnlyWrite: boolean;
  readonly partitionColumn?: string;
  dataset(name: string): LakeTableDecl<N, S>;
  appendOnly(): LakeTableDecl<N, S>;
  key<K extends Extract<keyof S, string>>(...columns: K[]): LakeTableDecl<N, Keyed<S, K>>;
  partitionBy(column: Extract<keyof S, string>): LakeTableDecl<N, S>;
}

/** A table label the code retires on production (D7). */
export interface RetiredDecl extends Branded<"retired"> {
  readonly label: string;
}

interface TableFields {
  datasetName?: string;
  keyColumns: readonly string[];
  indexes: readonly IndexDecl[];
}

/** The filter methods of a short form; `add` makes the form with one more filter. */
function filterMethods(add: (filter: ShortFilter) => object) {
  const by = (op: FilterOp) => (column: string, value: unknown) => add([column, op, value]);
  return {
    eq: by("="),
    neq: by("!="),
    gt: by(">"),
    gte: by(">="),
    lt: by("<"),
    lte: by("<="),
    in: by("in"),
    like: by("like"),
    ilike: by("ilike"),
    is: by("is"),
  };
}

interface ReadData {
  readonly op: "select";
  readonly table: string;
  readonly where: Readonly<Record<string, unknown>>;
  readonly filters: readonly ShortFilter[];
  readonly orderBy: readonly ShortOrder[];
  readonly maxRows?: number;
}

function shortRead<R>(data: ReadData): ShortSelect<R> {
  return Object.freeze({
    ...data,
    ...filterMethods((filter) => shortRead({ ...data, filters: [...data.filters, filter] })),
    order: (column: string, options: { desc?: boolean; nulls?: "first" | "last" } = {}) =>
      shortRead({ ...data, orderBy: [...data.orderBy, [column, options.desc ?? false, options.nulls]] }),
    limit: (n: number) => shortRead({ ...data, maxRows: n }),
  }) as unknown as ShortSelect<R>;
}

function shortWrite(op: ShortWrite["op"], table: string, values: object, where: object): ShortWrite {
  return Object.freeze({ op, table, values: Object.freeze({ ...values }), where: Object.freeze({ ...where }), filters: [] });
}

function filteredWrite<Row>(data: ShortWrite): ShortFilteredWrite<Row> {
  return Object.freeze({
    ...data,
    ...filterMethods((filter) => filteredWrite({ ...data, filters: [...data.filters, filter] })),
  }) as unknown as ShortFilteredWrite<Row>;
}

/** The short forms of one table (D2). */
function shortForms<S extends ColumnMap>(label: string) {
  const all: ReadData = { op: "select", table: label, where: Object.freeze({}), filters: [], orderBy: [] };
  return {
    where: (eq: Eq<S>) => shortRead<RowOf<S>>({ ...all, where: Object.freeze({ ...eq }) }),
    order: (column: keyof S & string, options?: { desc?: boolean; nulls?: "first" | "last" }) =>
      shortRead<RowOf<S>>(all).order(column, options),
    limit: (n: number) => shortRead<RowOf<S>>(all).limit(n),
    insert: (row: InsertValues<S>) => shortWrite("insert", label, row, {}),
    update: (set: Values<S>) =>
      Object.freeze({ where: (eq: Eq<S>) => filteredWrite<RowOf<S>>(shortWrite("update", label, set, eq)) }),
    delete: () => Object.freeze({ where: (eq: Eq<S>) => filteredWrite<RowOf<S>>(shortWrite("delete", label, {}, eq)) }),
  };
}

function indexDecl(columns: readonly string[], options: { where?: string } = {}): IndexDecl {
  return Object.freeze({ columns: Object.freeze([...columns]), ...options });
}

function makeTable<N extends string, S extends ColumnMap>(label: N, columns: S, fields: TableFields): TableDecl<N, S> {
  const next = (change: Partial<TableFields>) => makeTable(label, columns, { ...fields, ...change });
  return branded("table", {
    label,
    columns,
    ...fields,
    dataset: (name: string) => next({ datasetName: name }),
    // The key changes only the columns' types, so the run-time declaration is the same shape.
    key: <K extends Extract<keyof S, string>>(...keyColumns: K[]) =>
      next({ keyColumns: Object.freeze([...keyColumns]) }) as unknown as TableDecl<N, Keyed<S, K>>,
    index: (indexColumns: Extract<keyof S, string>[], options?: { where?: string }) =>
      next({ indexes: Object.freeze([...fields.indexes, indexDecl(indexColumns, options)]) }),
    ...shortForms<S>(label),
  });
}

interface SyncedFields extends TableFields {
  from: ViewDecl<unknown>;
  ownColumns: ColumnMap;
  movedEdits: readonly (readonly [string, string])[];
}

function makeSyncedTable<N extends string, S extends ColumnMap, P extends string>(label: N, fields: SyncedFields): SyncedTableDecl<N, S, P> {
  const next = (change: Partial<SyncedFields>) => makeSyncedTable<N, S, P>(label, { ...fields, ...change });
  return branded("table", {
    label,
    columns: fields.ownColumns as S,
    ...fields,
    dataset: (name: string) => next({ datasetName: name }),
    index: (columns: Extract<keyof S, string>[], options?: { where?: string }) =>
      next({ indexes: Object.freeze([...fields.indexes, indexDecl(columns, options)]) }),
    moveEdits: (from: string, to: P) => next({ movedEdits: Object.freeze([...fields.movedEdits, Object.freeze([from, to] as const)]) }),
    ...shortForms<S>(label),
  });
}

/** Whether `value` is one column, which every value of a plain table's second argument is. */
function isColumn(value: unknown): boolean {
  return typeof value === "object" && value !== null && typeof (value as { type?: unknown }).type === "string" && "isKey" in value;
}

interface LakeFields {
  datasetName?: string;
  keyColumns: readonly string[];
  appendOnlyWrite: boolean;
  partitionColumn?: string;
}

function makeLakeTable<N extends string, S extends ColumnMap>(label: N, columns: S, fields: LakeFields): LakeTableDecl<N, S> {
  const next = (change: Partial<LakeFields>) => makeLakeTable(label, columns, { ...fields, ...change });
  return branded("lakeTable", {
    label,
    columns,
    ...fields,
    dataset: (name: string) => next({ datasetName: name }),
    appendOnly: () => next({ appendOnlyWrite: true, keyColumns: Object.freeze([]) }),
    // The key changes only the columns' types, so the run-time declaration is the same shape.
    key: <K extends Extract<keyof S, string>>(...keyColumns: K[]) =>
      next({ keyColumns: Object.freeze([...keyColumns]), appendOnlyWrite: false }) as unknown as LakeTableDecl<N, Keyed<S, K>>,
    partitionBy: (column: Extract<keyof S, string>) => next({ partitionColumn: column }),
  });
}

/** An Operational table labelled `label` (D1). The label, never the variable name, names it.
 * With `from` it is a synced table, which shows the rows of that view (P12.48 ST1). */
export function table<N extends string, R, const K extends Extract<keyof R, string>, O extends ColumnMap = {}>(
  label: N,
  spec: SyncedSpec<R, K, O>,
): SyncedTableDecl<N, SyncedColumns<R, K, O>, Exclude<Extract<keyof R, string>, K>>;
export function table<N extends string, S extends ColumnMap>(label: N, columns: S): TableDecl<N, S>;
export function table(label: string, second: object): unknown {
  // A column is never a view, so a plain table may have a column named `from`.
  const { key = [], from, columns: ownColumns = {} } = second as SyncedSpec<unknown, never, ColumnMap>;
  if (brandOf(from) === "materializedView") {
    checkColumnNames(`table "${label}"`, ownColumns);
    return makeSyncedTable(label, {
      from,
      ownColumns: Object.freeze({ ...ownColumns }),
      keyColumns: Object.freeze([...key]),
      indexes: Object.freeze([]),
      movedEdits: Object.freeze([]),
    });
  }
  const columns = second as ColumnMap;
  if (Array.isArray(columns.key) || (columns.columns !== undefined && !isColumn(columns.columns))) {
    throw new TypeError(
      "from" in columns
        ? `table "${label}": \`from\` takes the materialized view itself; if two files import each other, move the view to a file that imports neither`
        : `table "${label}": without \`from\`, list every column: table("${label}", { … })`,
    );
  }
  checkColumnNames(`table "${label}"`, columns);
  const keyColumns = Object.entries(columns)
    .filter(([, column]) => column.isKey)
    .map(([name]) => name);
  return makeTable(label, Object.freeze({ ...columns }), { keyColumns: Object.freeze(keyColumns), indexes: Object.freeze([]) });
}

/** A Lake table labelled `label` (D1): call `.appendOnly()` or name a key. */
export function lakeTable<N extends string, S extends ColumnMap>(label: N, columns: S): LakeTableDecl<N, S> {
  checkColumnNames(`lakeTable "${label}"`, columns);
  const keyColumns = Object.entries(columns)
    .filter(([, column]) => column.isKey)
    .map(([name]) => name);
  return makeLakeTable(label, Object.freeze({ ...columns }), { keyColumns: Object.freeze(keyColumns), appendOnlyWrite: false });
}

/** A label the code retires (D7): `stair deploy` writes its `retire` entry. */
export function retired(label: string): RetiredDecl {
  return branded("retired", { label });
}
