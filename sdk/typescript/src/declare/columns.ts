// SPDX-License-Identifier: Apache-2.0
// Column types and modifiers (P19.3 D1, D2, D4). A column is frozen data; each modifier returns a
// new column. The type parameter is the column's TypeScript value type.

/** A stair column type token, as the org document writes it. */
export type ColumnType =
  | "integer"
  | "bigint"
  | "double"
  | "text"
  | "varchar"
  | "boolean"
  | "date"
  | "timestamp"
  | "timestamptz"
  | "interval"
  | "bytea"
  | "jsonb";

/** One column: its type and modifiers. `T` is the value type a row holds, `null` included
 * for a nullable column. */
export interface Col<T> {
  readonly type: ColumnType;
  readonly isKey: boolean;
  readonly isIndexed: boolean;
  readonly isNotNull: boolean;
  /** Phantom: the value type. Never set at run time. */
  readonly __value?: T;
  /** Part of the table's key; a key column is not null. */
  key(): Col<Exclude<T, null>>;
  /** One single-column index. */
  index(): Col<T>;
  notNull(): Col<Exclude<T, null>>;
}

/** Columns by name, in property order (D1). */
export type ColumnMap = Record<string, Col<unknown>>;

/** The value type of a column. */
export type ValueOf<C> = C extends Col<infer T> ? T : never;

/** A row of a column map: each column's value type. */
export type RowOf<S extends ColumnMap> = { [K in keyof S]: ValueOf<S[K]> };

type NeverNull<S extends ColumnMap> = { [K in keyof S]: null extends ValueOf<S[K]> ? never : K }[keyof S];

/** What an insert of a row takes: every column that is never null, and any of the others. A
 * `jsonb` column has the value type `unknown`, so it is one of the others. */
export type InsertOf<S extends ColumnMap> = { [K in NeverNull<S>]: ValueOf<S[K]> } & {
  [K in Exclude<keyof S, NeverNull<S>>]?: ValueOf<S[K]>;
};

function column<T>(type: ColumnType, isKey = false, isIndexed = false, isNotNull = false): Col<T> {
  return Object.freeze({
    type,
    isKey,
    isIndexed,
    isNotNull,
    key: () => column<Exclude<T, null>>(type, true, isIndexed, true),
    index: () => column<T>(type, isKey, true, isNotNull),
    notNull: () => column<Exclude<T, null>>(type, isKey, isIndexed, true),
  });
}

/** The column builders. */
export const c = Object.freeze({
  integer: (): Col<number | null> => column("integer"),
  bigint: (): Col<number | null> => column("bigint"),
  double: (): Col<number | null> => column("double"),
  text: (): Col<string | null> => column("text"),
  varchar: (): Col<string | null> => column("varchar"),
  boolean: (): Col<boolean | null> => column("boolean"),
  date: (): Col<string | null> => column("date"),
  timestamp: (): Col<string | null> => column("timestamp"),
  timestamptz: (): Col<string | null> => column("timestamptz"),
  interval: (): Col<string | null> => column("interval"),
  bytea: (): Col<string | null> => column("bytea"),
  jsonb: (): Col<unknown> => column("jsonb"),
});

/** A name JavaScript would reorder as an array index (D1): refused. */
export function integerLike(name: string): boolean {
  return /^(0|[1-9][0-9]*)$/.test(name);
}

/** Throws on a column name that looks like an integer. */
export function checkColumnNames(owner: string, columns: ColumnMap): void {
  for (const name of Object.keys(columns)) {
    if (integerLike(name)) {
      throw new TypeError(`${owner}: column name "${name}" looks like an integer; JavaScript would reorder it`);
    }
  }
}
